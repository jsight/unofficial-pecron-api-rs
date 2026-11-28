//! Pecron cloud regions, login, and in-memory token handling.

use std::{
    fmt,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE};
use reqwest::{Client, Url, header};
use serde_json::Value;
use url::Host;
use uuid::Uuid;

use async_trait::async_trait;

use crate::{
    PecronError, Result,
    auth::{compute_signature, encrypt_password, generate_random},
    model::{Region, SecretString},
};

const APP_ID: &str = "633";
const APP_VERSION: &str = "1.9.0";
const APP_SYSTEM_TYPE: &str = "android";
const APP_INFO: &str = "[HomeAssistant][Rust][unofficial-pecron-api-rs][1]";
const DOMAIN_RETRY_CODES: [i64; 3] = [5015, 5031, 5420];

/// Credentials supplied by an embedding application's secret store.
///
/// The password is held in a zeroizing, redacted string and is only borrowed
/// while a login request is in progress.
pub struct CloudCredentials {
    email: String,
    password: SecretString,
}

impl CloudCredentials {
    /// Create credentials for a single login attempt.
    pub fn new(email: impl Into<String>, password: impl Into<String>) -> Result<Self> {
        let email = email.into();
        let password = password.into();
        if email.trim().is_empty() || password.is_empty() {
            return Err(PecronError::InvalidInput(
                "cloud email and password must be nonempty".into(),
            ));
        }
        Ok(Self {
            email,
            password: SecretString::new(password),
        })
    }

    /// Account email, which may be sensitive depending on the host app.
    pub fn email(&self) -> &str {
        &self.email
    }

    /// Password borrowed for an authentication request.
    pub fn password(&self) -> &str {
        self.password.expose_secret()
    }
}

impl fmt::Debug for CloudCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudCredentials")
            .field("email", &"[REDACTED]")
            .field("password", &"[REDACTED]")
            .finish()
    }
}

/// Async source for credentials held by the embedding application's vault or
/// configuration layer. The Pecron library never stores provider credentials.
#[async_trait]
pub trait CloudCredentialSource: Send + Sync {
    /// Return credentials for the selected account region.
    async fn credentials(&self, region: Region) -> Result<CloudCredentials>;
}

#[derive(Clone, Copy)]
struct LoginDomain {
    user_domain: &'static str,
    secret: &'static str,
}

/// Static endpoint and login-domain configuration for a Pecron cloud region.
///
/// Its custom `Debug` implementation deliberately omits login-domain secrets.
#[derive(Clone, Copy)]
pub struct RegionSettings {
    pub region: Region,
    pub rest_base_url: &'static str,
    pub mqtt_websocket_url: &'static str,
    primary: LoginDomain,
    fallback: Option<LoginDomain>,
}

impl fmt::Debug for RegionSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegionSettings")
            .field("region", &self.region)
            .field("rest_base_url", &self.rest_base_url)
            .field("mqtt_websocket_url", &self.mqtt_websocket_url)
            .field("login_domain", &"[REDACTED]")
            .finish()
    }
}

const US_SETTINGS: RegionSettings = RegionSettings {
    region: Region::US,
    rest_base_url: "https://iot-api.landecia.com",
    mqtt_websocket_url: "wss://iot-south.landecia.com:8443/ws/v2",
    primary: LoginDomain {
        user_domain: "C.DM.10351.1",
        secret: "FA5ZHXSka8y9GHvU91Hz1vWvaDSHE2mGW5B7bpn3fXTW",
    },
    fallback: Some(LoginDomain {
        user_domain: "U.DM.10351.1",
        secret: "HARsQXfeex8vxyaPRAM8fyjqqVuH2uxAGQ3inJ8XxTiB",
    }),
};

const EU_SETTINGS: RegionSettings = RegionSettings {
    region: Region::EU,
    rest_base_url: "https://iot-api.acceleronix.io",
    mqtt_websocket_url: "wss://iot-south.quecteleu.com:8443/ws/v2",
    primary: LoginDomain {
        user_domain: "C.DM.10351.1",
        secret: "FA5ZHXSka8y9GHvU91Hz1vWvaDSHE2mGW5B7bpn3fXTW",
    },
    fallback: None,
};

const CN_SETTINGS: RegionSettings = RegionSettings {
    region: Region::CN,
    rest_base_url: "https://iot-api.quectelcn.com",
    mqtt_websocket_url: "wss://iot-south.quectelcn.com:8443/ws/v2",
    primary: LoginDomain {
        user_domain: "C.DM.5903.1",
        secret: "EufftRJSuWuVY7c6txzGifV9bJcfXHAFa7hXY5doXSn7",
    },
    fallback: None,
};

/// Return the built-in REST/MQTT endpoint and login-domain configuration.
pub fn region_settings(region: Region) -> &'static RegionSettings {
    match region {
        Region::US => &US_SETTINGS,
        Region::EU => &EU_SETTINGS,
        Region::CN => &CN_SETTINGS,
    }
}

/// Cloud access and refresh tokens stored only in memory and redacted in Debug.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct CloudTokens {
    access: SecretString,
    refresh: Option<SecretString>,
    user_id: Option<String>,
    expires_at: Option<u64>,
}

impl CloudTokens {
    /// Access token for authenticated Pecron cloud requests.
    pub fn access_token(&self) -> &str {
        self.access.expose_secret()
    }

    /// Refresh token when the login response supplies one.
    pub fn refresh_token(&self) -> Option<&str> {
        self.refresh.as_ref().map(SecretString::expose_secret)
    }

    /// Account identifier from the access-token claims, when Pecron supplies
    /// it. This value is used only to build the cloud MQTT client identifier.
    pub fn user_id(&self) -> Option<&str> {
        self.user_id.as_deref()
    }

    /// JWT expiration time as Unix seconds, when the token provides `exp`.
    pub fn expires_at(&self) -> Option<u64> {
        self.expires_at
    }

    /// Whether the caller should reauthenticate before `now_unix_seconds`.
    ///
    /// Pecron's monitor refreshes five minutes before expiration by logging in
    /// again with caller-supplied credentials. This crate deliberately does
    /// not retain the email or password.
    pub fn needs_refresh(&self, now_unix_seconds: u64, refresh_before_secs: u64) -> bool {
        self.expires_at.is_none_or(|expires_at| {
            now_unix_seconds.saturating_add(refresh_before_secs) > expires_at
        })
    }
}

impl fmt::Debug for CloudTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudTokens")
            .field("access", &"[REDACTED]")
            .field("refresh", &self.refresh.as_ref().map(|_| "[REDACTED]"))
            .field("user_id", &self.user_id.as_ref().map(|_| "[REDACTED]"))
            .finish()
    }
}

/// Async cloud login client. The password is used only to create a login form
/// and is never retained by this value.
pub struct CloudClient {
    pub(crate) region: Region,
    pub(crate) base_url: Url,
    pub(crate) http: Client,
    pub(crate) tokens: Option<CloudTokens>,
}

impl fmt::Debug for CloudClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudClient")
            .field("region", &self.region)
            .field("base_url", &self.base_url)
            .field("tokens", &self.tokens)
            .finish()
    }
}

impl CloudClient {
    /// Create a client for a built-in region, requiring HTTPS for cloud calls.
    pub fn new(region: Region) -> Result<Self> {
        let settings = region_settings(region);
        let base_url = Url::parse(settings.rest_base_url)
            .map_err(|error| PecronError::InvalidInput(error.to_string()))?;
        let http = Client::builder()
            .https_only(true)
            .timeout(Duration::from_secs(15))
            .build()?;
        Self::with_http_client_and_base_url(region, base_url, http)
    }

    /// Create a client using an application-configured HTTP client and the
    /// built-in endpoint for `region`. This enables embedded applications to
    /// supply proxy, certificate, connection-pool, and timeout policy.
    pub fn with_http_client(region: Region, http: Client) -> Result<Self> {
        let base_url = Url::parse(region_settings(region).rest_base_url)
            .map_err(|error| PecronError::InvalidInput(error.to_string()))?;
        Self::with_http_client_and_base_url(region, base_url, http)
    }

    /// Create a client with an injected HTTP client and endpoint.
    ///
    /// HTTPS is required except for loopback HTTP endpoints, which allows an
    /// embedding application to use a local mock server without risking token
    /// submission to a clear-text remote host. The caller owns the supplied
    /// HTTP client's redirect and certificate policy.
    pub fn with_http_client_and_base_url(
        region: Region,
        base_url: Url,
        http: Client,
    ) -> Result<Self> {
        validate_cloud_base_url(&base_url)?;
        Ok(Self {
            region,
            base_url,
            http,
            tokens: None,
        })
    }

    /// Cloud region used by this client.
    pub fn region(&self) -> Region {
        self.region
    }

    /// Current in-memory tokens, if login has succeeded.
    pub fn tokens(&self) -> Option<&CloudTokens> {
        self.tokens.as_ref()
    }

    /// Whether a caller should log in again before making the next cloud call.
    ///
    /// The decision is deterministic and uses the caller's clock. A 300-second
    /// lead matches `pecron-monitor`'s `_token_needs_refresh` boundary. Calling
    /// [`Self::login`] again replaces the token set after successful auth.
    pub fn token_needs_refresh(&self, now: SystemTime, refresh_before: Duration) -> bool {
        let now_unix_seconds = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
        self.tokens
            .as_ref()
            .is_none_or(|tokens| tokens.needs_refresh(now_unix_seconds, refresh_before.as_secs()))
    }

    /// Authenticate with the Pecron email/password flow.
    ///
    /// North American accounts may still be registered under the older user
    /// domain. That domain is tried once, and only after documented domain
    /// errors (5015, 5031, or 5420) from the primary login.
    pub async fn login(&mut self, email: &str, password: &str) -> Result<()> {
        let settings = region_settings(self.region);
        match self.login_domain(email, password, settings.primary).await {
            Ok(tokens) => {
                self.tokens = Some(tokens);
                Ok(())
            }
            Err(primary_error) => {
                let retry = match &primary_error {
                    PecronError::Authentication {
                        code: Some(code), ..
                    } => DOMAIN_RETRY_CODES.contains(code),
                    _ => false,
                };
                if retry {
                    if let Some(fallback) = settings.fallback {
                        let tokens = self.login_domain(email, password, fallback).await?;
                        self.tokens = Some(tokens);
                        return Ok(());
                    }
                }
                Err(primary_error)
            }
        }
    }

    /// Fetch credentials from the host application and log in without
    /// retaining them after the request completes.
    pub async fn login_with(&mut self, source: &dyn CloudCredentialSource) -> Result<()> {
        let credentials = source.credentials(self.region).await?;
        self.login(credentials.email(), credentials.password())
            .await
    }

    async fn login_domain(
        &self,
        email: &str,
        password: &str,
        domain: LoginDomain,
    ) -> Result<CloudTokens> {
        let random = generate_random();
        let encrypted_password = encrypt_password(password, &random)?;
        let signature = compute_signature(email, &encrypted_password, &random, domain.secret);
        let form = [
            ("email", email),
            ("pwd", encrypted_password.as_str()),
            ("random", random.as_str()),
            ("userDomain", domain.user_domain),
            ("signature", signature.as_str()),
        ];

        let url = self
            .base_url
            .join("/v2/enduser/enduserapi/emailPwdLogin")
            .map_err(|error| PecronError::InvalidInput(error.to_string()))?;
        let response = self
            .http
            .post(url)
            .headers(self.request_headers(None)?)
            .form(&form)
            .send()
            .await?;
        let response = response.error_for_status()?;
        let body: Value = response.json().await?;
        let code = body.get("code").and_then(Value::as_i64).ok_or_else(|| {
            PecronError::InvalidResponse("login response is missing numeric code".into())
        })?;
        if code != 200 {
            return Err(PecronError::Authentication {
                // Do not echo server-controlled error text: a failed auth
                // response could repeat fields from the submitted form.
                message: authentication_error_message(code).to_owned(),
                code: Some(code),
            });
        }
        let data = body
            .get("data")
            .ok_or_else(|| PecronError::InvalidResponse("login response is missing data".into()))?;
        let access = token_value(data, "accessToken")?;
        let user_id = jwt_string_claim(&access, "uid");
        let expires_at = jwt_integer_claim(&access, "exp");
        let refresh = data
            .get("refreshToken")
            .and_then(|value| value.get("token"))
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .map(SecretString::new);
        Ok(CloudTokens {
            access: SecretString::new(access),
            refresh,
            user_id,
            expires_at,
        })
    }

    pub(crate) fn request_headers(&self, token: Option<&str>) -> Result<header::HeaderMap> {
        let mut headers = header::HeaderMap::new();
        headers.insert("X-Q-Language", header::HeaderValue::from_static("en"));
        headers.insert(
            "quec-random-url",
            header::HeaderValue::from_str(&Uuid::new_v4().to_string())
                .map_err(|error| PecronError::InvalidInput(error.to_string()))?,
        );
        headers.insert("app-info", header::HeaderValue::from_static(APP_INFO));
        headers.insert("appId", header::HeaderValue::from_static(APP_ID));
        headers.insert("appVersion", header::HeaderValue::from_static(APP_VERSION));
        headers.insert(
            "appSystemType",
            header::HeaderValue::from_static(APP_SYSTEM_TYPE),
        );
        if let Some(token) = token {
            headers.insert(
                header::AUTHORIZATION,
                header::HeaderValue::from_str(token)
                    .map_err(|error| PecronError::InvalidInput(error.to_string()))?,
            );
        }
        Ok(headers)
    }

    #[cfg(test)]
    pub(crate) fn with_test_endpoint(region: Region, endpoint: Url) -> Self {
        Self {
            region,
            base_url: endpoint,
            http: Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .expect("test HTTP client should build"),
            tokens: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn set_test_access_token(&mut self, token: &str) {
        self.tokens = Some(CloudTokens {
            access: SecretString::new(token),
            refresh: None,
            user_id: None,
            expires_at: None,
        });
    }
}

fn validate_cloud_base_url(url: &Url) -> Result<()> {
    let local_http = url.scheme() == "http"
        && match url.host() {
            Some(Host::Ipv4(address)) => address.is_loopback(),
            Some(Host::Ipv6(address)) => address.is_loopback(),
            Some(Host::Domain(domain)) => {
                domain.eq_ignore_ascii_case("localhost")
                    || domain.to_ascii_lowercase().ends_with(".localhost")
            }
            None => false,
        };
    if (!matches!(url.scheme(), "https") && !local_http)
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(PecronError::InvalidInput(
            "cloud endpoint must be HTTPS, or loopback HTTP for local tests, without credentials, query, or fragment".into(),
        ));
    }
    Ok(())
}

fn authentication_error_message(code: i64) -> &'static str {
    match code {
        5015 => "Pecron rejected the configured user domain",
        5031 => "Pecron does not recognize this account on the configured user domain",
        5420 => "Pecron rejected the login signature",
        _ => "Pecron cloud rejected login",
    }
}

fn token_value(data: &Value, name: &str) -> Result<String> {
    data.get(name)
        .and_then(|value| value.get("token"))
        .and_then(Value::as_str)
        .filter(|token| !token.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            PecronError::InvalidResponse(format!("login response is missing {name}.token"))
        })
}

fn jwt_string_claim(token: &str, claim: &str) -> Option<String> {
    let value = jwt_claim(token, claim)?;
    value
        .as_str()
        .map(str::to_owned)
        .or_else(|| value.as_u64().map(|number| number.to_string()))
}

fn jwt_integer_claim(token: &str, claim: &str) -> Option<u64> {
    let value = jwt_claim(token, claim)?;
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
}

fn jwt_claim(token: &str, claim: &str) -> Option<Value> {
    let payload = token.split('.').nth(1)?;
    let decoded = URL_SAFE
        .decode(payload)
        .or_else(|_| base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(payload))
        .ok()?;
    let claims: Value = serde_json::from_slice(&decoded).ok()?;
    claims.get(claim).cloned()
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, net::SocketAddr, time::Duration};

    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use url::Url;

    use super::{CloudClient, DOMAIN_RETRY_CODES, RegionSettings, region_settings};
    use crate::{PecronError, Region};

    #[test]
    fn access_token_uid_is_read_for_mqtt_identity_and_redacted_in_debug() {
        let payload = URL_SAFE_NO_PAD.encode(br#"{"uid":"user-42","exp":1700000000}"#);
        let token = format!("header.{payload}.signature");
        assert_eq!(
            super::jwt_string_claim(&token, "uid").as_deref(),
            Some("user-42")
        );

        let numeric_payload = URL_SAFE_NO_PAD.encode(br#"{"uid":42}"#);
        let numeric_token = format!("header.{numeric_payload}.signature");
        assert_eq!(
            super::jwt_string_claim(&numeric_token, "uid").as_deref(),
            Some("42")
        );
        assert_eq!(super::jwt_string_claim("not-a-jwt", "uid"), None);

        let tokens = super::CloudTokens {
            access: crate::SecretString::new(token),
            refresh: None,
            user_id: Some("user-42".into()),
            expires_at: Some(1_700_000_000),
        };
        let debug = format!("{tokens:?}");
        assert!(!debug.contains("user-42"));
        assert!(debug.contains("[REDACTED]"));
    }

    #[test]
    fn token_expiry_uses_upstream_strict_five_minute_refresh_boundary() {
        let tokens = super::CloudTokens {
            access: crate::SecretString::new("access"),
            refresh: None,
            user_id: Some("user-42".into()),
            expires_at: Some(10_000),
        };
        assert_eq!(tokens.expires_at(), Some(10_000));
        assert!(!tokens.needs_refresh(9_700, 300));
        assert!(tokens.needs_refresh(9_701, 300));

        let missing_exp = super::CloudTokens {
            expires_at: None,
            ..tokens.clone()
        };
        assert!(missing_exp.needs_refresh(0, 300));
        let mut client =
            CloudClient::with_test_endpoint(Region::EU, Url::parse("http://127.0.0.1:1").unwrap());
        client.tokens = Some(tokens);
        assert!(!client.token_needs_refresh(
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(9_700),
            Duration::from_secs(300),
        ));
        assert!(client.token_needs_refresh(
            std::time::UNIX_EPOCH + std::time::Duration::from_secs(9_701),
            Duration::from_secs(300),
        ));
    }

    async fn scripted_login_server(
        responses: Vec<&'static str>,
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for body in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0_u8; 2048];
                loop {
                    let count = stream.read(&mut chunk).await.unwrap();
                    if count == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..count]);
                    let Some(header_end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                        continue;
                    };
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    if request.len() >= header_end + 4 + content_length {
                        break;
                    }
                }
                requests.push(request);
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            requests
        });
        (address, task)
    }

    fn form_from_request(request: &[u8]) -> HashMap<String, String> {
        let text = String::from_utf8_lossy(request);
        let body = text.split_once("\r\n\r\n").unwrap().1;
        url::form_urlencoded::parse(body.as_bytes())
            .into_owned()
            .collect()
    }

    #[test]
    fn supported_regions_match_upstream_endpoints_and_hide_login_constants() {
        assert_eq!(
            region_settings(Region::US).rest_base_url,
            "https://iot-api.landecia.com"
        );
        assert_eq!(
            region_settings(Region::EU).rest_base_url,
            "https://iot-api.acceleronix.io"
        );
        assert_eq!(
            region_settings(Region::CN).rest_base_url,
            "https://iot-api.quectelcn.com"
        );
        assert!(region_settings(Region::US).fallback.is_some());
        assert!(region_settings(Region::EU).fallback.is_none());
        assert!(region_settings(Region::CN).fallback.is_none());
        let debug = format!("{:?}", region_settings(Region::US));
        assert!(!debug.contains("HARsQXfeex8vxya"));
        assert!(!debug.contains("FA5ZHXSka8y9GHvU"));
        assert_eq!(DOMAIN_RETRY_CODES, [5015, 5031, 5420]);
    }

    #[tokio::test]
    async fn login_posts_upstream_form_and_keeps_tokens_redacted() {
        let body = r#"{"code":200,"data":{"accessToken":{"token":"access-secret"},"refreshToken":{"token":"refresh-secret"}}}"#;
        let (address, server) = scripted_login_server(vec![body]).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::EU, endpoint);
        client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap();
        let requests = server.await.unwrap();
        let request = String::from_utf8_lossy(&requests[0]);
        assert!(request.starts_with("POST /v2/enduser/enduserapi/emailPwdLogin HTTP/1.1"));
        assert!(
            request
                .to_ascii_lowercase()
                .contains("content-type: application/x-www-form-urlencoded")
        );
        let lower_headers = request.to_ascii_lowercase();
        assert!(lower_headers.contains("x-q-language: en"));
        assert!(lower_headers.contains("appid: 633"));
        assert!(lower_headers.contains("appversion: 1.9.0"));
        let form = form_from_request(&requests[0]);
        assert_eq!(
            form.get("email").map(String::as_str),
            Some("owner@example.com")
        );
        assert_eq!(
            form.get("userDomain").map(String::as_str),
            Some("C.DM.10351.1")
        );
        assert_eq!(form.get("random").map(String::len), Some(16));
        assert!(!form["pwd"].contains("synthetic-password"));
        let expected_ciphertext =
            crate::auth::encrypt_password("synthetic-password", &form["random"]).unwrap();
        assert_eq!(form["pwd"], expected_ciphertext);
        assert_eq!(
            form["signature"],
            crate::auth::compute_signature(
                "owner@example.com",
                &form["pwd"],
                &form["random"],
                region_settings(Region::EU).primary.secret,
            )
        );
        assert_eq!(client.tokens().unwrap().access_token(), "access-secret");
        assert_eq!(
            client.tokens().unwrap().refresh_token(),
            Some("refresh-secret")
        );
        let debug = format!("{:?} {:?}", client, client.tokens().unwrap());
        assert!(!debug.contains("access-secret"));
        assert!(!debug.contains("refresh-secret"));
        assert!(!debug.contains("synthetic-password"));
    }

    #[tokio::test]
    async fn us_fallback_only_retries_domain_errors_and_uses_second_domain() {
        let primary_error = r#"{"code":5031,"msg":"domain registration mismatch"}"#;
        let success = r#"{"code":200,"data":{"accessToken":{"token":"fallback-token"}}}"#;
        let (address, server) = scripted_login_server(vec![primary_error, success]).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap();
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            form_from_request(&requests[0])["userDomain"],
            "C.DM.10351.1"
        );
        assert_eq!(
            form_from_request(&requests[1])["userDomain"],
            "U.DM.10351.1"
        );
        assert_ne!(
            form_from_request(&requests[0])["random"],
            form_from_request(&requests[1])["random"]
        );
        assert_eq!(client.tokens().unwrap().access_token(), "fallback-token");
    }

    #[tokio::test]
    async fn wrong_password_does_not_retry_fallback() {
        let wrong_password =
            r#"{"code":5353,"msg":"Password decryption failed: synthetic-password"}"#;
        let (address, server) = scripted_login_server(vec![wrong_password]).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        let error = client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PecronError::Authentication {
                code: Some(5353),
                ..
            }
        ));
        assert!(!error.to_string().contains("synthetic-password"));
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn eu_domain_error_does_not_retry_an_unconfigured_fallback() {
        let invalid_domain = r#"{"code":5015,"msg":"domain not found"}"#;
        let (address, server) = scripted_login_server(vec![invalid_domain]).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::EU, endpoint);
        let error = client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            PecronError::Authentication {
                code: Some(5015),
                ..
            }
        ));
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[test]
    fn region_settings_debug_does_not_derive_domain_secret() {
        fn assert_debug<T: std::fmt::Debug>(_: T) {}
        assert_debug(RegionSettings {
            region: Region::EU,
            rest_base_url: "https://example.invalid",
            mqtt_websocket_url: "wss://example.invalid",
            primary: region_settings(Region::EU).primary,
            fallback: None,
        });
    }
}
