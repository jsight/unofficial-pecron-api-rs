//! Pecron cloud regions, login, and in-memory token handling.

use std::{
    collections::HashSet,
    fmt,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE};
use reqwest::{Client, Url, header};
use serde_json::Value;
use tokio::sync::{Mutex, mpsc, oneshot};
use url::Host;
use uuid::Uuid;

use async_trait::async_trait;

use crate::{
    Device, PecronError, Result, TslProperty,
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

/// In-memory preference for accounts that have signed in through a fallback
/// domain. This value contains no credentials or session tokens.
#[derive(Clone, Copy, Default)]
pub struct CloudLoginPreference {
    fallback_first: bool,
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
    expires_at: Option<(u64, u32)>,
}

impl CloudTokens {
    #[cfg(all(test, feature = "cloud-mqtt"))]
    pub(crate) fn mqtt_test_token(user_id: &str) -> Self {
        Self {
            access: SecretString::new("renewed-synthetic-token"),
            user_id: Some(user_id.into()),
            ..Self::default()
        }
    }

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

    /// Whole Unix seconds from the JWT `exp` claim, when present. Fractional
    /// seconds are retained internally for refresh decisions.
    pub fn expires_at(&self) -> Option<u64> {
        self.expires_at.map(|(seconds, _)| seconds)
    }

    /// Whether the caller should reauthenticate before `now_unix_seconds`.
    ///
    /// Pecron's monitor refreshes five minutes before expiration by logging in
    /// again with caller-supplied credentials. This crate deliberately does
    /// not retain the email or password.
    pub fn needs_refresh(&self, now_unix_seconds: u64, refresh_before_secs: u64) -> bool {
        self.expires_at.is_none_or(|(expires_at, _)| {
            now_unix_seconds.saturating_add(refresh_before_secs) > expires_at
        })
    }

    /// Whether the caller should reauthenticate using an exact wall-clock
    /// instant. This preserves subsecond precision at Pecron's strict refresh
    /// boundary (`now + lead > exp`).
    pub fn needs_refresh_at(&self, now: SystemTime, refresh_before: Duration) -> bool {
        let Some((expires_at, expires_at_nanos)) = self.expires_at else {
            return true;
        };
        let Some(expiration) = UNIX_EPOCH.checked_add(Duration::new(expires_at, expires_at_nanos))
        else {
            // An expiration outside this platform's representable clock range
            // is necessarily beyond any representable caller clock.
            return false;
        };
        now.checked_add(refresh_before)
            .is_none_or(|refresh_at| refresh_at > expiration)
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
#[derive(Clone)]
pub struct CloudClient {
    pub(crate) region: Region,
    pub(crate) base_url: Url,
    pub(crate) http: Client,
    pub(crate) tokens: Option<CloudTokens>,
    used_fallback_domain: bool,
    renewed_bindings: Option<Vec<(String, String)>>,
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
            used_fallback_domain: false,
            renewed_bindings: None,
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

    /// Reuse the last successful domain across isolated attempts for one account.
    pub fn login_preference(&self) -> CloudLoginPreference {
        CloudLoginPreference {
            fallback_first: self.used_fallback_domain,
        }
    }

    /// Set the in-memory login preference before starting an account recovery.
    pub fn set_login_preference(&mut self, preference: CloudLoginPreference) {
        self.used_fallback_domain = preference.fallback_first;
    }

    /// Whether a caller should log in again before making the next cloud call.
    ///
    /// The decision is deterministic and uses the caller's clock. A 300-second
    /// lead matches `pecron-monitor`'s `_token_needs_refresh` boundary. Calling
    /// [`Self::login`] again replaces the token set after successful auth.
    pub fn token_needs_refresh(&self, now: SystemTime, refresh_before: Duration) -> bool {
        self.tokens
            .as_ref()
            .is_none_or(|tokens| tokens.needs_refresh_at(now, refresh_before))
    }

    async fn reauthenticated(&self, email: &str, password: &str) -> Result<Self> {
        let user_id = self.tokens.as_ref().and_then(CloudTokens::user_id);
        let mut client = Self {
            region: self.region,
            base_url: self.base_url.clone(),
            http: self.http.clone(),
            tokens: None,
            used_fallback_domain: self.used_fallback_domain,
            renewed_bindings: None,
        };
        client.login(email, password).await?;
        let refreshed = client
            .tokens
            .as_ref()
            .expect("successful login returned tokens");
        if user_id.is_some() && refreshed.user_id() != user_id {
            return Err(PecronError::Authentication {
                message: "Pecron reauthentication changed the account identity".into(),
                code: None,
            });
        }
        client.check_renewal_expiry(SystemTime::now())?;
        Ok(client)
    }

    fn check_renewal_expiry(&self, now: SystemTime) -> Result<()> {
        let usable_expiration = self
            .tokens
            .as_ref()
            .and_then(|tokens| tokens.expires_at)
            .and_then(|(secs, nanos)| UNIX_EPOCH.checked_add(Duration::new(secs, nanos)));
        if usable_expiration.is_none_or(|expiry| expiry <= now) {
            return Err(PecronError::Authentication {
                message: "Pecron reauthentication returned no usable token expiry".into(),
                code: None,
            });
        }
        Ok(())
    }

    async fn verify_renewal_bindings(&mut self, expected: &[crate::Device]) -> Result<()> {
        let bindings = self.resolve_configured_device_bindings(expected).await?;
        let approved: Vec<_> = expected
            .iter()
            .zip(bindings)
            .filter_map(|(device, found)| {
                let binding = found?;
                // A different product needs a fresh TSL and refreshed controls
                // before the existing route can safely send commands again.
                if binding.product_key != device.product_key
                    || !binding.device_key.eq_ignore_ascii_case(&device.device_key)
                {
                    return None;
                }
                Some((device.product_key.clone(), device.device_key.clone()))
            })
            .collect();
        if approved.is_empty() && !expected.is_empty() {
            return Err(PecronError::InvalidResponse(
                "no Pecron device binding could be verified during reauthentication".into(),
            ));
        }
        if approved.len() != expected.len() {
            log::warn!("Pecron reauthentication left changed device bindings offline");
        }
        self.renewed_bindings = Some(approved);
        Ok(())
    }

    pub(crate) fn check_renewed_device_scope(&self, device: &crate::Device) -> Result<()> {
        if self.renewed_bindings.as_ref().is_some_and(|bindings| {
            !bindings.iter().any(|(product, key)| {
                product == &device.product_key && key.eq_ignore_ascii_case(&device.device_key)
            })
        }) {
            return Err(PecronError::DeviceNotFound(device.device_key.clone()));
        }
        Ok(())
    }

    /// Authenticate with the Pecron email/password flow.
    ///
    /// North American accounts may still be registered under the older user
    /// domain. Try the last successful domain first on subsequent logins.
    /// Switch domains once after a documented domain error (5015, 5031,
    /// or 5420).
    pub async fn login(&mut self, email: &str, password: &str) -> Result<()> {
        let settings = region_settings(self.region);
        let fallback_first = self.used_fallback_domain && settings.fallback.is_some();
        let (first, alternate) = if fallback_first {
            (
                settings.fallback.unwrap_or(settings.primary),
                Some(settings.primary),
            )
        } else {
            (settings.primary, settings.fallback)
        };
        match self.login_domain(email, password, first).await {
            Ok(tokens) => {
                self.tokens = Some(tokens);
                self.used_fallback_domain = fallback_first;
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
                    if let Some(alternate) = alternate {
                        let tokens = self.login_domain(email, password, alternate).await?;
                        self.tokens = Some(tokens);
                        self.used_fallback_domain = !fallback_first;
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
        // Upstream `_do_login` indexes `jwt_payload["uid"]` before returning
        // any token data. Do not accept a successful HTTP response whose JWT
        // cannot provide that required account identity; cloud MQTT needs it.
        let user_id = jwt_string_claim(&access, "uid").ok_or_else(|| {
            PecronError::InvalidResponse(
                "login access token has an invalid payload, missing uid, or non-scalar uid".into(),
            )
        })?;
        let expires_at = jwt_expiration_claim(&access, "exp");
        let refresh = data
            .get("refreshToken")
            .and_then(|value| value.get("token"))
            .and_then(Value::as_str)
            .filter(|token| !token.is_empty())
            .map(SecretString::new);
        Ok(CloudTokens {
            access: SecretString::new(access),
            refresh,
            user_id: Some(user_id),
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
            used_fallback_domain: false,
            renewed_bindings: None,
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

/// Owns token renewal for a long-running authenticated Pecron session.
pub struct CloudSessionRenewal {
    task: Option<tokio::task::JoinHandle<()>>,
}

/// The current cloud binding and decoding catalog for one managed device.
/// `device` keeps the host's identity while `binding` carries the wire keys.
#[derive(Clone)]
pub struct CloudRenewalDevice {
    pub device: Device,
    pub binding: Option<Device>,
    pub properties: Vec<TslProperty>,
}

/// Verified binding changes for a host to install while cloud I/O is paused.
pub struct CloudRenewalHandoff {
    pub devices: Vec<CloudRenewalDevice>,
    /// Stable keys whose binding was added, removed or changed.
    pub changed_keys: Vec<String>,
    account_status: crate::AccountDeviceSnapshot,
    ready: oneshot::Sender<()>,
}

impl CloudRenewalHandoff {
    /// Return availability from the binding fallback snapshot, if fetched.
    pub fn account_online(&self, device: &CloudRenewalDevice) -> Option<bool> {
        self.account_status.online(device.binding.as_ref()?)
    }

    /// Allow cloud I/O to resume after the host installs the new routes.
    pub fn routes_installed(self) {
        let _ = self.ready.send(());
    }
}

enum CloudRenewalBindings {
    Fixed(Vec<Device>),
    Managed {
        devices: Vec<CloudRenewalDevice>,
        handoffs: mpsc::Sender<CloudRenewalHandoff>,
        pending_keys: HashSet<String>,
    },
}

async fn prepare_renewal_devices(
    client: &mut CloudClient,
    devices: &[CloudRenewalDevice],
) -> Result<(
    Vec<CloudRenewalDevice>,
    Vec<String>,
    crate::AccountDeviceSnapshot,
)> {
    let candidates: Vec<_> = devices
        .iter()
        .map(|entry| entry.binding.as_ref().unwrap_or(&entry.device).clone())
        .collect();
    let (resolved, status) = client
        .resolve_configured_bindings(&candidates, false)
        .await?;
    let mut verified = Vec::with_capacity(devices.len());
    let mut changed_keys = Vec::new();
    for (previous, binding) in devices.iter().zip(resolved) {
        let binding_changed = match (&previous.binding, &binding) {
            (Some(old), Some(new)) => {
                old.product_key != new.product_key || old.device_key != new.device_key
            }
            (None, None) => false,
            _ => true,
        };
        let properties = match &binding {
            Some(binding) if binding_changed || previous.properties.is_empty() => {
                match client.get_product_tsl_catalog(binding).await {
                    Ok(catalog) if catalog.is_complete() => catalog.into_properties(),
                    // None of the previous product's IDs are safe here.
                    _ => Vec::new(),
                }
            }
            None if binding_changed => Vec::new(),
            _ => previous.properties.clone(),
        };
        if binding_changed || (previous.properties.is_empty() && !properties.is_empty()) {
            changed_keys.push(previous.device.device_key.clone());
        }
        verified.push(CloudRenewalDevice {
            device: previous.device.clone(),
            binding,
            properties,
        });
    }
    client.renewed_bindings = Some(
        verified
            .iter()
            .filter_map(|entry| entry.binding.as_ref())
            .map(|binding| (binding.product_key.clone(), binding.device_key.clone()))
            .collect(),
    );
    Ok((verified, changed_keys, status))
}

impl CloudSessionRenewal {
    /// Start renewal with the current authenticated client and account
    /// credentials. The task pauses MQTT before refreshing. Failed login
    /// attempts leave cloud requests inactive until reauthentication succeeds.
    pub fn start(
        client: Arc<Mutex<CloudClient>>,
        email: String,
        password: SecretString,
        devices: Vec<crate::Device>,
        #[cfg(feature = "cloud-mqtt")] mqtt: Option<crate::CloudMqttHandle>,
    ) -> Self {
        Self::spawn(
            client,
            email,
            password,
            CloudRenewalBindings::Fixed(devices),
            None,
            #[cfg(feature = "cloud-mqtt")]
            mqtt,
        )
    }

    /// Start renewal for a host that can replace routes while retaining its
    /// monitor, local transports and rule engine. The host receives a handoff
    /// before the refreshed client and MQTT routes become active.
    pub fn start_managed(
        client: Arc<Mutex<CloudClient>>,
        email: String,
        password: SecretString,
        devices: Vec<CloudRenewalDevice>,
        #[cfg(feature = "cloud-mqtt")] mqtt: Option<crate::CloudMqttHandle>,
    ) -> (Self, mpsc::Receiver<CloudRenewalHandoff>) {
        Self::start_managed_with_warmup(
            client,
            email,
            password,
            devices,
            None,
            #[cfg(feature = "cloud-mqtt")]
            mqtt,
        )
    }

    /// Start managed renewal and finish an outstanding reporting reset before
    /// suspending the current cloud routes.
    pub fn start_managed_with_warmup(
        client: Arc<Mutex<CloudClient>>,
        email: String,
        password: SecretString,
        devices: Vec<CloudRenewalDevice>,
        warmup: Option<crate::warmup::WarmupRenewal>,
        #[cfg(feature = "cloud-mqtt")] mqtt: Option<crate::CloudMqttHandle>,
    ) -> (Self, mpsc::Receiver<CloudRenewalHandoff>) {
        let (handoffs, receiver) = mpsc::channel(1);
        let renewal = Self::spawn(
            client,
            email,
            password,
            CloudRenewalBindings::Managed {
                devices,
                handoffs,
                pending_keys: HashSet::new(),
            },
            warmup,
            #[cfg(feature = "cloud-mqtt")]
            mqtt,
        );
        (renewal, receiver)
    }

    fn spawn(
        client: Arc<Mutex<CloudClient>>,
        email: String,
        password: SecretString,
        mut bindings: CloudRenewalBindings,
        mut warmup: Option<crate::warmup::WarmupRenewal>,
        #[cfg(feature = "cloud-mqtt")] mqtt: Option<crate::CloudMqttHandle>,
    ) -> Self {
        let task = tokio::spawn(async move {
            const LEAD: Duration = Duration::from_secs(300);
            const RETRY_INTERVAL: Duration = Duration::from_secs(60);
            let mut current = client.lock().await.clone();
            let Some(initial) = current.tokens() else {
                return;
            };
            if initial.expires_at.is_none() {
                // A token without an expiry still allows startup. Refresh
                // it at the next check once the initial routes are usable.
                tokio::time::sleep(RETRY_INTERVAL).await;
            }
            loop {
                let now = SystemTime::now();
                let expires_at = current
                    .tokens()
                    .and_then(|tokens| tokens.expires_at)
                    .and_then(|(seconds, nanos)| {
                        UNIX_EPOCH.checked_add(Duration::new(seconds, nanos))
                    });
                if let Some(expires_at) =
                    expires_at.filter(|_| !current.token_needs_refresh(now, LEAD))
                {
                    let wait = expires_at
                        .duration_since(now)
                        .unwrap_or_default()
                        .saturating_sub(LEAD);
                    tokio::time::sleep(wait.max(Duration::from_millis(1))).await;
                    continue;
                }
                if let Some(warmup) = warmup.take() {
                    warmup.finish_warmup().await;
                }
                #[cfg(feature = "cloud-mqtt")]
                if let Some(handle) = mqtt.as_ref() {
                    if handle.suspend_for_reauthentication().await.is_err() {
                        log::warn!("Pecron cloud MQTT was unavailable during reauthentication");
                    }
                }
                client.lock().await.tokens = None;
                loop {
                    let refreshed = async {
                        let mut refreshed = current
                            .reauthenticated(&email, password.expose_secret())
                            .await?;
                        current.set_login_preference(refreshed.login_preference());
                        let managed = match &mut bindings {
                            CloudRenewalBindings::Fixed(devices) => {
                                refreshed.verify_renewal_bindings(devices).await?;
                                None
                            }
                            CloudRenewalBindings::Managed {
                                devices,
                                handoffs,
                                pending_keys,
                            } => {
                                let (devices, changed_keys, account_status) =
                                    prepare_renewal_devices(&mut refreshed, devices).await?;
                                pending_keys.extend(changed_keys);
                                if !pending_keys.is_empty() {
                                    refreshed.check_renewal_expiry(SystemTime::now())?;
                                    // The host might have applied an interrupted handoff.
                                    // Reconcile its keys even if a later attempt finds the
                                    // original binding again.
                                    let changed_keys = devices
                                        .iter()
                                        .filter(|entry| {
                                            pending_keys.contains(&entry.device.device_key)
                                        })
                                        .map(|entry| entry.device.device_key.clone())
                                        .collect();
                                    let (ready, installed) = oneshot::channel();
                                    let dropped = || {
                                        PecronError::Transport(
                                            "managed cloud renewal handoff was interrupted".into(),
                                        )
                                    };
                                    handoffs
                                        .send(CloudRenewalHandoff {
                                            devices: devices.clone(),
                                            changed_keys,
                                            account_status,
                                            ready,
                                        })
                                        .await
                                        .map_err(|_| dropped())?;
                                    installed.await.map_err(|_| dropped())?;
                                }
                                Some(devices)
                            }
                        };
                        // Binding checks and an in-flight REST request can
                        // outlast a near-expiry token from the login response.
                        let mut active = client.lock().await;
                        refreshed.check_renewal_expiry(SystemTime::now())?;
                        *active = refreshed.clone();
                        Ok::<_, PecronError>((refreshed, managed))
                    }
                    .await;
                    match refreshed {
                        Ok((refreshed, managed)) => {
                            #[cfg(feature = "cloud-mqtt")]
                            if let Some(handle) = mqtt.as_ref() {
                                let tokens = refreshed
                                    .tokens()
                                    .expect("successful reauthentication returned tokens");
                                let resumed = if let Some(devices) = managed.as_ref() {
                                    let routes = devices
                                        .iter()
                                        .filter_map(|entry| {
                                            entry.binding.as_ref().map(|binding| (entry, binding))
                                        })
                                        .map(|(entry, binding)| {
                                            let route = crate::MqttDevice::try_from(binding)?
                                                .with_device_key_alias(&entry.device.device_key)?;
                                            Ok((route, entry.properties.clone()))
                                        })
                                        .collect::<Result<Vec<_>>>();
                                    routes.and_then(|routes| {
                                        handle.resume_with_routes(tokens, routes)
                                    })
                                } else {
                                    handle.resume_with_verified_devices(
                                        tokens,
                                        refreshed.renewed_bindings.as_ref().map(|bindings| {
                                            bindings
                                                .iter()
                                                .map(|(_, key)| key.to_ascii_lowercase())
                                                .collect()
                                        }),
                                    )
                                };
                                if resumed.is_err() {
                                    log::warn!(
                                        "Pecron cloud MQTT could not resume after reauthentication"
                                    );
                                }
                            }
                            if let (
                                CloudRenewalBindings::Managed {
                                    devices,
                                    pending_keys,
                                    ..
                                },
                                Some(managed),
                            ) = (&mut bindings, managed)
                            {
                                *devices = managed;
                                pending_keys.clear();
                            }
                            current = refreshed;
                            break;
                        }
                        Err(_) => {
                            log::warn!(
                                "Pecron cloud reauthentication failed; retrying after cooldown"
                            );
                            tokio::time::sleep(RETRY_INTERVAL).await;
                        }
                    }
                }
                // Guard against immediate loops if the vendor issues another
                // short-lived token whose expiry is already in the lead window.
                if current.token_needs_refresh(SystemTime::now(), LEAD) {
                    tokio::time::sleep(RETRY_INTERVAL).await;
                }
            }
        });
        Self { task: Some(task) }
    }

    /// Stop renewal and release the retained account credentials.
    pub async fn stop(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl Drop for CloudSessionRenewal {
    fn drop(&mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
        }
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
    match value {
        Value::String(text) => Some(text),
        Value::Null => Some("None".to_owned()),
        Value::Bool(value) => Some(if value { "True" } else { "False" }.to_owned()),
        Value::Number(number) => Some(crate::rules::python_number_text(&number)),
        Value::Array(_) | Value::Object(_) => None,
    }
}

fn jwt_expiration_claim(token: &str, claim: &str) -> Option<(u64, u32)> {
    let value = jwt_claim(token, claim)?;
    match value {
        Value::Number(number) => {
            let rendered = number.to_string();
            if let Ok(integer) = rendered.parse::<u64>() {
                return Some((integer, 0));
            }
            let seconds = number.as_f64().or_else(|| rendered.parse::<f64>().ok())?;
            if seconds.is_nan() || seconds < 0.0 {
                return Some((0, 0));
            }
            if !seconds.is_finite() {
                return Some((u64::MAX, 999_999_999));
            }
            Duration::try_from_secs_f64(seconds)
                .ok()
                .map(|duration| (duration.as_secs(), duration.subsec_nanos()))
                .or(Some((u64::MAX, 999_999_999)))
        }
        Value::String(text) => text.parse::<u64>().ok().map(|seconds| (seconds, 0)),
        Value::Null | Value::Bool(_) | Value::Array(_) | Value::Object(_) => None,
    }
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
        let scalar_cases = [
            (br#"{"uid":-42}"#.as_slice(), Some("-42")),
            (br#"{"uid":true}"#.as_slice(), Some("True")),
            (br#"{"uid":false}"#.as_slice(), Some("False")),
            (br#"{"uid":null}"#.as_slice(), Some("None")),
            (br#"{"uid":1.5}"#.as_slice(), Some("1.5")),
            (br#"{"uid":1.00}"#.as_slice(), Some("1.0")),
            (br#"{"uid":0.10000000000000001}"#.as_slice(), Some("0.1")),
            (br#"{"uid":[]}"#.as_slice(), None),
            (br#"{"uid":{}}"#.as_slice(), None),
        ];
        for (claims, expected) in scalar_cases {
            let payload = URL_SAFE_NO_PAD.encode(claims);
            let token = format!("header.{payload}.signature");
            assert_eq!(super::jwt_string_claim(&token, "uid").as_deref(), expected);
        }
        assert_eq!(super::jwt_string_claim("not-a-jwt", "uid"), None);

        let tokens = super::CloudTokens {
            access: crate::SecretString::new(token),
            refresh: None,
            user_id: Some("user-42".into()),
            expires_at: Some((1_700_000_000, 0)),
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
            expires_at: Some((10_000, 0)),
        };
        assert_eq!(tokens.expires_at(), Some(10_000));
        assert!(!tokens.needs_refresh(9_700, 300));
        assert!(tokens.needs_refresh(9_701, 300));
        assert!(!tokens.needs_refresh_at(
            std::time::UNIX_EPOCH + Duration::from_millis(9_700_000),
            Duration::from_secs(300),
        ));
        assert!(tokens.needs_refresh_at(
            std::time::UNIX_EPOCH + Duration::from_millis(9_700_500),
            Duration::from_secs(300),
        ));

        let missing_exp = super::CloudTokens {
            expires_at: None,
            ..tokens.clone()
        };
        assert!(missing_exp.needs_refresh(0, 300));
        assert!(missing_exp.needs_refresh_at(std::time::UNIX_EPOCH, Duration::from_secs(300)));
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
        assert!(client.token_needs_refresh(
            std::time::UNIX_EPOCH + Duration::from_millis(9_700_500),
            Duration::from_secs(300),
        ));
    }

    #[test]
    fn jwt_float_expiration_retains_python_json_numeric_semantics() {
        let payload = URL_SAFE_NO_PAD.encode(br#"{"uid":"user","exp":10000.5}"#);
        let token = format!("header.{payload}.signature");
        let expiration = super::jwt_expiration_claim(&token, "exp");
        assert_eq!(expiration, Some((10_000, 500_000_000)));

        let tokens = super::CloudTokens {
            access: crate::SecretString::new(token),
            refresh: None,
            user_id: Some("user".into()),
            expires_at: expiration,
        };
        assert_eq!(tokens.expires_at(), Some(10_000));
        assert!(!tokens.needs_refresh_at(
            std::time::UNIX_EPOCH + Duration::from_millis(9_700_500),
            Duration::from_secs(300),
        ));
        assert!(tokens.needs_refresh_at(
            std::time::UNIX_EPOCH + Duration::from_micros(9_700_500_001),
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
        // No `exp` claim is intentional: upstream defaults that optional claim
        // to zero but still requires `uid` by direct indexing.
        let body = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ1c2VyLTQyIn0.signature"},"refreshToken":{"token":"refresh-secret"}}}"#;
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
        assert_eq!(
            client.tokens().unwrap().access_token(),
            "header.eyJ1aWQiOiJ1c2VyLTQyIn0.signature"
        );
        assert_eq!(client.tokens().unwrap().user_id(), Some("user-42"));
        assert_eq!(client.tokens().unwrap().expires_at(), None);
        assert_eq!(
            client.tokens().unwrap().refresh_token(),
            Some("refresh-secret")
        );
        let debug = format!("{:?} {:?}", client, client.tokens().unwrap());
        assert!(!debug.contains("header.eyJ1aWQiOiJ1c2VyLTQyIn0.signature"));
        assert!(!debug.contains("user-42"));
        assert!(!debug.contains("refresh-secret"));
        assert!(!debug.contains("synthetic-password"));
    }

    #[tokio::test]
    async fn login_accepts_signed_numeric_uid_without_an_exp_claim() {
        let body =
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOi00Mn0.signature"}}}"#;
        let (address, server) = scripted_login_server(vec![body]).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::EU, endpoint);

        client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap();

        assert_eq!(client.tokens().unwrap().user_id(), Some("-42"));
        assert_eq!(client.tokens().unwrap().expires_at(), None);
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn malformed_or_uidless_login_tokens_fail_without_replacing_existing_tokens() {
        // These correspond to upstream's direct JWT segment decode/JSON
        // access and `jwt_payload["uid"]` lookup in cloud_api._do_login.
        let cases = [
            (
                "missing second segment",
                r#"{"code":200,"data":{"accessToken":{"token":"not-a-jwt"}}}"#,
                "not-a-jwt",
            ),
            (
                "invalid base64",
                r#"{"code":200,"data":{"accessToken":{"token":"header.%%%.signature"}}}"#,
                "header.%%%.signature",
            ),
            (
                "invalid JSON payload",
                r#"{"code":200,"data":{"accessToken":{"token":"header.c2VjcmV0LXRva2Vu.signature"}}}"#,
                "header.c2VjcmV0LXRva2Vu.signature",
            ),
            (
                "non-object claims",
                r#"{"code":200,"data":{"accessToken":{"token":"header.W10.signature"}}}"#,
                "header.W10.signature",
            ),
            (
                "missing uid claim",
                r#"{"code":200,"data":{"accessToken":{"token":"header.e30.signature"}}}"#,
                "header.e30.signature",
            ),
            (
                "container uid claim",
                r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOnsiaWQiOjQyfX0.signature"}}}"#,
                "header.eyJ1aWQiOnsiaWQiOjQyfX0.signature",
            ),
        ];

        for (label, body, malformed_token) in cases {
            let (address, server) = scripted_login_server(vec![body]).await;
            let endpoint = Url::parse(&format!("http://{address}")).unwrap();
            let mut client = CloudClient::with_test_endpoint(Region::EU, endpoint);
            client.set_test_access_token("previous-token");

            let error = client
                .login("owner@example.com", "synthetic-password")
                .await
                .expect_err(label);

            assert!(
                matches!(&error, PecronError::InvalidResponse(_)),
                "case {label}: {error:?}"
            );
            assert_eq!(
                client.tokens().unwrap().access_token(),
                "previous-token",
                "case {label} replaced the existing token set"
            );
            let message = error.to_string();
            assert!(
                !message.contains(malformed_token),
                "case {label} leaked token"
            );
            assert!(
                !message.contains("secret-token"),
                "case {label} leaked payload"
            );
            assert!(!message.contains("synthetic-password"));
            assert!(!message.contains("owner@example.com"));
            assert_eq!(server.await.unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn fallback_retry_codes_use_fallback_secret_and_fresh_nonce() {
        // Upstream TestDomainFallback separately pins 5015, 5031, and 5420.
        let cases = [
            (
                "5015 / test_fallback_on_domain_not_exist",
                r#"{"code":5015,"msg":"domain does not exist"}"#,
            ),
            (
                "5031 / test_fallback_on_email_not_registered",
                r#"{"code":5031,"msg":"email not registered on domain"}"#,
            ),
            (
                "5420 / test_fallback_on_signature_failed",
                r#"{"code":5420,"msg":"signature mismatch"}"#,
            ),
        ];
        let success = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJmYWxsYmFjay11c2VyIn0.signature"}}}"#;
        for (label, primary_error) in cases {
            let (address, server) = scripted_login_server(vec![primary_error, success]).await;
            let endpoint = Url::parse(&format!("http://{address}")).unwrap();
            let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
            client
                .login("owner@example.com", "synthetic-password")
                .await
                .unwrap_or_else(|error| panic!("case {label}: {error}"));
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), 2, "case {label}");
            let primary = form_from_request(&requests[0]);
            let fallback = form_from_request(&requests[1]);
            assert_eq!(primary["userDomain"], "C.DM.10351.1", "case {label}");
            assert_eq!(fallback["userDomain"], "U.DM.10351.1", "case {label}");
            assert_ne!(primary["random"], fallback["random"], "case {label}");
            let expected_fallback_signature = crate::auth::compute_signature(
                "owner@example.com",
                &fallback["pwd"],
                &fallback["random"],
                region_settings(Region::US).fallback.unwrap().secret,
            );
            assert_eq!(
                fallback["signature"], expected_fallback_signature,
                "case {label}"
            );
            assert_ne!(
                fallback["signature"],
                crate::auth::compute_signature(
                    "owner@example.com",
                    &fallback["pwd"],
                    &fallback["random"],
                    region_settings(Region::US).primary.secret,
                ),
                "case {label}: fallback signature used the primary secret"
            );
            assert_eq!(
                client.tokens().unwrap().access_token(),
                "header.eyJ1aWQiOiJmYWxsYmFjay11c2VyIn0.signature",
                "case {label}"
            );
            assert_eq!(client.tokens().unwrap().user_id(), Some("fallback-user"));
        }
    }

    #[tokio::test]
    async fn reauthentication_reuses_last_successful_domain_and_can_switch_back() {
        let domain_error = r#"{"code":5031,"msg":"email not registered on this domain"}"#;
        let success = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJvd25lciIsImV4cCI6NDAwMDAwMDAwMH0.signature"}}}"#;
        let (address, server) = scripted_login_server(vec![
            domain_error,
            success,
            success,
            domain_error,
            success,
            success,
        ])
        .await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap();
        for _ in 0..3 {
            client = client
                .reauthenticated("owner@example.com", "synthetic-password")
                .await
                .unwrap();
            assert_eq!(client.tokens().unwrap().user_id(), Some("owner"));
        }
        let requests = server.await.unwrap();
        let attempted_domains = requests
            .iter()
            .map(|request| form_from_request(request)["userDomain"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            attempted_domains,
            [
                "C.DM.10351.1",
                "U.DM.10351.1",
                "U.DM.10351.1",
                "U.DM.10351.1",
                "C.DM.10351.1",
                "C.DM.10351.1"
            ],
        );
    }

    #[tokio::test]
    async fn us_second_domain_failure_propagates_without_a_third_request() {
        // Upstream TestDomainFallback::test_both_domains_fail_raises_fallback_error.
        let primary_error = r#"{"code":5015,"msg":"primary domain unavailable"}"#;
        let fallback_error = r#"{"code":5031,"msg":"fallback account not registered"}"#;
        let (address, server) = scripted_login_server(vec![primary_error, fallback_error]).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);

        let error = client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap_err();

        assert!(matches!(
            error,
            PecronError::Authentication {
                code: Some(5031),
                ..
            }
        ));
        assert_eq!(server.await.unwrap().len(), 2);
        assert!(client.tokens().is_none());
    }

    #[tokio::test]
    async fn us_primary_success_does_not_attempt_fallback() {
        // Upstream TestDomainFallback::test_primary_succeeds_no_fallback_attempted.
        let success = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJwcmltYXJ5LXVzZXIifQ.signature"}}}"#;
        let (address, server) = scripted_login_server(vec![success]).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);

        client
            .login("owner@example.com", "synthetic-password")
            .await
            .unwrap();

        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(
            form_from_request(&requests[0])["userDomain"],
            "C.DM.10351.1"
        );
        assert_eq!(client.tokens().unwrap().user_id(), Some("primary-user"));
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
