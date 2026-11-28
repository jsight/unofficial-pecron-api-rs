//! Authenticated cloud reads for devices, attributes, metadata, and TSL.

use std::collections::HashMap;

use reqwest::Method;
use serde_json::{Map, Value, json};

use crate::{
    CloudClient, CloudTokens, PecronError, Result,
    cloud::fallback::CloudRetryPolicy,
    model::{CommandResult, Device, DeviceProperties, PropertyValue, SecretString, TslProperty},
    telemetry::DeviceTelemetry,
};

const API_PREFIX: &str = "/v2/binding/enduserapi/";

impl CloudClient {
    /// List devices bound to the logged-in account.
    pub async fn get_devices(&self) -> Result<Vec<Device>> {
        let result = self
            .api_request(Method::GET, "userDeviceList", None, None)
            .await?;
        let items = match &result {
            Value::Array(items) => Some(items),
            Value::Object(object) => object.get("list").and_then(Value::as_array),
            _ => None,
        };
        Ok(items
            .into_iter()
            .flatten()
            .filter_map(|item| serde_json::from_value(item.clone()).ok())
            .collect())
    }

    /// Fetch and normalize the current cloud business attributes for a device.
    ///
    /// Firmware and MCU versions are refreshed on the supplied device when the
    /// cloud includes them in its `deviceData` object.
    pub async fn get_device_properties(&self, device: &mut Device) -> Result<DeviceProperties> {
        let result = self.get_device_business_attributes_raw(device).await?;
        if let Some(device_data) = result.get("deviceData") {
            if let Some(version) = api_string(device_data.get("version")) {
                device.firmware_version = Some(version);
            }
            if let Some(version) = api_string(device_data.get("mcuVersion")) {
                device.mcu_version = Some(version);
            }
        }
        let properties = result
            .get("customizeTslInfo")
            .and_then(Value::as_array)
            .map(Vec::as_slice)
            .unwrap_or_default();
        Ok(DeviceProperties::from_api(properties))
    }

    /// Fetch the complete raw business-attributes response for diagnostics or
    /// callers that need fields outside the normalized property model.
    pub async fn get_device_business_attributes_raw(&self, device: &Device) -> Result<Value> {
        if device.product_key.is_empty() || device.device_key.is_empty() {
            return Err(PecronError::InvalidInput(
                "device product key and device key are required for an attribute read".into(),
            ));
        }
        let query = device_query(device);
        match self
            .api_request(
                Method::GET,
                "getDeviceBusinessAttributes",
                Some(&query),
                None,
            )
            .await
        {
            Err(PecronError::Api { code, message }) if code == 404 || code == 4004 => {
                Err(PecronError::DeviceNotFound(message))
            }
            result => result,
        }
    }

    /// Fetch REST attributes normalized to the same state type used for
    /// MQTT, Wi-Fi TTLV, and BLE TTLV property maps.
    pub async fn get_device_telemetry(&self, device: &mut Device) -> Result<DeviceTelemetry> {
        let properties = self.get_device_properties(device).await?;
        Ok(DeviceTelemetry::from_raw_properties(&properties.raw))
    }

    /// Fetch REST telemetry with the same bounded retry policy as cloud
    /// property reads, then normalize it to [`DeviceTelemetry`].
    pub async fn get_device_telemetry_with_retry(
        &self,
        device: &mut Device,
        policy: CloudRetryPolicy,
    ) -> Result<DeviceTelemetry> {
        let properties = self
            .get_device_properties_with_retry(device, policy)
            .await?;
        Ok(DeviceTelemetry::from_raw_properties(&properties.raw))
    }

    /// Fetch cloud properties as a REST fallback, retrying transient read
    /// failures with a bounded backoff. Callers should use
    /// [`crate::cloud::fallback::should_fetch_rest`] before invoking this when
    /// MQTT telemetry may still be fresh. Rate-limit responses are returned
    /// immediately so a monitor can respect the account quota.
    pub async fn get_device_properties_with_retry(
        &self,
        device: &mut Device,
        policy: CloudRetryPolicy,
    ) -> Result<DeviceProperties> {
        let mut attempt = 0_u8;
        loop {
            attempt += 1;
            match self.get_device_properties(device).await {
                Ok(properties) => return Ok(properties),
                Err(error) if attempt < policy.max_attempts() && retryable_cloud_read(&error) => {
                    tokio::time::sleep(policy.delay_before_retry(attempt)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Fetch unnormalized device metadata as returned by `deviceInfo`.
    pub async fn get_device_info(&self, device: &Device) -> Result<Value> {
        self.api_request(Method::GET, "deviceInfo", Some(&device_query(device)), None)
            .await
    }

    /// Fetch product TSL definitions, including writable properties and specs.
    pub async fn get_product_tsl(&self, device: &Device) -> Result<Vec<TslProperty>> {
        let query = Map::from_iter([("pk".to_owned(), Value::String(device.product_key.clone()))]);
        let result = self
            .api_request(Method::GET, "productTSL", Some(&query), None)
            .await?;
        let parsed_tsl_json = match result.get("tslJson") {
            Some(Value::String(text)) => serde_json::from_str::<Value>(text).ok(),
            Some(value @ Value::Object(_)) => Some(value.clone()),
            _ => None,
        };
        let properties = parsed_tsl_json
            .as_ref()
            .and_then(|value| value.get("properties"))
            .or_else(|| result.get("properties"))
            .and_then(Value::as_array)
            .or_else(|| result.as_array());
        Ok(properties
            .into_iter()
            .flatten()
            .filter_map(TslProperty::from_api)
            .collect())
    }

    /// Fetch binding metadata used by discovery and diagnostics.
    pub async fn get_device_binding_info(&self, device: &Device) -> Result<Value> {
        self.api_request(
            Method::GET,
            "getDeviceBindingInfo",
            Some(&device_query(device)),
            None,
        )
        .await
    }

    /// Retrieve the existing device-local auth key through Pecron's read-only
    /// endpoint. The returned 16-byte Base64 key is validated and redacted.
    pub async fn get_device_auth_key(&self, device: &Device) -> Result<SecretString> {
        self.request_device_auth_key(device, "getAuthKey").await
    }

    /// Explicitly rotate the device-local auth key. This may invalidate keys
    /// already configured on other clients; call only after user confirmation.
    pub async fn regenerate_device_auth_key(&self, device: &Device) -> Result<SecretString> {
        self.request_device_auth_key(device, "regenerateAuthKey")
            .await
    }

    /// Try the read-only endpoint first. Rotation is only attempted when the
    /// caller explicitly opts in and the read endpoint returns an API or HTTP
    /// error. Upstream Pecron setup falls back to `regenerateAuthKey` when
    /// `getAuthKey` is unavailable (including HTTP 404 responses).
    pub async fn get_device_auth_key_with_optional_regeneration(
        &self,
        device: &Device,
        allow_regeneration: bool,
    ) -> Result<SecretString> {
        match self.get_device_auth_key(device).await {
            Err(PecronError::Api { .. } | PecronError::Http(_)) if allow_regeneration => {
                self.regenerate_device_auth_key(device).await
            }
            result => result,
        }
    }

    async fn request_device_auth_key(
        &self,
        device: &Device,
        endpoint: &str,
    ) -> Result<SecretString> {
        if device.product_key.is_empty() || device.device_key.is_empty() {
            return Err(PecronError::InvalidInput(
                "device product key and device key are required for auth-key retrieval".into(),
            ));
        }
        let tokens = self
            .tokens
            .as_ref()
            .ok_or_else(|| PecronError::Authentication {
                message: "log in before making a cloud request".to_owned(),
                code: None,
            })?;
        let path = format!("{API_PREFIX}{endpoint}");
        let url = self
            .base_url
            .join(&path)
            .map_err(|error| PecronError::InvalidInput(error.to_string()))?;
        let response = self
            .http
            .post(url)
            .headers(self.request_headers(Some(tokens.access_token()))?)
            .form(&[
                ("pk", device.product_key.as_str()),
                ("dk", device.device_key.as_str()),
            ])
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .map(std::time::Duration::from_secs);
            return Err(PecronError::RateLimited {
                code: None,
                message: "Pecron cloud returned HTTP 429".into(),
                retry_after,
            });
        }
        let response = response.error_for_status()?;
        let envelope: Value = response.json().await?;
        let code = envelope
            .get("code")
            .and_then(Value::as_i64)
            .ok_or_else(|| {
                PecronError::InvalidResponse("auth-key response is missing numeric code".into())
            })?;
        if code != 200 {
            return Err(PecronError::Api {
                code,
                message: "Pecron rejected the device auth-key request".into(),
            });
        }
        let key = envelope
            .get("data")
            .and_then(|data| data.get("authKey"))
            .and_then(Value::as_str)
            .filter(|key| !key.is_empty())
            .ok_or_else(|| {
                PecronError::InvalidResponse("auth-key response is missing data.authKey".into())
            })?;
        crate::transport::tcp::AuthKey::from_base64(key)?;
        Ok(SecretString::new(key))
    }

    /// Fetch the current cloud online-state record for a device.
    pub async fn get_device_online_status(&self, device: &Device) -> Result<Value> {
        self.api_request(
            Method::GET,
            "getDeviceOnlineStatus",
            Some(&device_query(device)),
            None,
        )
        .await
    }

    /// Fetch a typed online flag from the cloud status endpoint.
    ///
    /// Returns `None` if the service omits or sends an unrecognized status
    /// value. Accepted upstream shapes include `online`, `value`, and
    /// `onlineStatus` with bool, integer, or common string values.
    pub async fn is_device_online(&self, device: &Device) -> Result<Option<bool>> {
        self.get_device_online_status(device)
            .await
            .map(|value| online_flag(&value))
    }

    /// Fetch a product catalog mapping of product key to display name.
    pub async fn get_product_catalog(&self) -> Result<Map<String, Value>> {
        let query = Map::from_iter([
            ("pageNum".to_owned(), json!(1)),
            ("pageSize".to_owned(), json!(100)),
        ]);
        let result = self
            .api_request(
                Method::GET,
                "/v2/enduser/enduserapi/getProductList",
                Some(&query),
                None,
            )
            .await?;
        let mut products = Map::new();
        if let Some(items) = result.get("list").and_then(Value::as_array) {
            for item in items {
                if let (Some(key), Some(name)) = (
                    item.get("productKey").and_then(Value::as_str),
                    item.get("name"),
                ) {
                    products.insert(key.to_owned(), name.clone());
                }
            }
        }
        Ok(products)
    }

    /// Write one or more cloud properties for an explicitly selected device.
    ///
    /// The Pecron endpoint expects `data` to contain a JSON-encoded array of
    /// single-property objects. No write is issued by any read or discovery
    /// method; callers must invoke this method (or one of its shortcuts).
    /// This low-level method sends the requested codes as given. Use
    /// [`Self::get_product_tsl`] and [`Self::set_tsl_property`] when you want
    /// the client to check that a property is marked writable by the product.
    pub async fn set_device_property(
        &self,
        device: &Device,
        properties: &HashMap<String, PropertyValue>,
    ) -> Result<CommandResult> {
        if device.product_key.is_empty() || device.device_key.is_empty() {
            return Err(PecronError::InvalidInput(
                "device product key and device key are required for a write".to_owned(),
            ));
        }
        if properties.is_empty() {
            return Err(PecronError::InvalidInput(
                "at least one property is required for a write".to_owned(),
            ));
        }
        let mut data_list = Vec::with_capacity(properties.len());
        let mut sorted_properties: Vec<_> = properties.iter().collect();
        sorted_properties.sort_by_key(|(code, _)| code.as_str());
        for (code, value) in sorted_properties {
            if code.is_empty() {
                return Err(PecronError::InvalidInput(
                    "property code must not be empty".to_owned(),
                ));
            }
            let mut property = Map::new();
            property.insert(code.clone(), property_value_json(value)?);
            data_list.push(Value::Object(property));
        }
        let request = json!({
            "data": serde_json::to_string(&data_list)?,
            "deviceList": [{
                "productKey": device.product_key,
                "deviceKey": device.device_key,
            }],
            "type": 2,
        });
        let response = self
            .api_request(Method::POST, "batchControlDevice", None, Some(&request))
            .await
            .map_err(command_error)?;
        Ok(CommandResult::from_api(
            &response,
            &device.product_key,
            &device.device_key,
        ))
    }

    /// Explicit AC output switch shortcut.
    pub async fn set_ac_output(&self, device: &Device, enabled: bool) -> Result<CommandResult> {
        self.set_single_property(device, "ac_switch_hm", PropertyValue::Bool(enabled))
            .await
    }

    /// Explicit DC output switch shortcut.
    pub async fn set_dc_output(&self, device: &Device, enabled: bool) -> Result<CommandResult> {
        self.set_single_property(device, "dc_switch_hm", PropertyValue::Bool(enabled))
            .await
    }

    /// Explicit AC charge-speed setting using the upstream default property code.
    pub async fn set_ac_charge_speed(
        &self,
        device: &Device,
        speed: PropertyValue,
    ) -> Result<CommandResult> {
        self.set_single_property(device, "ac_charging_power_ios", speed)
            .await
    }

    /// Write a property described by a product TSL record.
    ///
    /// Read-only TSL properties are rejected locally without issuing a request.
    pub async fn set_tsl_property(
        &self,
        device: &Device,
        property: &TslProperty,
        value: PropertyValue,
    ) -> Result<CommandResult> {
        if !property.writable {
            return Err(PecronError::InvalidInput(format!(
                "TSL property {} is read-only",
                property.code
            )));
        }
        self.set_single_property(device, &property.code, value)
            .await
    }

    async fn set_single_property(
        &self,
        device: &Device,
        code: &str,
        value: PropertyValue,
    ) -> Result<CommandResult> {
        self.set_device_property(device, &HashMap::from([(code.to_owned(), value)]))
            .await
    }

    pub(crate) async fn api_request(
        &self,
        method: Method,
        endpoint: &str,
        query: Option<&Map<String, Value>>,
        body: Option<&Value>,
    ) -> Result<Value> {
        let tokens: &CloudTokens =
            self.tokens
                .as_ref()
                .ok_or_else(|| PecronError::Authentication {
                    message: "log in before making a cloud request".to_owned(),
                    code: None,
                })?;
        let path = if endpoint.starts_with('/') {
            endpoint.to_owned()
        } else {
            format!("{API_PREFIX}{endpoint}")
        };
        let url = self
            .base_url
            .join(&path)
            .map_err(|error| PecronError::InvalidInput(error.to_string()))?;
        let mut request = self
            .http
            .request(method, url)
            .headers(self.request_headers(Some(tokens.access_token()))?);
        if let Some(query) = query {
            request = request.query(query);
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        let response = request.send().await?;
        if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok())
                .map(std::time::Duration::from_secs);
            return Err(PecronError::RateLimited {
                code: None,
                message: "Pecron cloud returned HTTP 429".into(),
                retry_after,
            });
        }
        let response = response.error_for_status()?;
        let envelope: Value = response.json().await?;
        let code = envelope
            .get("code")
            .and_then(Value::as_i64)
            .ok_or_else(|| {
                PecronError::InvalidResponse("API response is missing numeric code".into())
            })?;
        if code != 200 {
            if code == 4026 {
                return Err(PecronError::RateLimited {
                    code: Some(code),
                    message: "Pecron cloud quota is exhausted; wait before polling again".into(),
                    retry_after: None,
                });
            }
            let message = envelope
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("unknown cloud API error");
            let message = message.replace(tokens.access_token(), "[REDACTED]");
            return Err(PecronError::Api { code, message });
        }
        Ok(envelope.get("data").cloned().unwrap_or(Value::Null))
    }
}

fn retryable_cloud_read(error: &PecronError) -> bool {
    match error {
        PecronError::Http(error) => {
            error.is_timeout()
                || error.is_connect()
                || error
                    .status()
                    .is_some_and(|status| status.is_server_error())
        }
        PecronError::Api { code, .. } => (500..600).contains(code),
        _ => false,
    }
}

fn online_flag(value: &Value) -> Option<bool> {
    let status = ["online", "value", "onlineStatus"]
        .iter()
        .find_map(|key| value.get(*key))?;
    match status {
        Value::Bool(flag) => Some(*flag),
        Value::Number(number) => number.as_i64().map(|number| number == 1),
        Value::String(text)
            if text == "1"
                || text.eq_ignore_ascii_case("true")
                || text.eq_ignore_ascii_case("online") =>
        {
            Some(true)
        }
        Value::String(text)
            if text == "0"
                || text.eq_ignore_ascii_case("false")
                || text.eq_ignore_ascii_case("offline") =>
        {
            Some(false)
        }
        _ => None,
    }
}

fn property_value_json(value: &PropertyValue) -> Result<Value> {
    match value {
        PropertyValue::Bool(value) => Ok(json!(value)),
        PropertyValue::Integer(value) => Ok(json!(value)),
        PropertyValue::Float(value) => {
            let parsed: Value = serde_json::from_str(value).map_err(|_| {
                PecronError::InvalidInput(format!("invalid numeric property value: {value}"))
            })?;
            if parsed.is_number() {
                Ok(parsed)
            } else {
                Err(PecronError::InvalidInput(format!(
                    "property float must be numeric: {value}"
                )))
            }
        }
        PropertyValue::Text(value) => Ok(json!(value)),
    }
}

fn command_error(error: PecronError) -> PecronError {
    match error {
        PecronError::Api { code, message } => PecronError::Command {
            message,
            code: Some(code),
        },
        error => error,
    }
}

fn device_query(device: &Device) -> Map<String, Value> {
    Map::from_iter([
        ("pk".to_owned(), Value::String(device.product_key.clone())),
        ("dk".to_owned(), Value::String(device.device_key.clone())),
    ])
}

fn api_string(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::net::SocketAddr;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };
    use url::Url;

    use super::CloudClient;
    use crate::{
        CloudRetryPolicy, Device, PecronError, PropertyValue, Region, cloud::models::TslProperty,
    };

    async fn api_server(body: impl Into<String>) -> (SocketAddr, tokio::task::JoinHandle<Vec<u8>>) {
        let body = body.into();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut chunk = [0_u8; 2048];
            loop {
                let count = stream.read(&mut chunk).await.unwrap();
                if count == 0 {
                    break;
                }
                request.extend_from_slice(&chunk[..count]);
                if let Some(header_end) =
                    request.windows(4).position(|window| window == b"\r\n\r\n")
                {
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
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
            request
        });
        (address, task)
    }

    async fn api_server_sequence(
        responses: Vec<(u16, &'static str)>,
    ) -> (SocketAddr, tokio::task::JoinHandle<Vec<Vec<u8>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0_u8; 2048];
                loop {
                    let count = stream.read(&mut chunk).await.unwrap();
                    if count == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..count]);
                    if let Some(header_end) =
                        request.windows(4).position(|window| window == b"\r\n\r\n")
                    {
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
                }
                requests.push(request);
                let reason = if status == 404 { "Not Found" } else { "OK" };
                let response = format!(
                    "HTTP/1.1 {status} {reason}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            requests
        });
        (address, task)
    }

    async fn authenticated_client(
        body: impl Into<String>,
    ) -> (CloudClient, tokio::task::JoinHandle<Vec<u8>>) {
        let (address, server) = api_server(body).await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        (client, server)
    }

    #[tokio::test]
    async fn device_list_accepts_array_and_object_list_shapes_and_ignores_unknown_fields() {
        let (client, server) = authenticated_client(
            r#"{"code":200,"data":{"list":[{"deviceName":"E300LFP","productKey":"pk","deviceKey":"dk","onlineStatus":"1","protocol":"MQTT","signalStrength":"-63","unknownVendorField":true},{"productKey":null,"deviceKey":"malformed","onlineStatus":"offline"}]}}"#,
        )
        .await;
        let devices = client.get_devices().await.unwrap();
        assert_eq!(devices.len(), 2);
        assert_eq!(devices[0].device_name, "E300LFP");
        assert_eq!(devices[0].signal_strength, Some(-63));
        assert!(devices[0].online);
        assert_eq!(devices[1].device_name, "Unknown");
        assert!(!devices[1].online);
        let captured_request = server.await.unwrap();
        let request = String::from_utf8_lossy(&captured_request);
        let request = request.to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/userdevicelist"));
        assert!(request.contains("authorization: synthetic-access-token"));

        let (array_client, array_server) = authenticated_client(
            r#"{"code":200,"data":[{"deviceName":"E1500LFP","productKey":"pk","deviceKey":"dk","onlineStatus":0}]}"#,
        )
        .await;
        let array_devices = array_client.get_devices().await.unwrap();
        assert_eq!(array_devices.len(), 1);
        assert!(!array_devices[0].online);
        array_server.await.unwrap();
    }

    #[tokio::test]
    async fn business_attributes_update_firmware_and_keep_unknown_raw_properties() {
        let body = r#"{"code":200,"data":{"deviceData":{"version":"1.2.3","mcuVersion":42},"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88"},{"resourceCode":"unknown_from_future","resourceValce":"opaque"}]}}"#;
        let (client, server) = authenticated_client(body).await;
        let mut device: Device = serde_json::from_value(serde_json::json!({
            "productKey":"product-1","deviceKey":"device-1"
        }))
        .unwrap();
        let properties = client.get_device_properties(&mut device).await.unwrap();
        assert_eq!(device.firmware_version.as_deref(), Some("1.2.3"));
        assert_eq!(device.mcu_version.as_deref(), Some("42"));
        assert_eq!(properties.battery_percentage, Some(88));
        assert_eq!(
            properties.get_by_code("unknown_from_future"),
            Some(&serde_json::json!("opaque"))
        );
        let request = String::from_utf8_lossy(&server.await.unwrap()).to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/getdevicebusinessattributes?"));
        assert!(request.contains("pk=product-1"));
        assert!(request.contains("dk=device-1"));
    }

    #[tokio::test]
    async fn raw_business_attributes_preserve_the_complete_api_payload() {
        let (client, server) = authenticated_client(
            r#"{"code":200,"data":{"deviceData":{"version":"1.2.3"},"customizeTslInfo":[{"resourceCode":"future_field","resourceValce":"kept"}],"vendorExtension":{"mode":7}}}"#,
        )
        .await;
        let device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let raw = client
            .get_device_business_attributes_raw(&device)
            .await
            .unwrap();
        assert_eq!(raw["vendorExtension"]["mode"], 7);
        assert_eq!(raw["customizeTslInfo"][0]["resourceValce"], "kept");
        let request = String::from_utf8(server.await.unwrap())
            .unwrap()
            .to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/getdevicebusinessattributes?"));
        assert!(request.contains("pk=pk"));
        assert!(request.contains("dk=dk"));
    }

    #[tokio::test]
    async fn cloud_rest_properties_can_be_read_as_shared_telemetry() {
        let body = r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88"},{"resourceCode":"battery_temp","resourceValce":"22"},{"resourceCode":"future_control","resourceValce":{"mode":"new"}}]}}"#;
        let (client, server) = authenticated_client(body).await;
        let mut device: Device = serde_json::from_value(serde_json::json!({
            "productKey":"product-1","deviceKey":"device-1"
        }))
        .unwrap();
        let telemetry = client
            .get_device_telemetry_with_retry(&mut device, CloudRetryPolicy::default())
            .await
            .unwrap();
        assert_eq!(telemetry.battery_percentage, Some(88));
        assert_eq!(telemetry.temperature, Some(22.0));
        assert!(telemetry.has_telemetry_fields());
        assert_eq!(
            telemetry.raw["future_control"],
            serde_json::json!({"mode":"new"})
        );
        let request = String::from_utf8_lossy(&server.await.unwrap()).to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/getdevicebusinessattributes?"));
    }

    #[tokio::test]
    async fn business_attribute_error_maps_known_missing_device_codes() {
        let (client, server) =
            authenticated_client(r#"{"code":4004,"msg":"device binding does not exist"}"#).await;
        let mut device: Device = serde_json::from_value(serde_json::json!({
            "productKey":"product-1","deviceKey":"device-1"
        }))
        .unwrap();
        let error = client.get_device_properties(&mut device).await.unwrap_err();
        assert!(matches!(error, PecronError::DeviceNotFound(_)));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn product_tsl_parses_nested_flat_enum_and_numeric_specs() {
        let tsl = serde_json::json!({
            "properties": [
                {
                    "code": "battery_percentage",
                    "name": "Battery",
                    "dataType": "INT",
                    "subType": "R",
                    "specs": {"min": "0", "max": "100", "unit": "%"}
                },
                {
                    "code": "ac_charging_power_ios",
                    "dataType": "ENUM",
                    "subType": "RW",
                    "specs": [{"value": "1", "name": "25%"}]
                }
            ]
        })
        .to_string();
        let body = serde_json::json!({"code": 200, "data": {"tslJson": tsl}}).to_string();
        let (client, server) = authenticated_client(body).await;
        let device = Device {
            product_key: "p11u2Q".into(),
            ..Device::default()
        };
        let properties = client.get_product_tsl(&device).await.unwrap();
        assert_eq!(properties.len(), 2);
        assert_eq!(
            properties[0].int_spec.as_ref().unwrap().unit.as_deref(),
            Some("%")
        );
        assert_eq!(properties[1].enum_map().get("1"), Some(&"25%"));
        assert!(properties[1].writable);
        let request = String::from_utf8_lossy(&server.await.unwrap()).to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/producttsl?"));
        assert!(request.contains("pk=p11u2q"));
    }

    #[tokio::test]
    async fn product_tsl_accepts_flat_array_empty_and_malformed_nested_shapes() {
        let (flat_client, flat_server) = authenticated_client(
            r#"{"code":200,"data":{"properties":[{"code":"dc_switch_hm","name":"DC switch","dataType":"BOOL","subType":"RW"}]}}"#,
        )
        .await;
        let device = Device {
            product_key: "pk".into(),
            ..Device::default()
        };
        let flat = flat_client.get_product_tsl(&device).await.unwrap();
        assert_eq!(flat.len(), 1);
        assert_eq!(flat[0].code, "dc_switch_hm");
        flat_server.await.unwrap();

        let (array_client, array_server) = authenticated_client(
            r#"{"code":200,"data":[{"code":"battery_percentage","name":"Battery","dataType":"INT","subType":"R"}]}"#,
        )
        .await;
        assert_eq!(
            array_client.get_product_tsl(&device).await.unwrap().len(),
            1
        );
        array_server.await.unwrap();

        let (malformed_client, malformed_server) =
            authenticated_client(r#"{"code":200,"data":{"tslJson":"not-json"}}"#).await;
        assert!(
            malformed_client
                .get_product_tsl(&device)
                .await
                .unwrap()
                .is_empty()
        );
        malformed_server.await.unwrap();
    }

    #[tokio::test]
    async fn info_binding_and_online_status_calls_keep_the_upstream_routes() {
        let device = Device {
            product_key: "p key".into(),
            device_key: "d/key".into(),
            ..Device::default()
        };

        let (info_client, info_server) =
            authenticated_client(r#"{"code":200,"data":{"hardware":"synthetic"}}"#).await;
        assert_eq!(
            info_client.get_device_info(&device).await.unwrap()["hardware"],
            "synthetic"
        );
        let info_request =
            String::from_utf8_lossy(&info_server.await.unwrap()).to_ascii_lowercase();
        assert!(info_request.starts_with("get /v2/binding/enduserapi/deviceinfo?"));
        assert!(info_request.contains("pk=p+key"));
        assert!(info_request.contains("dk=d%2fkey"));

        let (binding_client, binding_server) =
            authenticated_client(r#"{"code":200,"data":{"bound":true}}"#).await;
        assert_eq!(
            binding_client
                .get_device_binding_info(&device)
                .await
                .unwrap()["bound"],
            true
        );
        assert!(
            String::from_utf8_lossy(&binding_server.await.unwrap())
                .to_ascii_lowercase()
                .starts_with("get /v2/binding/enduserapi/getdevicebindinginfo?")
        );

        let (online_client, online_server) =
            authenticated_client(r#"{"code":200,"data":{"online":false}}"#).await;
        assert_eq!(
            online_client
                .get_device_online_status(&device)
                .await
                .unwrap()["online"],
            false
        );
        assert!(
            String::from_utf8_lossy(&online_server.await.unwrap())
                .to_ascii_lowercase()
                .starts_with("get /v2/binding/enduserapi/getdeviceonlinestatus?")
        );
    }

    #[tokio::test]
    async fn catalog_uses_enduser_endpoint_and_empty_shapes_are_safe() {
        let (client, server) = authenticated_client(
            r#"{"code":200,"data":{"list":[{"productKey":"pk","name":"E1500LFP"}]}}"#,
        )
        .await;
        let catalog = client.get_product_catalog().await.unwrap();
        assert_eq!(catalog["pk"], "E1500LFP");
        let request = String::from_utf8_lossy(&server.await.unwrap()).to_ascii_lowercase();
        assert!(request.starts_with("get /v2/enduser/enduserapi/getproductlist?"));
        assert!(request.contains("pagenum=1"));
        assert!(request.contains("pagesize=100"));

        let (empty_client, empty_server) = authenticated_client(r#"{"code":200,"data":{}}"#).await;
        let device = Device::default();
        assert!(
            empty_client
                .get_product_tsl(&device)
                .await
                .unwrap()
                .is_empty()
        );
        empty_server.await.unwrap();
    }

    #[tokio::test]
    async fn property_write_matches_batch_payload_and_parses_ticket() {
        let (client, server) = authenticated_client(
            r#"{"code":200,"data":{"successList":[{"data":{"productKey":"pk","deviceKey":"dk"},"ticket":"ticket-1"}],"failureList":[]}}"#,
        )
        .await;
        let device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let properties = HashMap::from([
            ("ac_switch_hm".to_owned(), PropertyValue::Bool(true)),
            ("dc_switch_hm".to_owned(), PropertyValue::Bool(false)),
        ]);
        let result = client
            .set_device_property(&device, &properties)
            .await
            .unwrap();
        assert!(result.success);
        assert_eq!(result.ticket.as_deref(), Some("ticket-1"));
        let request = server.await.unwrap();
        let request_text = String::from_utf8_lossy(&request);
        assert!(
            request_text.starts_with("POST /v2/binding/enduserapi/batchControlDevice HTTP/1.1")
        );
        let body: serde_json::Value = serde_json::from_slice(
            &request[request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .unwrap()
                + 4..],
        )
        .unwrap();
        assert_eq!(body["type"], 2);
        assert_eq!(body["deviceList"][0]["productKey"], "pk");
        assert_eq!(body["deviceList"][0]["deviceKey"], "dk");
        let data: Vec<serde_json::Value> =
            serde_json::from_str(body["data"].as_str().unwrap()).unwrap();
        assert_eq!(data.len(), 2);
        assert!(data.contains(&serde_json::json!({"ac_switch_hm": true})));
        assert!(data.contains(&serde_json::json!({"dc_switch_hm": false})));
    }

    #[tokio::test]
    async fn convenience_controls_emit_upstream_property_codes_and_values() {
        let (ac_client, ac_server) = authenticated_client(
            r#"{"code":200,"data":{"successList":[{"data":{"productKey":"pk","deviceKey":"dk"},"ticket":"a"}]}}"#,
        )
        .await;
        let device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        assert!(
            ac_client
                .set_ac_output(&device, true)
                .await
                .unwrap()
                .success
        );
        let ac_request = ac_server.await.unwrap();
        let ac_body: serde_json::Value = serde_json::from_slice(
            &ac_request[ac_request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .unwrap()
                + 4..],
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(ac_body["data"].as_str().unwrap()).unwrap(),
            serde_json::json!([{"ac_switch_hm":true}])
        );

        let (dc_client, dc_server) = authenticated_client(
            r#"{"code":200,"data":{"successList":[{"data":{"productKey":"pk","deviceKey":"dk"}}]}}"#,
        ).await;
        assert!(
            dc_client
                .set_dc_output(&device, false)
                .await
                .unwrap()
                .success
        );
        let dc_request = dc_server.await.unwrap();
        let dc_body: serde_json::Value = serde_json::from_slice(
            &dc_request[dc_request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .unwrap()
                + 4..],
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(dc_body["data"].as_str().unwrap()).unwrap(),
            serde_json::json!([{"dc_switch_hm":false}])
        );

        let (speed_client, speed_server) = authenticated_client(
            r#"{"code":200,"data":{"successList":[{"data":{"productKey":"pk","deviceKey":"dk"}}]}}"#,
        ).await;
        assert!(
            speed_client
                .set_ac_charge_speed(&device, PropertyValue::Integer(2))
                .await
                .unwrap()
                .success
        );
        let speed_request = speed_server.await.unwrap();
        let speed_body: serde_json::Value = serde_json::from_slice(
            &speed_request[speed_request
                .windows(4)
                .position(|window| window == b"\r\n\r\n")
                .unwrap()
                + 4..],
        )
        .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(speed_body["data"].as_str().unwrap())
                .unwrap(),
            serde_json::json!([{"ac_charging_power_ios":2}])
        );
    }

    #[tokio::test]
    async fn command_failures_are_typed_and_nonwritable_tsl_is_rejected_locally() {
        let (client, server) =
            authenticated_client(r#"{"code":500,"msg":"command rejected synthetic-access-token"}"#)
                .await;
        let device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let error = client.set_ac_output(&device, true).await.unwrap_err();
        assert!(matches!(
            error,
            PecronError::Command {
                code: Some(500),
                ..
            }
        ));
        assert!(!error.to_string().contains("synthetic-access-token"));
        server.await.unwrap();

        let endpoint = Url::parse("http://127.0.0.1:1").unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let read_only = TslProperty::from_api(&serde_json::json!({
            "code":"battery_percentage","dataType":"INT","subType":"R"
        }))
        .unwrap();
        let error = client
            .set_tsl_property(&device, &read_only, PropertyValue::Integer(90))
            .await
            .unwrap_err();
        assert!(matches!(error, PecronError::InvalidInput(_)));
    }

    #[test]
    fn invalid_numeric_property_values_are_rejected_before_network_io() {
        assert!(matches!(
            super::property_value_json(&PropertyValue::Float("not-a-number".into())),
            Err(PecronError::InvalidInput(_))
        ));
        assert!(matches!(
            super::property_value_json(&PropertyValue::Float("true".into())),
            Err(PecronError::InvalidInput(_))
        ));
    }

    #[tokio::test]
    async fn empty_property_writes_and_missing_device_keys_are_rejected_locally() {
        let endpoint = Url::parse("http://127.0.0.1:1").unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-token");
        let empty = HashMap::new();
        assert!(matches!(
            client.set_device_property(&Device::default(), &empty).await,
            Err(PecronError::InvalidInput(_))
        ));
        let nonempty = HashMap::from([("ac_switch_hm".to_owned(), PropertyValue::Bool(true))]);
        assert!(matches!(
            client
                .set_device_property(&Device::default(), &nonempty)
                .await,
            Err(PecronError::InvalidInput(_))
        ));
    }

    #[tokio::test]
    async fn auth_key_read_uses_form_post_and_returns_redacted_secret() {
        let (address, server) =
            api_server(r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#).await;
        let endpoint = Url::parse(&format!("http://{address}/")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let device = Device {
            product_key: "product-1".into(),
            device_key: "device-2".into(),
            ..Device::default()
        };
        let secret = client.get_device_auth_key(&device).await.unwrap();
        assert_eq!(secret.expose_secret(), "MDEyMzQ1Njc4OWFiY2RlZg==");
        assert!(!format!("{secret:?}").contains("MDEyMzQ1Njc4OWFiY2RlZg=="));
        let request = String::from_utf8(server.await.unwrap()).unwrap();
        assert!(request.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(request.contains("content-type: application/x-www-form-urlencoded"));
        assert!(request.ends_with("pk=product-1&dk=device-2"));
    }

    #[tokio::test]
    async fn auth_key_failure_does_not_rotate_without_explicit_opt_in() {
        let (address, server) = api_server(r#"{"code":4001,"msg":"synthetic failure"}"#).await;
        let endpoint = Url::parse(&format!("http://{address}/")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let device = Device {
            product_key: "product-1".into(),
            device_key: "device-2".into(),
            ..Device::default()
        };
        assert!(matches!(
            client
                .get_device_auth_key_with_optional_regeneration(&device, false)
                .await,
            Err(PecronError::Api { code: 4001, .. })
        ));
        let request = String::from_utf8(server.await.unwrap()).unwrap();
        assert!(request.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(!request.contains("regenerateAuthKey"));
    }

    #[tokio::test]
    async fn auth_key_regeneration_fallback_handles_http_404_when_explicitly_allowed() {
        let (address, server) = api_server_sequence(vec![
            (404, r#"{"message":"route not found"}"#),
            (
                200,
                r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#,
            ),
        ])
        .await;
        let endpoint = Url::parse(&format!("http://{address}/")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let device = Device {
            product_key: "product-1".into(),
            device_key: "device-2".into(),
            ..Device::default()
        };

        let secret = client
            .get_device_auth_key_with_optional_regeneration(&device, true)
            .await
            .unwrap();
        assert_eq!(secret.expose_secret(), "MDEyMzQ1Njc4OWFiY2RlZg==");
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        let requests = requests
            .iter()
            .map(|request| String::from_utf8_lossy(request).into_owned())
            .collect::<Vec<_>>();
        assert!(requests[0].starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(requests[1].starts_with("POST /v2/binding/enduserapi/regenerateAuthKey "));
        assert!(requests[1].ends_with("pk=product-1&dk=device-2"));
    }

    #[tokio::test]
    async fn auth_key_http_404_does_not_rotate_without_explicit_opt_in() {
        let (address, server) =
            api_server_sequence(vec![(404, r#"{"message":"route not found"}"#)]).await;
        let endpoint = Url::parse(&format!("http://{address}/")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let device = Device {
            product_key: "product-1".into(),
            device_key: "device-2".into(),
            ..Device::default()
        };

        assert!(matches!(
            client
                .get_device_auth_key_with_optional_regeneration(&device, false)
                .await,
            Err(PecronError::Http(_))
        ));
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(
            String::from_utf8_lossy(&requests[0])
                .starts_with("POST /v2/binding/enduserapi/getAuthKey ")
        );
    }
}
