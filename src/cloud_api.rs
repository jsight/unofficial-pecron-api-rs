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
const MAX_ACCOUNT_DEVICE_PAGES: u8 = 20;

/// Resolve configured identity against the authenticated account list.
///
/// Prefer the exact product/device pair. When a saved product key is stale,
/// recover by a case-insensitive device-key match only if that key names one
/// unique device in the account. Ambiguous or unbound identities fail closed.
pub fn match_account_device<'a>(
    product_key: &str,
    device_key: &str,
    account_devices: &'a [Device],
) -> Option<&'a Device> {
    let mut exact = account_devices.iter().filter(|device| {
        device.product_key == product_key && device.device_key.eq_ignore_ascii_case(device_key)
    });
    if let Some(device) = exact.next() {
        return exact.next().is_none().then_some(device);
    }

    let mut by_device_key = account_devices
        .iter()
        .filter(|device| device.device_key.eq_ignore_ascii_case(device_key));
    let device = by_device_key.next()?;
    by_device_key.next().is_none().then_some(device)
}

/// Product control metadata plus whether every row and container decoded.
/// An empty but structurally valid catalog is complete; malformed or
/// discarded rows make it incomplete so managed callers cannot confuse it
/// with an unavailable response and silently restore default write IDs. A
/// complete empty catalog follows the upstream cache/default fallback policy.
#[derive(Debug, Clone)]
pub struct ProductTslCatalog {
    properties: Vec<TslProperty>,
    complete: bool,
}

impl ProductTslCatalog {
    pub fn properties(&self) -> &[TslProperty] {
        &self.properties
    }

    pub fn into_properties(self) -> Vec<TslProperty> {
        self.properties
    }

    pub fn is_complete(&self) -> bool {
        self.complete
    }
}

/// One complete paginated account listing. Availability stays separate from
/// the legacy boolean on `Device` so an absent flag cannot imply offline.
#[derive(Default)]
pub struct AccountDeviceSnapshot {
    rows: Vec<Value>,
}

impl AccountDeviceSnapshot {
    /// Availability for a unique, exact bound product/device pair.
    pub fn online(&self, device: &Device) -> Option<bool> {
        online_flag(self.exact_row(device)?)
    }

    fn exact_row(&self, device: &Device) -> Option<&Value> {
        let mut matches = self.rows.iter().filter(|row| {
            row["productKey"].as_str() == Some(device.product_key.as_str())
                && row["deviceKey"]
                    .as_str()
                    .is_some_and(|key| key.eq_ignore_ascii_case(&device.device_key))
        });
        let row = matches.next()?;
        matches.next().is_none().then_some(row)
    }

    fn devices(&self, preserve_missing_label: bool) -> Vec<Device> {
        self.rows
            .iter()
            .filter_map(|item| {
                let mut device: Device = serde_json::from_value(item.clone()).ok()?;
                device.online = online_flag(item).unwrap_or_default();
                // Keep absence distinct from the public deserializer's
                // literal "Unknown" label for managed callers.
                if preserve_missing_label
                    && !matches!(
                        item.get("deviceName"),
                        Some(Value::String(_) | Value::Number(_) | Value::Bool(_))
                    )
                {
                    device.device_name.clear();
                }
                Some(device)
            })
            .collect()
    }
}

impl CloudClient {
    /// List devices bound to the logged-in account.
    pub async fn get_devices(&self) -> Result<Vec<Device>> {
        Ok(self.get_account_device_snapshot().await?.devices(false))
    }

    /// List bound devices with the snapshot that supplied their availability.
    pub async fn get_devices_with_status(&self) -> Result<(Vec<Device>, AccountDeviceSnapshot)> {
        let snapshot = self.get_account_device_snapshot().await?;
        Ok((snapshot.devices(false), snapshot))
    }

    pub(crate) async fn get_managed_account_devices(
        &self,
    ) -> Result<(Vec<Device>, AccountDeviceSnapshot)> {
        let snapshot = self.get_account_device_snapshot().await?;
        Ok((snapshot.devices(true), snapshot))
    }

    /// Fetch one account listing for use across multiple device lookups.
    /// Reject incomplete pagination so a partial list cannot prove uniqueness.
    pub async fn get_account_device_snapshot(&self) -> Result<AccountDeviceSnapshot> {
        let mut rows = Vec::new();
        for page in 1..=MAX_ACCOUNT_DEVICE_PAGES {
            let query = Map::from_iter([
                ("pageNum".into(), Value::String(page.to_string())),
                ("pageSize".into(), Value::String("100".into())),
            ]);
            let result = self
                .api_request(Method::GET, "userDeviceList", Some(&query), None)
                .await?;
            let has_next = match result.get("hasNextPage") {
                None => false,
                Some(Value::Bool(value)) => *value,
                Some(value) if value.as_i64() == Some(1) || value.as_str() == Some("1") => true,
                Some(value) if value.as_i64() == Some(0) || value.as_str() == Some("0") => false,
                Some(Value::String(value)) if value.eq_ignore_ascii_case("true") => true,
                Some(Value::String(value)) if value.eq_ignore_ascii_case("false") => false,
                Some(_) => {
                    return Err(PecronError::InvalidResponse(
                        "Pecron account listing has an invalid continuation flag".into(),
                    ));
                }
            };
            let items = result
                .as_array()
                .or_else(|| result.get("list").and_then(Value::as_array));
            if (has_next || page > 1) && items.is_none_or(Vec::is_empty) {
                return Err(PecronError::InvalidResponse(
                    "Pecron account listing returned an incomplete page".into(),
                ));
            }
            rows.extend(
                items
                    .into_iter()
                    .flatten()
                    .filter(|row| {
                        ["productKey", "deviceKey"].iter().all(|key| {
                            row.get(*key)
                                .and_then(Value::as_str)
                                .is_some_and(|value| !value.trim().is_empty())
                        })
                    })
                    .cloned(),
            );
            if !has_next {
                return Ok(AccountDeviceSnapshot { rows });
            }
        }
        Err(PecronError::InvalidResponse(
            "Pecron account listing exceeded the pagination limit".into(),
        ))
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
        self.check_renewed_device_scope(device)?;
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
        self.check_renewed_device_scope(device)?;
        self.api_request(Method::GET, "deviceInfo", Some(&device_query(device)), None)
            .await
    }

    /// Fetch product TSL definitions, including writable properties and specs.
    pub async fn get_product_tsl(&self, device: &Device) -> Result<Vec<TslProperty>> {
        Ok(self
            .get_product_tsl_catalog(device)
            .await?
            .into_properties())
    }

    /// Fetch TSL metadata with provenance so managed control selection can
    /// distinguish a valid empty response from malformed metadata. A valid
    /// empty response retains the upstream cache/default fallback behavior.
    pub async fn get_product_tsl_catalog(&self, device: &Device) -> Result<ProductTslCatalog> {
        let query = Map::from_iter([("pk".to_owned(), Value::String(device.product_key.clone()))]);
        let result = match self
            .api_request(Method::GET, "productTSL", Some(&query), None)
            .await
        {
            Ok(result) => result,
            // A successfully received but undecodable HTTP 200 body or
            // malformed API envelope is bad catalog data, not an unavailable
            // transport. Keep this distinct so managed controls fail closed.
            Err(PecronError::Http(error)) if error.is_decode() => {
                return Ok(ProductTslCatalog {
                    properties: Vec::new(),
                    complete: false,
                });
            }
            Err(PecronError::InvalidResponse(message))
                if message == "API response is missing numeric code" =>
            {
                return Ok(ProductTslCatalog {
                    properties: Vec::new(),
                    complete: false,
                });
            }
            Err(error) => return Err(error),
        };
        let mut complete = true;
        let parsed_tsl_json = match result.get("tslJson") {
            Some(Value::String(text)) => match serde_json::from_str::<Value>(text) {
                Ok(value) => Some(value),
                Err(_) => {
                    complete = false;
                    None
                }
            },
            Some(value @ Value::Object(_)) => Some(value.clone()),
            Some(Value::Null) | None => None,
            Some(_) => {
                complete = false;
                None
            }
        };
        if result.get("tslJson").is_some()
            && !parsed_tsl_json
                .as_ref()
                .and_then(|value| value.get("properties"))
                .is_some_and(Value::is_array)
        {
            // A malformed/unsupported nested catalog cannot be made complete
            // by falling back to an unrelated flat field in the same reply.
            complete = false;
        }
        if let (Some(nested), Some(flat)) = (
            parsed_tsl_json
                .as_ref()
                .and_then(|value| value.get("properties"))
                .and_then(Value::as_array),
            result.get("properties").and_then(Value::as_array),
        ) {
            if nested != flat {
                // Both supported representations may appear in one response. A
                // disagreement is ambiguous; do not let an empty nested array
                // hide writable/read-only rows in the flat array and re-enable
                // defaults.
                complete = false;
            }
        }
        if result.get("properties").is_some()
            && !result.get("properties").is_some_and(Value::is_array)
            && parsed_tsl_json
                .as_ref()
                .and_then(|value| value.get("properties"))
                .is_some_and(Value::is_array)
        {
            // An explicitly malformed flat representation is still a
            // contradictory/malformed container even when the nested
            // representation happens to be parseable.
            complete = false;
        }
        let properties = parsed_tsl_json
            .as_ref()
            .and_then(|value| value.get("properties"))
            .or_else(|| result.get("properties"))
            .and_then(Value::as_array)
            .or_else(|| result.as_array());
        let Some(properties) = properties else {
            return Ok(ProductTslCatalog {
                properties: Vec::new(),
                complete: false,
            });
        };
        let mut parsed = Vec::with_capacity(properties.len());
        for property in properties {
            // Upstream's product-TSL normalization writes an explicit empty
            // `type` when the API omits `dataType`; direct control records
            // elsewhere default an absent type to BOOL. Preserve that
            // distinction at this boundary.
            let parsed_property = match property.as_object() {
                Some(object) if !object.contains_key("dataType") => {
                    let mut normalized = property.clone();
                    normalized
                        .as_object_mut()
                        .expect("cloned JSON object")
                        .insert("dataType".into(), Value::String(String::new()));
                    TslProperty::from_api(&normalized)
                }
                _ => TslProperty::from_api(property),
            };
            match parsed_property {
                Some(property) => parsed.push(property),
                None => complete = false,
            }
        }
        Ok(ProductTslCatalog {
            properties: parsed,
            complete,
        })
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

    #[cfg(feature = "cli")]
    pub(crate) async fn verify_manual_device(&self, candidate: &Device) -> Result<Option<Device>> {
        match self.get_device_binding_info(candidate).await {
            Ok(info) => Ok(verified_binding_device(candidate, &info).map(|binding| binding.device)),
            Err(
                PecronError::Api {
                    code: 4004 | 4007, ..
                }
                | PecronError::DeviceNotFound(_),
            ) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Resolve configured cloud devices in input order. A confirmed binding
    /// uses the configured pair even when the account list omits it. The
    /// account list is a fallback for unique stale-product corrections.
    ///
    /// An exact authenticated account listing can stand in for an unavailable
    /// binding endpoint. Empty, malformed or explicitly unbound binding
    /// responses cannot validate that same pair. A partial resolution retains
    /// previously verified pairs when the optional account lookup fails.
    pub async fn resolve_configured_device_bindings(
        &self,
        configured: &[Device],
    ) -> Result<Vec<Option<Device>>> {
        self.resolve_configured_bindings(configured, false)
            .await
            .map(|(bindings, _)| bindings)
    }

    /// Resolve devices and retrieve availability using the same account
    /// listing used for binding fallback. Already-verified bindings can
    /// still be used when the optional availability lookup fails.
    pub async fn resolve_configured_device_bindings_with_status(
        &self,
        configured: &[Device],
    ) -> Result<(Vec<Option<Device>>, AccountDeviceSnapshot)> {
        self.resolve_configured_bindings(configured, true).await
    }

    pub(crate) async fn resolve_configured_bindings(
        &self,
        configured: &[Device],
        fetch_availability: bool,
    ) -> Result<(Vec<Option<Device>>, AccountDeviceSnapshot)> {
        let mut resolutions = Vec::with_capacity(configured.len());
        let mut needs_account_list = false;
        for candidate in configured {
            if candidate.product_key.trim().is_empty() || candidate.device_key.trim().is_empty() {
                resolutions.push(None);
                continue;
            }
            let (verified, accept_exact_account_pair) = match self
                .get_device_binding_info(candidate)
                .await
            {
                Ok(info) => (verified_binding_device(candidate, &info), false),
                Err(PecronError::Api {
                    code: 4004 | 4007, ..
                }) => (None, false),
                Err(error) if binding_lookup_auth_or_quota_error(&error) => return Err(error),
                Err(PecronError::InvalidResponse(_) | PecronError::Json(_)) => (None, false),
                Err(PecronError::Http(error)) => {
                    let unavailable = error.is_connect()
                        || error.is_timeout()
                        || error.status().is_some_and(|status| {
                            status.is_server_error()
                                || matches!(
                                    status,
                                    reqwest::StatusCode::NOT_FOUND
                                        | reqwest::StatusCode::METHOD_NOT_ALLOWED
                                )
                        });
                    (None, unavailable)
                }
                Err(PecronError::Api { code, .. }) => (None, matches!(code, 404 | 405 | 500..=599)),
                Err(PecronError::Transport(_)) => (None, true),
                Err(_) => (None, false),
            };
            needs_account_list |= verified.is_none();
            resolutions.push(Some((verified, accept_exact_account_pair)));
        }

        let account_snapshot = if needs_account_list
            || (fetch_availability && !configured.is_empty())
        {
            match self.get_account_device_snapshot().await {
                Ok(snapshot) => snapshot,
                Err(_) if !needs_account_list => AccountDeviceSnapshot::default(),
                Err(error) if binding_lookup_auth_or_quota_error(&error) => return Err(error),
                Err(error)
                    if resolutions
                        .iter()
                        .flatten()
                        .any(|(verified, _)| verified.is_some()) =>
                {
                    log::debug!(
                        "Pecron account device lookup failed after verifying configured bindings: {error}"
                    );
                    AccountDeviceSnapshot::default()
                }
                Err(error) => return Err(error),
            }
        } else {
            AccountDeviceSnapshot::default()
        };
        let account_list = account_snapshot.devices(true);
        let needs_catalog = resolutions.iter().flatten().any(|(verified, _)| {
            verified
                .as_ref()
                .is_some_and(|binding| !binding.has_product_name)
        });
        let catalog = if needs_catalog {
            match self.get_product_catalog().await {
                Ok(catalog) => catalog,
                Err(error) if binding_lookup_auth_or_quota_error(&error) => return Err(error),
                Err(_) => Map::new(),
            }
        } else {
            Map::new()
        };

        let bindings = configured
            .iter()
            .zip(resolutions)
            .map(|(candidate, resolution)| {
                let (verified, accept_exact_account_pair) = resolution?;
                if let Some(mut binding) = verified {
                    if !binding.has_product_name {
                        if let Some(name) =
                            catalog.get(&candidate.product_key).and_then(Value::as_str)
                        {
                            let name = name.trim();
                            if !name.is_empty() {
                                binding.device.device_name = name.to_owned();
                                binding.device.product_name = name.to_owned();
                            }
                        }
                    }
                    binding
                        .device
                        .fill_missing_account_label(&candidate.device_name);
                    return Some(binding.device);
                }
                let matched = match_account_device(
                    &candidate.product_key,
                    &candidate.device_key,
                    &account_list,
                )?;
                if !accept_exact_account_pair && matched.product_key == candidate.product_key {
                    return None;
                }
                let mut matched = matched.clone();
                matched.fill_missing_account_label(&candidate.device_name);
                Some(matched)
            })
            .collect();
        Ok((bindings, account_snapshot))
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
    /// caller explicitly opts in and the read endpoint returns an API, HTTP,
    /// or malformed-response error. Upstream Pecron setup falls back to
    /// `regenerateAuthKey` when `getAuthKey` is unavailable, including
    /// successful HTTP responses without usable auth-key data.
    pub async fn get_device_auth_key_with_optional_regeneration(
        &self,
        device: &Device,
        allow_regeneration: bool,
    ) -> Result<SecretString> {
        match self.get_device_auth_key(device).await {
            Err(
                PecronError::Api { .. } | PecronError::Http(_) | PecronError::InvalidResponse(_),
            ) if allow_regeneration => self.regenerate_device_auth_key(device).await,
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
        crate::transport::tcp::AuthKey::from_base64(key).map_err(|_| {
            PecronError::InvalidResponse("auth-key response contains invalid key material".into())
        })?;
        Ok(SecretString::new(key))
    }

    /// Fetch the current cloud online-state record from the account listing.
    /// Returns an empty object when the unique bound pair has no known status.
    pub async fn get_device_online_status(&self, device: &Device) -> Result<Value> {
        self.check_renewed_device_scope(device)?;
        let snapshot = self.get_account_device_snapshot().await?;
        let mut result = Map::new();
        if let Some((row, online)) = snapshot
            .exact_row(device)
            .and_then(|row| online_flag(row).map(|online| (row, online)))
        {
            result.insert("online".into(), Value::Bool(online));
            for name in ["onlineStatus", "deviceStatus"] {
                if let Some(value) = row.get(name) {
                    result.insert(name.into(), value.clone());
                }
            }
        }
        Ok(Value::Object(result))
    }

    /// Fetch a typed online flag from the cloud status endpoint.
    ///
    /// Returns `None` if the service omits or sends an unrecognized status
    /// value. Accepted upstream shapes include `online`, `value`, and
    /// `onlineStatus` with bool, integer, or common string values.
    pub async fn is_device_online(&self, device: &Device) -> Result<Option<bool>> {
        self.check_renewed_device_scope(device)?;
        Ok(self.get_account_device_snapshot().await?.online(device))
    }

    /// Fetch a product catalog mapping of product key to display name.
    pub async fn get_product_catalog(&self) -> Result<Map<String, Value>> {
        let query = Map::from_iter([
            // reqwest's form serializer does not support serde_json::Value's
            // numeric serializer. The upstream URL emits these as decimal
            // query strings (`pageNum=1&pageSize=100`).
            ("pageNum".to_owned(), Value::String("1".to_owned())),
            ("pageSize".to_owned(), Value::String("100".to_owned())),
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
        self.check_renewed_device_scope(device)?;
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
        let (code, response) = self
            .api_request_command("batchControlDevice", Some(&request))
            .await
            .map_err(command_error)?;
        let mut result =
            CommandResult::from_api(&response, &device.product_key, &device.device_key);
        // The upstream control path treats a decoded envelope with code 200
        // as accepted even when its nested success/failure list is absent or
        // does not contain this device. Quota failures have already been
        // returned as errors. Other decoded non-200 codes are declines.
        result.success = code == 200;
        Ok(result)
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
    /// Reject incompatible access, types, or value constraints before issuing a request.
    pub async fn set_tsl_property(
        &self,
        device: &Device,
        property: &TslProperty,
        value: PropertyValue,
    ) -> Result<CommandResult> {
        crate::controls::validate_control_value(property, &value)?;
        self.set_single_property(device, &property.code, value)
            .await
    }

    pub(crate) async fn set_single_property(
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
        let envelope: Value = self
            .api_response(method, endpoint, query, body)
            .await?
            .json()
            .await?;
        let tokens: &CloudTokens =
            self.tokens
                .as_ref()
                .ok_or_else(|| PecronError::Authentication {
                    message: "log in before making a cloud request".to_owned(),
                    code: None,
                })?;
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
                    message: "Pecron cloud quota is exhausted; wait before making another request"
                        .into(),
                    retry_after: None,
                });
            }
            let message = envelope
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("unknown cloud API error")
                .replace(tokens.access_token(), "[REDACTED]");
            return Err(PecronError::Api { code, message });
        }
        Ok(envelope.get("data").cloned().unwrap_or(Value::Null))
    }

    /// Execute a command request while preserving the decoded Pecron envelope
    /// code. HTTP, transport, JSON, and missing-code failures remain errors;
    /// quota failures remain terminal. Other decoded non-200 envelope codes
    /// indicate command rejection.
    async fn api_request_command(
        &self,
        endpoint: &str,
        body: Option<&Value>,
    ) -> Result<(i64, Value)> {
        let response = self
            .api_response(Method::POST, endpoint, None, body)
            .await?;
        if !response.status().is_success() {
            return Err(PecronError::InvalidResponse(format!(
                "unexpected HTTP status {} for a cloud command",
                response.status()
            )));
        }
        let envelope: Value = response.json().await?;
        let code = envelope
            .get("code")
            .and_then(numeric_api_code)
            .ok_or_else(|| {
                PecronError::InvalidResponse("API response is missing numeric code".into())
            })?;
        if matches!(code, 4026 | 429) {
            return Err(PecronError::RateLimited {
                code: Some(code),
                message: "Pecron cloud quota is exhausted; wait before making another request"
                    .into(),
                retry_after: None,
            });
        }
        Ok((code, envelope.get("data").cloned().unwrap_or(Value::Null)))
    }

    async fn api_response(
        &self,
        method: Method,
        endpoint: &str,
        query: Option<&Map<String, Value>>,
        body: Option<&Value>,
    ) -> Result<reqwest::Response> {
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
        Ok(response.error_for_status()?)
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
    ["onlineStatus", "online", "value"]
        .into_iter()
        .find_map(|key| value.get(key).and_then(parse_online_flag))
        .or_else(|| {
            match value
                .get("deviceStatus")?
                .as_str()?
                .trim()
                .to_ascii_lowercase()
                .as_str()
            {
                "online" | "在线" => Some(true),
                "offline" | "离线" => Some(false),
                _ => None,
            }
        })
}

fn parse_online_flag(status: &Value) -> Option<bool> {
    match status {
        Value::Bool(flag) => Some(*flag),
        Value::Number(number) => number.as_f64().map(|number| number != 0.0),
        Value::String(text) => match text.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "online" | "在线" => Some(true),
            "0" | "false" | "offline" | "离线" => Some(false),
            _ => None,
        },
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

fn numeric_api_code(value: &Value) -> Option<i64> {
    if let Some(code) = value.as_i64() {
        return Some(code);
    }
    let code = value.as_f64()?;
    // Python's decoded JSON numbers compare `200.0 == 200`, so accept integral
    // float/exponent spellings of the Pecron envelope code as the same code.
    // Reject non-finite, fractional, and out-of-range values.
    (code.is_finite()
        && code.fract() == 0.0
        && code >= i64::MIN as f64
        && code < 9_223_372_036_854_775_808.0)
        .then_some(code as i64)
}

fn device_query(device: &Device) -> Map<String, Value> {
    Map::from_iter([
        ("pk".to_owned(), Value::String(device.product_key.clone())),
        ("dk".to_owned(), Value::String(device.device_key.clone())),
    ])
}

struct VerifiedBinding {
    device: Device,
    has_product_name: bool,
}

pub(crate) fn binding_lookup_auth_or_quota_error(error: &PecronError) -> bool {
    match error {
        PecronError::Authentication { .. }
        | PecronError::RateLimited { .. }
        | PecronError::Api {
            code: 401 | 403 | 429 | 4026,
            ..
        } => true,
        PecronError::Http(error) => matches!(
            error.status(),
            Some(reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN)
        ),
        _ => false,
    }
}

fn verified_binding_device(candidate: &Device, info: &Value) -> Option<VerifiedBinding> {
    let online = online_flag(info);
    let info = info.as_object().filter(|info| !info.is_empty())?;
    for (field, key, is_product_key) in [
        ("productKey", candidate.product_key.as_str(), true),
        ("deviceKey", candidate.device_key.as_str(), false),
        ("pk", candidate.product_key.as_str(), true),
        ("dk", candidate.device_key.as_str(), false),
    ] {
        if info.get(field).is_some_and(|reported| {
            !reported.as_str().is_some_and(|value| {
                if is_product_key {
                    value == key
                } else {
                    value.eq_ignore_ascii_case(key)
                }
            })
        }) {
            return None;
        }
    }
    let mut confirmed_bound = false;
    for key in ["bound", "isBound"] {
        if info.get(key).is_some_and(|value| {
            value.as_bool() != Some(true)
                && value.as_i64() != Some(1)
                && !value
                    .as_str()
                    .is_some_and(|text| text == "1" || text.eq_ignore_ascii_case("true"))
        }) {
            return None;
        }
        confirmed_bound |= info.contains_key(key);
    }
    let mut device = candidate.clone();
    if let Some(online) = online {
        device.online = online;
    }
    let name = match info.get("productName") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_str()?.trim()).filter(|name| !name.is_empty()),
    };
    let confirmed_keys = (info.contains_key("productKey") || info.contains_key("pk"))
        && (info.contains_key("deviceKey") || info.contains_key("dk"));
    if name.is_none() && !confirmed_bound && !confirmed_keys {
        return None;
    }
    if !confirmed_bound
        && !confirmed_keys
        && online.is_none()
        && ["online", "onlineStatus"]
            .iter()
            .any(|key| info.get(*key).is_some_and(|value| !value.is_null()))
    {
        // A name alone in a malformed record cannot verify a binding.
        return None;
    }
    if let Some(name) = name {
        device.device_name = name.to_owned();
        device.product_name = name.to_owned();
    }
    Some(VerifiedBinding {
        device,
        has_product_name: name.is_some(),
    })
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

    use super::{CloudClient, match_account_device};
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
    async fn managed_alert_uses_configured_fallback_name() {
        use std::{
            sync::{Arc, Mutex},
            time::Duration,
        };

        use crate::{
            AlertChannel, AlertConfig, AlertDeliveryError, AlertEndpointConfig, AlertManager,
            AlertNotification, AlertSender, Monitor, MonitorDevice, MonitorPolicy, SecretString,
            SourceObservation, StatusSource, TransportCoordinator, TransportKind, TransportMode,
            TransportPolicy,
        };
        use serde_json::json;

        struct LowBattery;
        #[async_trait::async_trait]
        impl StatusSource for LowBattery {
            fn kind(&self) -> TransportKind {
                TransportKind::Wifi
            }

            async fn read_status(
                &self,
                _device_key: &str,
            ) -> crate::Result<Option<SourceObservation>> {
                let packet = json!({
                    "battery_percentage": 10,
                    "host_packet_data_jdb": {"host_packet_voltage": 51.2},
                });
                Ok(Some(SourceObservation::now(
                    packet.as_object().unwrap().clone(),
                )))
            }
        }

        #[derive(Default)]
        struct RecordingSender(Mutex<Vec<AlertNotification>>);
        #[async_trait::async_trait]
        impl AlertSender for RecordingSender {
            async fn send(
                &self,
                _config: &AlertConfig,
                channel: AlertChannel,
                notice: &AlertNotification,
            ) -> Result<(), AlertDeliveryError> {
                assert_eq!(channel, AlertChannel::Webhook);
                self.0.lock().unwrap().push(notice.clone());
                Ok(())
            }
        }

        let expected = [
            ("MISSING", "Garage Power", "Garage Power"),
            ("UNNAMED", "", "UNNAMED"),
            ("LITERAL", "Other label", "Unknown"),
            ("ACCOUNT", "Other label", "Account device"),
            ("PRODUCT", "Other label", "Account model"),
            ("VERIFIED", "Other label", "Verified product"),
            ("CATALOG", "Other label", "Catalog product"),
        ];
        let missing = (404, r#"{"code":404,"data":null}"#);
        let (address, server) = api_server_sequence(vec![
            missing,
            missing,
            missing,
            missing,
            missing,
            (200, r#"{"code":200,"data":{"productName":"Verified product"}}"#),
            (200, r#"{"code":200,"data":{"bound":true}}"#),
            (200, r#"{"code":200,"data":{"list":[
                {"productKey":"corrected","deviceKey":"MISSING"},
                {"productKey":"saved","deviceKey":"UNNAMED","deviceName":"  "},
                {"productKey":"saved","deviceKey":"LITERAL","deviceName":"Unknown"},
                {"productKey":"saved","deviceKey":"ACCOUNT","deviceName":"Account device"},
                {"productKey":"saved","deviceKey":"PRODUCT","deviceName":null,"productName":"Account model"}
            ]}}"#),
            (200, r#"{"code":200,"data":{"list":[{"productKey":"catalog","name":"Catalog product"}]}}"#),
        ])
        .await;
        let endpoint = Url::parse(&format!("http://{address}")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let candidates: Vec<_> = expected
            .iter()
            .map(|(key, configured, _)| Device {
                product_key: if *key == "CATALOG" {
                    "catalog"
                } else {
                    "saved"
                }
                .into(),
                device_key: (*key).into(),
                device_name: (*configured).into(),
                ..Device::default()
            })
            .collect();
        let devices = client
            .resolve_configured_device_bindings(&candidates)
            .await
            .unwrap();
        assert_eq!(devices[0].as_ref().unwrap().product_key, "corrected");
        assert_eq!(server.await.unwrap().len(), 9);

        let mode = TransportMode::WifiOnly;
        let interval = Duration::from_secs(1);
        let devices = devices
            .into_iter()
            .map(|device| {
                let coordinator = TransportCoordinator::new(
                    TransportPolicy::new(mode, interval).unwrap(),
                    "E1500LFP",
                    vec![Arc::new(LowBattery)],
                )
                .unwrap();
                MonitorDevice::new(device.unwrap(), Arc::new(coordinator))
            })
            .collect();
        let monitor = Monitor::new(MonitorPolicy::new(interval, mode).unwrap(), devices).unwrap();
        let snapshot = monitor.poll_once().await.unwrap();
        let delivery = Arc::new(RecordingSender::default());
        let mut manager = AlertManager::with_sender(
            AlertConfig {
                webhook: AlertEndpointConfig {
                    enabled: true,
                    url: Some(SecretString::new("http://127.0.0.1/unused")),
                },
                ..AlertConfig::default()
            },
            delivery.clone(),
        )
        .unwrap();
        let notices = manager.observe_snapshot(&snapshot).await;
        assert_eq!(notices.len(), expected.len());
        let notifications = delivery.0.lock().unwrap();
        assert_eq!(notifications.len(), expected.len());
        for (key, _, label) in expected {
            let status = snapshot
                .devices
                .iter()
                .find(|entry| entry.device_key == key)
                .unwrap();
            let alert = notifications
                .iter()
                .find(|entry| entry.device_key == key)
                .unwrap();
            assert_eq!(status.device_name, label, "{key}");
            assert_eq!(alert.device_name, label, "{key}");
            assert!(alert.message.contains(&format!("\nDevice: {label}\n")));
        }
    }

    #[test]
    fn account_device_match_prefers_exact_pair_and_recovers_only_unique_device_key() {
        let device = |product_key: &str, device_key: &str| Device {
            product_key: product_key.into(),
            device_key: device_key.into(),
            ..Device::default()
        };
        let account = vec![device("pk-current", "DK-ONE"), device("pk-valid", "DK-TWO")];

        assert_eq!(
            match_account_device("PK-VALID", "dk-two", &account),
            Some(&account[1])
        );
        assert_eq!(
            match_account_device("stale-pk", "dk-one", &account),
            Some(&account[0])
        );
        assert!(match_account_device("stale-pk", "missing", &account).is_none());

        let ambiguous = vec![device("pk-one", "DK-SHARED"), device("pk-two", "dk-shared")];
        assert!(match_account_device("stale-pk", "DK-SHARED", &ambiguous).is_none());
        let case_variants = [device("pA", "DK"), device("pa", "dk")];
        assert_eq!(
            match_account_device("pA", "dk", &case_variants),
            Some(&case_variants[0]),
        );
        assert!(match_account_device("PA", "dk", &case_variants).is_none());
    }

    #[tokio::test]
    async fn device_list_accepts_array_and_object_list_shapes_and_ignores_unknown_fields() {
        let (client, server) = authenticated_client(
            r#"{"code":200,"data":{"list":[{"deviceName":"E300LFP","productKey":"pk","deviceKey":"dk","onlineStatus":"1","protocol":"MQTT","signalStrength":"-63","unknownVendorField":true},{"productKey":null,"deviceKey":"malformed","onlineStatus":"offline"},{"productKey":"pk","deviceKey":null},{"productKey":"","deviceKey":"empty-product"},{"productKey":"missing-device"},{"deviceKey":"missing-product"},{"productKey":"pk","deviceKey":""}]}}"#,
        )
        .await;
        let devices = client.get_devices().await.unwrap();
        assert_eq!(devices.len(), 1);
        assert_eq!(devices[0].device_name, "E300LFP");
        assert_eq!(devices[0].signal_strength, Some(-63));
        assert!(devices[0].online);
        let captured_request = server.await.unwrap();
        let request = String::from_utf8_lossy(&captured_request);
        let request = request.to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/userdevicelist"));
        assert!(request.contains("authorization: synthetic-access-token"));

        let (array_client, array_server) = authenticated_client(
            r#"{"code":200,"data":[{"deviceName":"E1500LFP","productKey":"pk","deviceKey":"dk","onlineStatus":0},{"productKey":null,"deviceKey":"null-product"},{"productKey":"pk","deviceKey":null},{"productKey":"pk"},{"deviceKey":"dk"},{"productKey":"","deviceKey":"empty-product"},{"productKey":"pk","deviceKey":""}]}"#,
        )
        .await;
        let array_devices = array_client.get_devices().await.unwrap();
        assert_eq!(array_devices.len(), 1);
        assert!(!array_devices[0].online);
        array_server.await.unwrap();
    }

    #[tokio::test]
    async fn business_attributes_update_firmware_and_keep_unknown_raw_properties() {
        let body = r#"{"code":200,"data":{"deviceData":{"version":"1.2.3","mcuVersion":42},"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88.9","dataType":"INT"},{"resourceCode":"total_input_power","resourceValce":"14.8","dataType":"NUMBER"},{"resourceCode":"unknown_from_future","resourceValce":"opaque","dataType":"STRING"}]}}"#;
        let (client, server) = authenticated_client(body).await;
        let mut device: Device = serde_json::from_value(serde_json::json!({
            "productKey":"product-1","deviceKey":"device-1"
        }))
        .unwrap();
        let properties = client.get_device_properties(&mut device).await.unwrap();
        assert_eq!(device.firmware_version.as_deref(), Some("1.2.3"));
        assert_eq!(device.mcu_version.as_deref(), Some("42"));
        assert_eq!(properties.battery_percentage, Some(88));
        assert_eq!(properties.total_input_power, Some(14));
        assert_eq!(
            properties.get_by_code("battery_percentage"),
            Some(&serde_json::json!("88.9"))
        );
        assert_eq!(
            properties.get_by_code("unknown_from_future"),
            Some(&serde_json::json!("opaque"))
        );
        let telemetry = crate::telemetry::DeviceTelemetry::from_raw_properties(&properties.raw);
        assert_eq!(telemetry.battery_percentage, properties.battery_percentage);
        let request = String::from_utf8_lossy(&server.await.unwrap()).to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/getdevicebusinessattributes?"));
        assert!(request.contains("pk=product-1"));
        assert!(request.contains("dk=device-1"));
    }

    #[tokio::test]
    async fn device_properties_normalize_numeric_strings_in_cloud_rest_fixture() {
        let body = r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88.9","dataType":"INT"},{"resourceCode":"total_input_power","resourceValce":"0","dataType":"INT"},{"resourceCode":"remain_time","resourceValce":"-12.8","dataType":"LONG"},{"resourceCode":"total_output_power","resourceValce":"7.9","dataType":"ENUM"},{"resourceCode":"remain_charging_time","resourceValce":"not-a-number","dataType":"INT32"},{"resourceCode":"battery_temp","resourceValce":"24.5","dataType":"FLOAT"},{"resourceCode":"future_text","resourceValce":"91.5","dataType":"STRING"}]}}"#;
        let (client, server) = authenticated_client(body).await;
        let mut device: Device = serde_json::from_value(serde_json::json!({
            "productKey":"product-1","deviceKey":"device-1"
        }))
        .unwrap();

        let properties = client.get_device_properties(&mut device).await.unwrap();
        assert_eq!(properties.battery_percentage, Some(88));
        assert_eq!(properties.total_input_power, Some(0));
        assert_eq!(properties.remain_discharging_time, Some(-12));
        assert_eq!(properties.total_output_power, Some(7));
        assert_eq!(properties.remain_charging_time, None);
        assert_eq!(
            properties.get_by_code("future_text"),
            Some(&serde_json::json!("91.5"))
        );
        assert_eq!(
            properties.get_by_code("remain_charging_time"),
            Some(&serde_json::json!("not-a-number"))
        );
        assert_eq!(
            properties.get_by_code("battery_percentage"),
            Some(&serde_json::json!("88.9"))
        );

        let telemetry = crate::telemetry::DeviceTelemetry::from_raw_properties(&properties.raw);
        assert_eq!(telemetry.battery_percentage, properties.battery_percentage);
        assert_eq!(telemetry.total_input_power, Some(0));
        assert_eq!(telemetry.raw["total_input_power"], 0);
        assert_eq!(telemetry.total_output_power, Some(7));
        assert_eq!(telemetry.remain_time, Some(-12));
        assert_eq!(telemetry.remain_charging_time, None);
        assert_eq!(telemetry.temperature, Some(24.5));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rest_unknown_scalar_type_applies_best_effort_numeric_conversion() {
        let body = r#"{"code":200,"data":{"customizeTslInfo":[
            {"resourceCode":"total_input_power","resourceValce":"37","dataType":"vendorNumeric"},
            {"resourceCode":"total_output_power","resourceValce":"12.75","dataType":"vendorNumeric"},
            {"resourceCode":"remain_time","resourceValce":"invalid","dataType":"vendorNumeric"},
            {"resourceCode":"remain_charging_time","resourceValce":"23","dataType":"STRING"},
            {"resourceCode":"battery_percentage","resourceValce":"91.5"},
            {"resourceCode":"battery_temp","resourceValce":"Inf","dataType":"vendorNumeric"},
            {"resourceCode":"ac_switch_hm","resourceValce":"0.5","dataType":"INT"},
            {"resourceCode":"dc_switch_hm","resourceValce":"2","dataType":"vendorNumeric"},
            {"resourceCode":"future_unsigned","resourceValce":"18446744073709551615","dataType":"vendorNumeric"},
            {"resourceCode":"future_signed","resourceValce":"-9_007_199_254_740_993","dataType":"vendorNumeric"},
            {"resourceCode":"future_native","resourceValce":42.5,"dataType":"vendorNumeric"},
            {"resourceCode":"ac_data_output_hm","resourceValce":"{\"ac_output_power\":190}","dataType":"vendorNumeric"}
        ]}}"#;
        let (client, server) = authenticated_client(body).await;
        let mut device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let properties = client.get_device_properties(&mut device).await.unwrap();
        assert_eq!(properties.total_input_power, Some(37));
        assert_eq!(properties.total_output_power, Some(12));
        assert_eq!(properties.remain_discharging_time, None);
        assert_eq!(properties.remain_charging_time, None);
        assert_eq!(properties.battery_percentage, None);
        assert_eq!(properties.ac_switch, Some(false));
        assert_eq!(properties.dc_switch, Some(true));
        assert_eq!(properties.ac_output, None);
        assert_eq!(
            properties.get_by_code("total_input_power"),
            Some(&serde_json::json!("37"))
        );
        assert_eq!(
            properties.get_by_code("future_unsigned"),
            Some(&serde_json::json!("18446744073709551615"))
        );
        let request = String::from_utf8_lossy(&server.await.unwrap()).to_ascii_lowercase();
        assert!(request.starts_with("get /v2/binding/enduserapi/getdevicebusinessattributes?"));

        let (client, server) = authenticated_client(body).await;
        let telemetry = client
            .get_device_telemetry_with_retry(&mut device, CloudRetryPolicy::default())
            .await
            .unwrap();
        assert_eq!(telemetry.total_input_power, Some(37));
        assert_eq!(telemetry.total_output_power, Some(12));
        assert_eq!(telemetry.raw["total_output_power"], 12.75);
        assert_eq!(telemetry.remain_time, None);
        assert_eq!(telemetry.raw["remain_time"], "invalid");
        assert_eq!(telemetry.remain_charging_time, None);
        assert_eq!(telemetry.raw["remain_charging_time"], "23");
        assert_eq!(telemetry.battery_percentage, None);
        assert_eq!(telemetry.raw["battery_percentage"], "91.5");
        assert_eq!(telemetry.temperature, None);
        assert_eq!(telemetry.raw["battery_temp"], "Inf");
        assert_eq!(telemetry.ac_switch, Some(false));
        assert_eq!(telemetry.dc_switch, Some(true));
        assert_eq!(telemetry.raw["future_unsigned"].as_u64(), Some(u64::MAX));
        assert_eq!(
            telemetry.raw["future_signed"].as_i64(),
            Some(-9_007_199_254_740_993)
        );
        assert_eq!(telemetry.raw["future_native"], 42.5);
        assert_eq!(telemetry.ac_output_power, None);
        assert!(telemetry.raw["ac_data_output_hm"].is_string());
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rest_type_metadata_distinguishes_missing_and_explicit_empty() {
        use serde_json::json;

        const BODY: &str = r#"{"code":200,"data":{"customizeTslInfo":[
            {"resourceCode":"total_input_power","resourceValce":"37.5","dataType":null},
            {"resourceCode":"total_output_power","resourceValce":"12.75","dataType":""},
            {"resourceCode":"remain_time","resourceValce":"3.75","dataType":"  "},
            {"resourceCode":"remain_charging_time","resourceValce":"5.5"},
            {"resourceCode":"battery_percentage","resourceValce":"91"},
            {"resourceCode":"future_text","resourceValce":"5.5","dataType":"STRING"},
            {"resourceCode":"future_vendor","resourceValce":"9007199254740993","dataType":"vendorNumeric"},
            {"resourceCode":"future_invalid","resourceValce":"oops","dataType":null},
            {"resourceCode":"future_nonfinite","resourceValce":"Inf","dataType":""},
            {"resourceCode":"future_bad_type","resourceValce":"8","dataType":{"unknown":true}},
            {"resourceCode":"ac_data_output_hm","resourceValce":"{\"ac_output_power\":190}","dataType":null}
        ]}}"#;
        let mut device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let (client, http) = authenticated_client(BODY).await;
        let properties = client.get_device_properties(&mut device).await.unwrap();
        assert_eq!(properties.total_input_power, Some(37));
        assert_eq!(properties.total_output_power, Some(12));
        assert_eq!(properties.remain_discharging_time, Some(3));
        assert_eq!(properties.remain_charging_time, None);
        assert_eq!(properties.battery_percentage, Some(91));
        assert!(properties.ac_output.is_none());
        assert_eq!(properties.raw[0].data_type, "unknown");
        assert_eq!(properties.raw[1].data_type, "unknown");
        assert_eq!(properties.raw[2].data_type, "  ");
        assert!(properties.raw[3].data_type.is_empty());
        assert_eq!(
            properties.get_by_code("total_output_power"),
            Some(&json!("12.75"))
        );
        http.await.unwrap();

        let (client, http) = authenticated_client(BODY).await;
        let telemetry = client
            .get_device_telemetry_with_retry(&mut device, CloudRetryPolicy::default())
            .await
            .unwrap();
        assert_eq!(telemetry.total_input_power, Some(37));
        assert_eq!(telemetry.total_output_power, Some(12));
        assert_eq!(telemetry.remain_time, Some(3));
        assert_eq!(telemetry.remain_charging_time, None);
        assert_eq!(telemetry.battery_percentage, Some(91));
        assert_eq!(telemetry.raw["total_input_power"], 37.5);
        assert_eq!(telemetry.raw["total_output_power"], 12.75);
        assert_eq!(telemetry.raw["remain_time"], 3.75);
        assert_eq!(telemetry.raw["remain_charging_time"], "5.5");
        assert_eq!(telemetry.raw["future_text"], "5.5");
        assert_eq!(telemetry.raw["future_vendor"], 9_007_199_254_740_993_u64);
        assert_eq!(telemetry.raw["future_invalid"], "oops");
        assert_eq!(telemetry.raw["future_nonfinite"], "Inf");
        assert_eq!(telemetry.raw["future_bad_type"], 8);
        assert!(telemetry.raw["ac_data_output_hm"].is_string());
        assert!(telemetry.ac_output_power.is_none());
        http.await.unwrap();

        for (code, value) in [
            ("ac_data_output_hm", json!({"ac_output_power": 190})),
            ("host_packet_data_jdb", json!({"host_packet_voltage": 53.0})),
        ] {
            let text = value.to_string();
            let from_api = crate::telemetry::DeviceTelemetry::from_api;
            assert!(
                !from_api(&[json!({
                    "resourceCode":code, "resourceValce":text, "dataType": null
                })])
                .has_telemetry_fields()
            );
            assert!(
                from_api(&[json!({
                    "resourceCode":code, "resourceValce":text
                })])
                .has_telemetry_fields()
            );
            assert!(
                from_api(&[json!({
                    "resourceCode":code, "resourceValce":value, "dataType": null
                })])
                .has_telemetry_fields()
            );
        }

        let (client, http) = authenticated_client(BODY).await;
        let raw = client
            .get_device_business_attributes_raw(&device)
            .await
            .unwrap();
        let rows = raw["customizeTslInfo"].as_array().unwrap();
        assert_eq!(rows[0].get("dataType"), Some(&json!(null)));
        assert_eq!(rows[1].get("dataType"), Some(&json!("")));
        assert_eq!(rows[2].get("dataType"), Some(&json!("  ")));
        assert!(rows[3].get("dataType").is_none());
        http.await.unwrap();

        let older_rows: Vec<crate::model::RawProperty> = serde_json::from_value(json!([
            {"code":"total_input_power","value":"6"},
            {"code":"total_output_power","value":"11.75","data_type":""}
        ]))
        .unwrap();
        assert!(
            older_rows
                .iter()
                .all(|property| property.data_type.is_empty())
        );
        let legacy = crate::telemetry::DeviceTelemetry::from_raw_properties(&older_rows);
        assert_eq!(legacy.total_input_power, Some(6));
        assert_eq!(legacy.total_output_power, None);
        let round_trip = serde_json::to_value(&properties.raw).unwrap();
        let rows: Vec<crate::model::RawProperty> = serde_json::from_value(round_trip).unwrap();
        assert_eq!(rows, properties.raw);
        let replayed = crate::telemetry::DeviceTelemetry::from_raw_properties(&rows);
        assert_eq!(replayed.total_output_power, Some(12));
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
    async fn cloud_rest_boolean_aliases_reach_shared_telemetry() {
        let body = r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88"},{"resourceCode":"battery_temp","resourceValce":"22"},{"resourceCode":"ac_switch_hm","resourceValce":"enabled","dataType":"BOOL"},{"resourceCode":"dc_switch_hm","resourceValce":"future-state","dataType":"BOOL"},{"resourceCode":"future_control","resourceValce":{"mode":"new"}}]}}"#;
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
        assert_eq!(telemetry.ac_switch, Some(true));
        assert_eq!(telemetry.dc_switch, None);
        assert!(telemetry.has_telemetry_fields());
        assert_eq!(telemetry.raw["ac_switch_hm"], "enabled");
        assert_eq!(telemetry.raw["dc_switch_hm"], "future-state");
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
                    "id": 1,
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
                },
                {
                    "code": "malformed_id",
                    "id": 9000,
                    "dataType": "INT",
                    "subType": "R"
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
        assert_eq!(properties[0].datapoint_id, Some(1));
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
            r#"{"code":200,"data":{"properties":[{"code":"dc_switch_hm","id":38,"name":"DC switch","dataType":"BOOL","subType":"RW"}]}}"#,
        )
        .await;
        let device = Device {
            product_key: "pk".into(),
            ..Device::default()
        };
        let flat = flat_client.get_product_tsl(&device).await.unwrap();
        assert_eq!(flat.len(), 1);
        assert_eq!(flat[0].code, "dc_switch_hm");
        assert_eq!(flat[0].datapoint_id, Some(38));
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
    async fn malformed_live_tsl_catalog_preserves_provenance_and_fails_closed() {
        let device = Device {
            product_key: "pk".into(),
            ..Device::default()
        };
        let (partial_client, partial_server) = authenticated_client(
            r#"{"code":200,"data":{"properties":[{"code":"valid_switch","id":731,"dataType":"BOOL","subType":"RW"},{"code":"ac_switch_hm","id":"40","dataType":"BOOL","subType":"R"}]}}"#,
        )
        .await;
        let partial = partial_client
            .get_product_tsl_catalog(&device)
            .await
            .unwrap();
        assert!(!partial.is_complete());
        assert_eq!(partial.properties().len(), 1);
        assert!(crate::controls::select_control_tsl_catalog(Some(partial), None).is_empty());
        partial_server.await.unwrap();

        let (empty_client, empty_server) =
            authenticated_client(r#"{"code":200,"data":{"properties":[]}}"#).await;
        let empty = empty_client.get_product_tsl_catalog(&device).await.unwrap();
        assert!(empty.is_complete());
        let empty_fallback = crate::controls::select_control_tsl_catalog(Some(empty), None);
        assert_eq!(empty_fallback.len(), 15);
        assert_eq!(empty_fallback[0].datapoint_id, Some(40));
        empty_server.await.unwrap();

        let protected_empty = crate::controls::select_control_tsl_catalog(
            Some(crate::cloud_api::ProductTslCatalog {
                properties: Vec::new(),
                complete: true,
            }),
            Some(Vec::new()),
        );
        assert_eq!(protected_empty.len(), 15);
        assert_eq!(protected_empty[0].datapoint_id, Some(40));

        let (malformed_client, malformed_server) =
            authenticated_client(r#"{"code":200,"data":{"tslJson":"not-json"}}"#).await;
        let malformed = malformed_client
            .get_product_tsl_catalog(&device)
            .await
            .unwrap();
        assert!(!malformed.is_complete());
        assert!(malformed.properties().is_empty());
        assert!(crate::controls::select_control_tsl_catalog(Some(malformed), None).is_empty());
        malformed_server.await.unwrap();

        // A malformed live response may use a nonempty cached catalog. Both a
        // valid empty live response and an unavailable lookup may reach the
        // standard defaults when no usable cache exists.
        let cached = vec![
            TslProperty::from_api(&serde_json::json!({
                "code": "cached_switch", "id": 733, "dataType": "BOOL", "subType": "RW"
            }))
            .unwrap(),
        ];
        let (malformed_cached_client, malformed_cached_server) =
            authenticated_client(r#"{"code":200,"data":{"tslJson":"not-json"}}"#).await;
        let malformed_cached = malformed_cached_client
            .get_product_tsl_catalog(&device)
            .await
            .unwrap();
        let selected =
            crate::controls::select_control_tsl_catalog(Some(malformed_cached), Some(cached));
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].code, "cached_switch");
        malformed_cached_server.await.unwrap();

        for body in ["not-json", r#"{"message":"missing numeric code"}"#] {
            let (client, server) = authenticated_client(body).await;
            let catalog = client.get_product_tsl_catalog(&device).await.unwrap();
            assert!(!catalog.is_complete());
            assert!(crate::controls::select_control_tsl_catalog(Some(catalog), None).is_empty());
            server.await.unwrap();
        }

        let (conflicting_shape_client, conflicting_shape_server) = authenticated_client(
            r#"{"code":200,"data":{"tslJson":"null","properties":[{"code":"flat_switch","id":734,"dataType":"BOOL","subType":"RW"}]}}"#,
        )
        .await;
        let conflicting_shape = conflicting_shape_client
            .get_product_tsl_catalog(&device)
            .await
            .unwrap();
        assert!(!conflicting_shape.is_complete());
        assert_eq!(conflicting_shape.properties().len(), 1);
        assert!(
            crate::controls::select_control_tsl_catalog(Some(conflicting_shape), None).is_empty()
        );
        conflicting_shape_server.await.unwrap();

        let (conflicting_catalog_client, conflicting_catalog_server) = authenticated_client(
            r#"{"code":200,"data":{"tslJson":"{\"properties\":[]}","properties":[{"code":"ac_switch_hm","id":40,"dataType":"BOOL","subType":"R"}]}}"#,
        )
        .await;
        let conflicting_catalog = conflicting_catalog_client
            .get_product_tsl_catalog(&device)
            .await
            .unwrap();
        assert!(!conflicting_catalog.is_complete());
        assert!(conflicting_catalog.properties().is_empty());
        let selected = crate::controls::select_control_tsl_catalog(Some(conflicting_catalog), None);
        let controls = crate::controls::control_datapoints_for_tsl(&selected, None).unwrap();
        assert!(!controls.contains_key("ac_switch_hm"));
        conflicting_catalog_server.await.unwrap();

        let (malformed_flat_client, malformed_flat_server) = authenticated_client(
            r#"{"code":200,"data":{"tslJson":{"properties":[]},"properties":{"ac_switch_hm":{"id":40,"dataType":"BOOL","subType":"R"}}}}"#,
        )
        .await;
        let malformed_flat = malformed_flat_client
            .get_product_tsl_catalog(&device)
            .await
            .unwrap();
        assert!(!malformed_flat.is_complete());
        assert!(malformed_flat.properties().is_empty());
        assert!(crate::controls::select_control_tsl_catalog(Some(malformed_flat), None).is_empty());
        malformed_flat_server.await.unwrap();

        let unavailable = crate::controls::select_control_tsl_catalog(None, None);
        assert_eq!(unavailable.len(), 15);
        assert_eq!(unavailable[0].datapoint_id, Some(40));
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

        let (online_client, online_server) = authenticated_client(
            r#"{"code":200,"data":[{"productKey":"p key","deviceKey":"d/key","online":false}]}"#,
        )
        .await;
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
                .starts_with("get /v2/binding/enduserapi/userdevicelist?pagenum=1&pagesize=100")
        );
    }

    #[tokio::test]
    async fn catalog_uses_enduser_endpoint_and_empty_shapes_are_safe() {
        let (client, server) = authenticated_client(
            r#"{"code":200,"data":{"list":[{"productKey":"pk","name":"E1500LFP"},{"name":"incomplete"}]}}"#,
        )
        .await;
        let catalog = client.get_product_catalog().await.unwrap();
        assert_eq!(catalog.len(), 1, "catalog skips rows without productKey");
        assert_eq!(catalog["pk"], "E1500LFP");
        let request = String::from_utf8_lossy(&server.await.unwrap()).into_owned();
        let request_line = request.lines().next().unwrap();
        let (method, target, _) = {
            let mut parts = request_line.split_whitespace();
            (
                parts.next().unwrap(),
                parts.next().unwrap(),
                parts.next().unwrap(),
            )
        };
        assert_eq!(method, "GET");
        let parsed = Url::parse(&format!("http://localhost{target}")).unwrap();
        assert_eq!(parsed.path(), "/v2/enduser/enduserapi/getProductList");
        let query: HashMap<_, _> = parsed.query_pairs().into_owned().collect();
        assert_eq!(query.get("pageNum").map(String::as_str), Some("1"));
        assert_eq!(query.get("pageSize").map(String::as_str), Some("100"));

        for empty_data in [r#"{}"#, r#"{"list":null}"#, r#"{"list":[]}"#] {
            let body = format!(r#"{{"code":200,"data":{empty_data}}}"#);
            let (empty_client, empty_server) = authenticated_client(body).await;
            assert!(empty_client.get_product_catalog().await.unwrap().is_empty());
            empty_server.await.unwrap();
        }

        let (error_client, error_server) =
            authenticated_client(r#"{"code":5031,"msg":"catalog unavailable"}"#).await;
        assert!(matches!(
            error_client.get_product_catalog().await,
            Err(PecronError::Api { code: 5031, .. })
        ));
        error_server.await.unwrap();
    }

    #[tokio::test]
    async fn product_tsl_keeps_missing_data_type_blank_after_upstream_normalization() {
        let (client, server) = authenticated_client(
            r#"{"code":200,"data":{"properties":[{"code":"custom_switch","id":731,"subType":"RW"}]}}"#,
        )
        .await;
        let device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let properties = client.get_product_tsl(&device).await.unwrap();
        assert_eq!(properties.len(), 1);
        assert_eq!(properties[0].data_type, "");
        server.await.unwrap();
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
    async fn command_rejections_are_reported_and_nonwritable_tsl_is_rejected_locally() {
        let (client, server) =
            authenticated_client(r#"{"code":500,"msg":"command rejected synthetic-access-token"}"#)
                .await;
        let device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let result = client.set_ac_output(&device, true).await.unwrap();
        assert!(!result.success);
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

    #[tokio::test]
    async fn upstream_tsl_control_validation_rejects_direct_rest_write_before_request() {
        let mut client =
            CloudClient::with_test_endpoint(Region::US, Url::parse("http://127.0.0.1:1").unwrap());
        client.set_test_access_token("synthetic-token");
        let device = Device {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ..Default::default()
        };
        let property = TslProperty::from_api(&serde_json::json!({
            "code":"vendor_mode", "dataType":"ENUM", "subType":"RW", "specs":{"1":"Low", "3":"High"}
        }))
        .unwrap();
        for value in [PropertyValue::Integer(2), PropertyValue::Bool(true)] {
            assert!(matches!(
                client.set_tsl_property(&device, &property, value).await,
                Err(PecronError::InvalidInput(_))
            ));
        }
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
    async fn auth_key_regeneration_fallback_handles_missing_data_in_http_200_when_allowed() {
        let (address, server) = api_server_sequence(vec![
            (200, r#"{"code":200,"data":{}}"#),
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
    async fn auth_key_missing_data_in_http_200_does_not_rotate_without_opt_in() {
        let (address, server) = api_server(r#"{"code":200,"data":{}}"#).await;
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
            Err(PecronError::InvalidResponse(_))
        ));
        let request = String::from_utf8(server.await.unwrap()).unwrap();
        assert!(request.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(!request.contains("regenerateAuthKey"));
    }

    #[tokio::test]
    async fn auth_key_invalid_material_respects_explicit_regeneration() {
        const INVALID_BASE64: &str = r#"{"code":200,"data":{"authKey":"synthetic-invalid!"}}"#;
        const WRONG_LENGTH: &str = r#"{"code":200,"data":{"authKey":"c3ludGhldGlj"}}"#;
        const VALID: &str = r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#;
        const GET: &str = "POST /v2/binding/enduserapi/getAuthKey ";
        const REGENERATE: &str = "POST /v2/binding/enduserapi/regenerateAuthKey ";
        let device = Device {
            product_key: "product-1".into(),
            device_key: "device-2".into(),
            ..Device::default()
        };
        for (responses, allow_rotation, expected_routes, succeeds) in [
            (
                vec![(200, INVALID_BASE64), (200, VALID)],
                true,
                vec![GET, REGENERATE],
                true,
            ),
            (
                vec![(200, WRONG_LENGTH), (200, VALID)],
                true,
                vec![GET, REGENERATE],
                true,
            ),
            (vec![(200, INVALID_BASE64)], false, vec![GET], false),
            (vec![(200, WRONG_LENGTH)], false, vec![GET], false),
            (
                vec![
                    (200, r#"{"code":4001,"msg":"synthetic-first-error"}"#),
                    (200, WRONG_LENGTH),
                ],
                true,
                vec![GET, REGENERATE],
                false,
            ),
        ] {
            let (address, server) = api_server_sequence(responses).await;
            let endpoint = Url::parse(&format!("http://{address}/")).unwrap();
            let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
            client.set_test_access_token("synthetic-access-token");
            let result = client
                .get_device_auth_key_with_optional_regeneration(&device, allow_rotation)
                .await;
            if succeeds {
                assert_eq!(result.unwrap().expose_secret(), "MDEyMzQ1Njc4OWFiY2RlZg==");
            } else {
                let error = result.unwrap_err();
                assert!(matches!(
                    &error,
                    PecronError::InvalidResponse(message)
                        if message == "auth-key response contains invalid key material"
                ));
                let diagnostic = format!("{error:?} {error}");
                for secret in [
                    "synthetic-invalid!",
                    "c3ludGhldGlj",
                    "synthetic-first-error",
                ] {
                    assert!(!diagnostic.contains(secret));
                }
            }
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), expected_routes.len());
            for (request, expected) in requests.iter().zip(expected_routes) {
                let request = String::from_utf8_lossy(request);
                assert!(request.starts_with(expected));
                assert!(request.ends_with("pk=product-1&dk=device-2"));
            }
        }

        let (address, server) = api_server_sequence(vec![(429, "{}")]).await;
        let endpoint = Url::parse(&format!("http://{address}/")).unwrap();
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        assert!(matches!(
            client
                .get_device_auth_key_with_optional_regeneration(&Device::default(), true)
                .await,
            Err(PecronError::InvalidInput(_))
        ));
        assert!(matches!(
            client
                .get_device_auth_key_with_optional_regeneration(&device, true)
                .await,
            Err(PecronError::RateLimited { .. })
        ));
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(String::from_utf8_lossy(&requests[0]).starts_with(GET));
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
