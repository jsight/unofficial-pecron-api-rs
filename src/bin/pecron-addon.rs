use std::{
    collections::{HashMap, HashSet},
    fs::{self, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rumqttc_ha::AsyncClient;
#[cfg(test)]
use rumqttc_ha::{Broker, Event, Incoming, MqttOptions, Outgoing, QoS, Transport};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use std::collections::VecDeque;
#[cfg(test)]
use std::sync::Mutex as StdMutex;
use tokio::sync::{Mutex, mpsc, watch};
use unofficial_pecron_api_rs::config::ConfigStore;
use unofficial_pecron_api_rs::{
    AccountDeviceSnapshot, AlertManager, AppConfig, CloudClient, CloudLoginPreference,
    CloudMqttConfig, CloudMqttHandle, CloudMqttSession, CloudRestControlBackend,
    CloudRestStatusSource, ConfigDevice, ControlBackend, ControlRouter, Device, HaControlCommand,
    HomeAssistantBridge, ManagedRuleRuntime, Monitor, MonitorDevice, MonitorPolicy,
    MonitorSnapshot, PecronError, PollIntervalGuidanceTarget, ProcessRuleCommandExecutor, Result,
    RoutedRuleExecutor, RuleDevice, RuleExecution, StatusSource, TransportCoordinator,
    TransportMode, TransportPolicy, WifiControlBackend, WifiSessionCoordinator,
    WifiTcpStatusSource, control_datapoints_for_tsl, is_default_control_tsl,
    select_control_tsl_catalog,
    warmup::{
        CloudHighFrequencyReportingControl, HighFrequencyReportingControl,
        HighFrequencyWarmupPolicy, HighFrequencyWarmupReport, HighFrequencyWarmupSession,
        HighFrequencyWarmupTarget, WarmupRenewal, WarmupRenewalLease,
    },
};
use unofficial_pecron_api_rs::{AddonHealth, AddonOptions};
#[cfg(feature = "ble")]
use unofficial_pecron_api_rs::{BleControlBackend, BleStatusSource};
#[cfg(test)]
use unofficial_pecron_api_rs::{HaMqttMessage, HaMqttPublisher, HomeAssistantMqttConfig};
use zeroize::Zeroizing;

#[path = "../ha_mqtt_runtime.rs"]
mod ha_mqtt_runtime;
#[cfg(test)]
use ha_mqtt_runtime::{
    HaMqttReconnect, RumqttPublishAcks, RumqttPublishRequest, StateUnsubscribeRetries,
    graceful_mqtt_disconnect, home_assistant_mqtt_options, is_ha_command_topic, run_ha_mqtt,
    schedule_availability_check,
};
use ha_mqtt_runtime::{HaMqttService, RumqttPublisher, refresh_recovered_discovery, stop_ha_mqtt};

const OPTIONS_PATH: &str = "/data/options.json";
const DATA_DIR: &str = "/data";
const HEALTH_PATH: &str = "/data/health.json";
const CONTROL_CATALOG_STATE_PATH: &str = "/data/control-catalog-state.json";
const MAX_CONTROL_CATALOG_STATE_BYTES: u64 = 1_048_576;

static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);
static CONTROL_CATALOG_TEMP_ID: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ControlCatalogStateDocument {
    version: u32,
    known_devices: Vec<ControlCatalogStateIdentity>,
    entries: Vec<ControlCatalogStateEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ControlCatalogStateIdentity {
    product_key: String,
    device_key: String,
}

#[derive(Debug, Clone, Serialize)]
struct ControlCatalogStateEntry {
    product_key: String,
    device_key: String,
    #[serde(default)]
    fail_closed: bool,
    #[serde(default)]
    valid_empty: bool,
    #[serde(default)]
    allow_default_fallback: bool,
    verified_catalog: Option<Vec<unofficial_pecron_api_rs::TslProperty>>,
    #[serde(skip)]
    malformed_catalog: bool,
}

impl<'de> Deserialize<'de> for ControlCatalogStateEntry {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        struct RawEntry {
            product_key: String,
            device_key: String,
            #[serde(default)]
            fail_closed: bool,
            #[serde(default)]
            valid_empty: bool,
            #[serde(default)]
            allow_default_fallback: bool,
            #[serde(default)]
            verified_catalog: Option<Vec<serde_json::Value>>,
        }

        let raw = RawEntry::deserialize(deserializer)?;
        let mut malformed_catalog = false;
        let verified_catalog = raw.verified_catalog.map(|values| {
            if values.is_empty() {
                malformed_catalog = true;
                return Vec::new();
            }
            let mut properties = Vec::with_capacity(values.len());
            for value in values {
                let valid_data_type = value
                    .get("data_type")
                    .and_then(serde_json::Value::as_str)
                    .is_some();
                let property =
                    serde_json::from_value::<unofficial_pecron_api_rs::TslProperty>(value).ok();
                match property {
                    Some(property)
                        if valid_data_type
                            && !property.code.trim().is_empty()
                            && property.writable
                                == property.sub_type.to_ascii_uppercase().contains('W')
                            && property.datapoint_id.is_none_or(|id| id <= 0x1fff) =>
                    {
                        properties.push(property);
                    }
                    _ => malformed_catalog = true,
                }
            }
            properties
        });
        let verified_catalog = if malformed_catalog {
            None
        } else {
            verified_catalog
        };

        Ok(Self {
            product_key: raw.product_key,
            device_key: raw.device_key,
            fail_closed: raw.fail_closed,
            valid_empty: raw.valid_empty,
            allow_default_fallback: raw.allow_default_fallback,
            verified_catalog,
            malformed_catalog,
        })
    }
}

struct ControlCatalogStateStore {
    path: PathBuf,
    known_devices: Vec<ControlCatalogStateIdentity>,
    entries: Vec<ControlCatalogStateEntry>,
    dirty: bool,
}

impl ControlCatalogStateStore {
    fn load(path: &Path, devices: &[ConfigDevice]) -> Self {
        let mut store = Self {
            path: path.to_owned(),
            known_devices: Vec::new(),
            entries: Vec::new(),
            dirty: false,
        };
        #[cfg(not(unix))]
        match fs::symlink_metadata(path) {
            Ok(metadata)
                if metadata.file_type().is_symlink()
                    || !metadata.is_file()
                    || metadata.len() > MAX_CONTROL_CATALOG_STATE_BYTES =>
            {
                store.fail_closed_for(devices);
                return store;
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return store,
            Err(_) => {
                store.fail_closed_for(devices);
                return store;
            }
        }
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // FILE_FLAG_OPEN_REPARSE_POINT asks Windows to open a link itself
            // so the handle metadata below can reject it without a path race.
            options.custom_flags(0x0020_0000);
        }
        let mut file = match options.open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return store,
            Err(_) => {
                store.fail_closed_for(devices);
                return store;
            }
        };
        let metadata = match file.metadata() {
            Ok(metadata)
                if metadata.is_file()
                    && !metadata.file_type().is_symlink()
                    && metadata.len() <= MAX_CONTROL_CATALOG_STATE_BYTES =>
            {
                metadata
            }
            _ => {
                store.fail_closed_for(devices);
                return store;
            }
        };
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        if Read::by_ref(&mut file)
            .take(MAX_CONTROL_CATALOG_STATE_BYTES + 1)
            .read_to_end(&mut bytes)
            .is_err()
            || bytes.len() as u64 > MAX_CONTROL_CATALOG_STATE_BYTES
        {
            store.fail_closed_for(devices);
            return store;
        }
        let document = serde_json::from_slice::<ControlCatalogStateDocument>(&bytes).ok();
        match document {
            Some(document) if document.version == 2 => {
                store.known_devices = document.known_devices;
                store.entries = document.entries;
                let missing = devices
                    .iter()
                    .filter(|device| {
                        store.known_device_index(device).is_some()
                            && store.entry_index(device).is_none()
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                if !missing.is_empty() {
                    // A device listed in prior trusted state but missing its
                    // decision is incomplete. A newly configured device is
                    // absent from known_devices and may take the normal
                    // upstream default fallback until its own decision is saved.
                    store.fail_closed_for(&missing);
                }
                let unlisted_entries = devices
                    .iter()
                    .filter(|device| {
                        store.entry_index(device).is_some()
                            && store.known_device_index(device).is_none()
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                if !unlisted_entries.is_empty() {
                    store.fail_closed_for(&unlisted_entries);
                }
                let conflicting = devices
                    .iter()
                    .filter(|device| {
                        store
                            .entries
                            .iter()
                            .filter(|entry| {
                                entry.product_key == device.product_key
                                    && entry.device_key.eq_ignore_ascii_case(&device.device_key)
                            })
                            .count()
                            > 1
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                if !conflicting.is_empty() {
                    // Conflicting duplicate records must never let a later
                    // permissive entry override a fail-closed decision.
                    store.fail_closed_for(&conflicting);
                    store.remove_duplicate_entries_for(&conflicting);
                }
                let incomplete = devices
                    .iter()
                    .filter(|device| {
                        store.entry_index(device).is_some_and(|index| {
                            let entry = &store.entries[index];
                            let has_conflicting_fallbacks =
                                entry.valid_empty && entry.allow_default_fallback;
                            let fallback_with_catalog = (entry.valid_empty
                                || entry.allow_default_fallback)
                                && entry.verified_catalog.is_some();
                            entry.malformed_catalog
                                || (!entry.fail_closed
                                    && !entry.valid_empty
                                    && !entry.allow_default_fallback
                                    && entry.verified_catalog.is_none())
                                || has_conflicting_fallbacks
                                || fallback_with_catalog
                        })
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                if !incomplete.is_empty() {
                    // A parseable but incomplete version-1 entry is not proof
                    // of a valid empty catalog. Preserve safety on restart.
                    store.fail_closed_for(&incomplete);
                }
            }
            _ => store.fail_closed_for(devices),
        }
        store
    }

    fn cached_catalog(
        &mut self,
        configured: &ConfigDevice,
        configured_cache: Option<Vec<unofficial_pecron_api_rs::TslProperty>>,
    ) -> Option<Vec<unofficial_pecron_api_rs::TslProperty>> {
        let index = self.entry_index(configured);
        if let Some(index) = index {
            let entry = &mut self.entries[index];
            if let Some(properties) = configured_cache
                .as_ref()
                .filter(|properties| !properties.is_empty())
            {
                if entry.fail_closed
                    || entry.valid_empty
                    || entry.allow_default_fallback
                    || entry.verified_catalog.as_ref() != Some(properties)
                {
                    // A usable configured cache is an explicit recovery path.
                    // Persist it so option regeneration cannot erase recovery.
                    entry.fail_closed = false;
                    entry.valid_empty = false;
                    entry.allow_default_fallback = false;
                    entry.verified_catalog = Some(properties.clone());
                    entry.malformed_catalog = false;
                    self.dirty = true;
                }
            }
            if entry.fail_closed {
                return Some(Vec::new());
            }
            if entry.valid_empty {
                return None;
            }
            if entry.allow_default_fallback {
                if configured_cache.as_ref().is_some_and(Vec::is_empty) {
                    // This marker records an outage-driven choice of defaults,
                    // not a successful TSL response. A newly supplied but
                    // malformed authoritative cache must therefore fail closed.
                    entry.fail_closed = true;
                    entry.allow_default_fallback = false;
                    entry.verified_catalog = None;
                    self.dirty = true;
                    return Some(Vec::new());
                }
                return None;
            }
            return entry.verified_catalog.clone().or(configured_cache);
        }
        match configured_cache {
            Some(properties) if !properties.is_empty() => {
                let index = self.ensure_entry(configured);
                let entry = &mut self.entries[index];
                entry.verified_catalog = Some(properties.clone());
                self.dirty = true;
                Some(properties)
            }
            Some(_) => {
                let index = self.ensure_entry(configured);
                let entry = &mut self.entries[index];
                entry.fail_closed = true;
                self.dirty = true;
                Some(Vec::new())
            }
            None => None,
        }
    }

    fn observe_live_catalog(
        &mut self,
        configured: &ConfigDevice,
        complete: bool,
        properties: &[unofficial_pecron_api_rs::TslProperty],
        cached: Option<&[unofficial_pecron_api_rs::TslProperty]>,
    ) {
        let index = self.ensure_entry(configured);
        let entry = &mut self.entries[index];
        if complete {
            entry.fail_closed = false;
            if !properties.is_empty() {
                entry.valid_empty = false;
                entry.allow_default_fallback = false;
                entry.verified_catalog = Some(properties.to_vec());
                entry.malformed_catalog = false;
            } else if let Some(cached) = cached.filter(|cached| !cached.is_empty()) {
                entry.valid_empty = false;
                entry.allow_default_fallback = false;
                entry.verified_catalog = Some(cached.to_vec());
                entry.malformed_catalog = false;
            } else {
                // A complete empty live TSL intentionally preserves the
                // upstream fallback to defaults when no usable cache exists.
                entry.valid_empty = true;
                entry.allow_default_fallback = false;
                entry.verified_catalog = None;
            }
        } else if cached.is_none_or(|properties| properties.is_empty()) {
            entry.fail_closed = true;
            entry.valid_empty = false;
            entry.allow_default_fallback = false;
            entry.verified_catalog = None;
        }
        self.dirty = true;
    }

    fn observe_default_fallback(&mut self, configured: &ConfigDevice) {
        let index = self.ensure_entry(configured);
        let entry = &mut self.entries[index];
        if !entry.fail_closed && !entry.valid_empty && entry.verified_catalog.is_none() {
            entry.valid_empty = false;
            entry.allow_default_fallback = true;
            self.dirty = true;
        }
    }

    fn fail_closed_for(&mut self, devices: &[ConfigDevice]) {
        for device in devices {
            self.ensure_entry(device);
            if let Some(index) = self.entry_index(device) {
                self.entries[index].fail_closed = true;
                self.entries[index].valid_empty = false;
                self.entries[index].allow_default_fallback = false;
                self.entries[index].verified_catalog = None;
                self.entries[index].malformed_catalog = false;
            }
        }
        self.dirty = true;
    }

    fn remove_duplicate_entries_for(&mut self, devices: &[ConfigDevice]) {
        let identities = devices
            .iter()
            .map(|device| {
                (
                    device.product_key.clone(),
                    device.device_key.to_ascii_lowercase(),
                )
            })
            .collect::<HashSet<_>>();
        let mut kept = HashSet::new();
        let before = self.entries.len();
        self.entries.retain(|entry| {
            let identity = (
                entry.product_key.clone(),
                entry.device_key.to_ascii_lowercase(),
            );
            !identities.contains(&identity) || kept.insert(identity)
        });
        if self.entries.len() != before {
            self.dirty = true;
        }
    }

    fn entry_index(&self, configured: &ConfigDevice) -> Option<usize> {
        self.entries.iter().position(|entry| {
            entry.product_key == configured.product_key
                && entry
                    .device_key
                    .eq_ignore_ascii_case(&configured.device_key)
        })
    }

    fn known_device_index(&self, configured: &ConfigDevice) -> Option<usize> {
        self.known_devices.iter().position(|identity| {
            identity.product_key == configured.product_key
                && identity
                    .device_key
                    .eq_ignore_ascii_case(&configured.device_key)
        })
    }

    fn ensure_known_device(&mut self, configured: &ConfigDevice) {
        if self.known_device_index(configured).is_none() {
            self.known_devices.push(ControlCatalogStateIdentity {
                product_key: configured.product_key.clone(),
                device_key: configured.device_key.clone(),
            });
            self.dirty = true;
        }
    }

    fn ensure_entry(&mut self, configured: &ConfigDevice) -> usize {
        self.ensure_known_device(configured);
        if let Some(index) = self.entry_index(configured) {
            return index;
        }
        self.entries.push(ControlCatalogStateEntry {
            product_key: configured.product_key.clone(),
            device_key: configured.device_key.clone(),
            fail_closed: false,
            valid_empty: false,
            allow_default_fallback: false,
            verified_catalog: None,
            malformed_catalog: false,
        });
        self.entries.len() - 1
    }

    fn save(&mut self) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }
        let parent = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        fs::create_dir_all(parent).map_err(|_| {
            PecronError::InvalidInput("control catalog state directory is unavailable".into())
        })?;
        let document = ControlCatalogStateDocument {
            version: 2,
            known_devices: self.known_devices.clone(),
            entries: self.entries.clone(),
        };
        let bytes = serde_json::to_vec(&document).map_err(|_| {
            PecronError::InvalidInput("control catalog state cannot be serialized".into())
        })?;
        if bytes.len() as u64 > MAX_CONTROL_CATALOG_STATE_BYTES {
            return Err(PecronError::InvalidInput(
                "control catalog state exceeds the supported size".into(),
            ));
        }
        let id = CONTROL_CATALOG_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let temp_path = parent.join(format!(
            ".control-catalog-state-{}-{id}.tmp",
            std::process::id()
        ));
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let result = (|| {
            let mut file = options.open(&temp_path).map_err(|_| {
                PecronError::InvalidInput("control catalog state cannot be created".into())
            })?;
            file.write_all(&bytes).map_err(|_| {
                PecronError::InvalidInput("control catalog state cannot be written".into())
            })?;
            file.sync_all().map_err(|_| {
                PecronError::InvalidInput("control catalog state cannot be synced".into())
            })?;
            drop(file);
            #[cfg(windows)]
            if self.path.exists() {
                fs::remove_file(&self.path).map_err(|_| {
                    PecronError::InvalidInput("control catalog state cannot be replaced".into())
                })?;
            }
            fs::rename(&temp_path, &self.path).map_err(|_| {
                PecronError::InvalidInput("control catalog state cannot be replaced".into())
            })?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600)).map_err(
                    |_| {
                        PecronError::InvalidInput(
                            "control catalog state permissions cannot be restricted".into(),
                        )
                    },
                )?;
            }
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp_path);
        } else {
            self.dirty = false;
        }
        result
    }
}

#[derive(Clone)]
struct SelectedDevice {
    device: Device,
    configured: ConfigDevice,
    account_bound: bool,
    tsl: Vec<unofficial_pecron_api_rs::TslProperty>,
}

struct AddonCloudRecovery {
    client: Arc<Mutex<CloudClient>>,
    selected: Vec<SelectedDevice>,
    canonical: HashMap<String, Device>,
    account_status: AccountDeviceSnapshot,
    local_routes: HashMap<String, RecoveredAddonLocalRoutes>,
}

#[derive(Default)]
struct RecoveredAddonLocalRoutes {
    model: String,
    wifi: Option<(Arc<dyn StatusSource>, WifiSessionCoordinator)>,
    #[cfg(feature = "ble")]
    ble: Option<AddonBleRoute>,
}

#[cfg(feature = "ble")]
type AddonBleRoute = (
    Arc<dyn StatusSource>,
    unofficial_pecron_api_rs::transport::ble::BleDeviceSession,
);

impl RecoveredAddonLocalRoutes {
    async fn attach(self, monitored: &MonitorDevice, sessions: &mut AddonLocalSessions) {
        let coordinator = &monitored.coordinator;
        let key = &monitored.device.device_key;
        coordinator.update_local_model(&self.model);
        if let Some((source, session)) = self.wifi {
            match coordinator.attach_missing_local_source(source).await {
                Ok(true) => {
                    sessions.wifi.insert(key.clone(), session);
                }
                Ok(false) => {}
                Err(error) => log_safe("Pecron Wi-Fi recovery could not attach a source", &error),
            }
        }
        #[cfg(feature = "ble")]
        if let Some((source, session)) = self.ble {
            match coordinator.attach_missing_local_source(source).await {
                Ok(true) => {
                    sessions.ble.insert(key.clone(), session);
                }
                Ok(false) => {}
                Err(error) => log_safe("Pecron BLE recovery could not attach a source", &error),
            }
        }
    }
}

struct CloudMqttRuntime {
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
    event_task: tokio::task::JoinHandle<()>,
    guidance_task: tokio::task::JoinHandle<()>,
    handle: CloudMqttHandle,
}

impl CloudMqttRuntime {
    async fn stop(self) {
        let _ = self.shutdown.send(true);
        match self.task.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => log_safe("Pecron cloud MQTT stopped with an error", &error),
            Err(_) => eprintln!("pecron-addon: Pecron cloud MQTT task failed"),
        }
        let _ = self.event_task.await;
        let _ = self.guidance_task.await;
    }
}

struct AddonReportingWarmup {
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl AddonReportingWarmup {
    fn start(
        config: &AppConfig,
        client: Option<&Arc<Mutex<CloudClient>>>,
        mqtt: Option<&CloudMqttRuntime>,
        bound_devices: &[Device],
        availability: Arc<unofficial_pecron_api_rs::CloudAvailabilityCache>,
        renewal: Option<WarmupRenewalLease>,
    ) -> Option<Self> {
        if !matches!(
            config.transport,
            TransportMode::Automatic | TransportMode::CloudOnly
        ) || config.high_frequency_warmup_seconds == 0
            || bound_devices.is_empty()
        {
            return None;
        }
        let client = client?.clone();
        let handle = mqtt?.handle.clone();
        let control = Arc::new(
            CloudHighFrequencyReportingControl::new(client).with_mqtt_session(
                unofficial_pecron_api_rs::CloudMqttControlSession::new(Some(handle)),
            ),
        );
        let policy = HighFrequencyWarmupPolicy {
            duration: Duration::from_secs(config.high_frequency_warmup_seconds),
            ..HighFrequencyWarmupPolicy::default()
        };
        let devices = bound_devices.to_vec();
        let (stop, receiver) = watch::channel(false);
        let task = tokio::spawn(async move {
            match run_addon_reporting_warmup(
                policy,
                devices,
                availability,
                control,
                receiver,
                renewal,
            )
            .await
            {
                Ok(report) => {
                    if report.enabled_devices > 0
                        || report.enable_failures > 0
                        || report.restore_failures > 0
                    {
                        eprintln!(
                            "pecron-addon: reporting warm-up enabled {}, reset {}, enable failures {}, reset failures {}",
                            report.enabled_devices,
                            report.restored_devices,
                            report.enable_failures,
                            report.restore_failures
                        );
                    }
                }
                Err(error) => log_safe("Pecron reporting warm-up failed", &error),
            }
        });
        Some(Self { stop, task })
    }

    async fn finish(self) {
        self.stop.send_replace(true);
        let _ = self.task.await;
    }
}

async fn run_addon_reporting_warmup(
    policy: HighFrequencyWarmupPolicy,
    devices: Vec<Device>,
    availability: Arc<unofficial_pecron_api_rs::CloudAvailabilityCache>,
    control: Arc<dyn HighFrequencyReportingControl>,
    mut stop: watch::Receiver<bool>,
    renewal: Option<WarmupRenewalLease>,
) -> Result<HighFrequencyWarmupReport> {
    if !policy.enabled || policy.duration.is_zero() {
        return Ok(HighFrequencyWarmupReport::default());
    }
    let wait_for_mqtt = tokio::time::timeout(Duration::from_secs(3), async {
        while availability.mqtt_connected().await != Some(true) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    });
    let connected = tokio::select! {
        biased;
        _ = stop.wait_for(|stop| *stop) => false,
        result = wait_for_mqtt => result.is_ok(),
    };
    if !connected {
        return Ok(HighFrequencyWarmupReport::default());
    }
    let mut targets = Vec::with_capacity(devices.len());
    for device in devices {
        let online = availability
            .snapshot(&device.device_key)
            .await
            .and_then(|state| state.online);
        targets.push(HighFrequencyWarmupTarget {
            model: device.product_name.clone(),
            device,
            online,
        });
    }
    let mut session = HighFrequencyWarmupSession::start_coordinated(
        policy,
        targets,
        control,
        Some(stop.clone()),
        renewal,
    )
    .await?;
    if let Some(deadline) = session.deadline() {
        tokio::select! {
            _ = stop.wait_for(|stop| *stop) => {},
            _ = tokio::time::sleep_until(deadline) => {},
            _ = session.renewal_requested() => {},
        }
    }
    Ok(session.finish().await)
}

#[tokio::main]
async fn main() -> ExitCode {
    if install_shutdown_handlers().is_err() {
        eprintln!("pecron-addon: unable to install process shutdown handlers");
        return ExitCode::FAILURE;
    }
    if std::env::args().nth(1).as_deref() == Some("health") {
        return healthcheck();
    }
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!(
                "pecron-addon: startup or service failure ({})",
                error_class(&error)
            );
            ExitCode::FAILURE
        }
    }
}

fn healthcheck() -> ExitCode {
    let override_value = std::env::var("PECRON_ADDON_HEALTH_MAX_AGE_SECONDS").ok();
    let max_age_override = parse_health_age_override(override_value.as_deref());
    let now = unix_time_ms();
    if healthcheck_is_fresh(Path::new(HEALTH_PATH), now, max_age_override) {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn parse_health_age_override(value: Option<&str>) -> Option<Duration> {
    value
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|seconds| *seconds > 0)
        .map(Duration::from_secs)
}

fn healthcheck_is_fresh(path: &Path, now_unix_ms: u64, max_age_override: Option<Duration>) -> bool {
    AddonHealth::read_fresh_for_healthcheck(path, now_unix_ms, max_age_override).is_ok()
}

fn clear_previous_health(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(_) => Err(PecronError::InvalidInput(
            "previous health snapshot could not be cleared".into(),
        )),
    }
}

async fn run() -> Result<()> {
    clear_previous_health(Path::new(HEALTH_PATH))?;
    let options =
        Zeroizing::new(fs::read(OPTIONS_PATH).map_err(|_| {
            PecronError::InvalidInput("Supervisor options file is unavailable".into())
        })?);
    let addon = AddonOptions::parse_json_for_monitoring(&options, |error| {
        eprintln!("pecron-addon: skipping alert destination: {error}");
    })?;
    let private_config_path = addon.persist_private_config(Path::new(DATA_DIR))?;
    drop(addon);
    let config = ConfigStore::new(private_config_path).load()?;

    let mode = config.transport;
    let has_cloud_credentials = config.email.is_some() && config.password.is_some();
    let mut login_preference = CloudLoginPreference::default();
    let cloud = if mode_uses_cloud(mode) && has_cloud_credentials {
        match connect_cloud(&config, &mut login_preference).await {
            Ok(client) => Some(Arc::new(Mutex::new(client))),
            Err(error) if mode == TransportMode::Automatic => {
                log_safe(
                    "cloud login failed; automatic mode will try configured local sources",
                    &error,
                );
                None
            }
            Err(error) => return Err(error),
        }
    } else if matches!(
        mode,
        TransportMode::CloudOnly | TransportMode::RestOnly | TransportMode::MqttOnly
    ) {
        return Err(PecronError::InvalidInput(
            "the selected transport requires cloud credentials".into(),
        ));
    } else {
        None
    };

    let mut catalog_state =
        ControlCatalogStateStore::load(Path::new(CONTROL_CATALOG_STATE_PATH), &config.devices);
    let (mut selected, account_status) =
        prepare_devices_with_catalog_state(&config, cloud.as_ref(), &mut catalog_state).await?;
    let bound_devices = selected
        .iter()
        .filter(|selected| selected.account_bound)
        .map(|selected| selected.device.clone())
        .collect::<Vec<_>>();
    let pending_restore = unofficial_pecron_api_rs::restore::ManagedOutputRestore::configured(
        &config.restore_outputs,
        selected.iter().map(|entry| entry.device.device_key.clone()),
    )?;

    #[cfg(feature = "cloud-mqtt")]
    let mqtt_cache = {
        let cache = unofficial_pecron_api_rs::MqttStatusCache::default();
        Arc::new(match &pending_restore {
            Some(restore) => cache.with_output_restore(restore.events()),
            None => cache,
        })
    };
    #[cfg(not(feature = "cloud-mqtt"))]
    let mqtt_cache = ();

    #[cfg(feature = "cloud-mqtt")]
    mqtt_cache
        .cloud_availability()
        .set_poll_interval(config.poll_interval)
        .await;
    mqtt_cache
        .cloud_availability()
        .set_poll_interval_guidance_target(PollIntervalGuidanceTarget::HomeAssistantSupervisor)
        .await;
    let availability = mqtt_cache.cloud_availability();
    for device in &bound_devices {
        availability
            .record_rest_status(&device.device_key, account_status.online(device))
            .await;
    }

    let mut cloud_mqtt = if mode_uses_cloud_mqtt(mode) && !bound_devices.is_empty() {
        if let Some(client) = cloud.as_ref() {
            Some(
                start_cloud_mqtt(
                    client,
                    &selected,
                    None,
                    mqtt_cache.clone(),
                    None,
                    Duration::from_secs(config.mqtt_reconnect_interval),
                )
                .await?,
            )
        } else {
            None
        }
    } else {
        None
    };
    if mode == TransportMode::MqttOnly && cloud_mqtt.is_none() {
        return Err(PecronError::InvalidInput(
            "MQTT-only mode requires an authenticated, account-bound device".into(),
        ));
    }

    let wifi = if mode_uses_wifi(config.transport) {
        selected
            .iter()
            .filter(|selected| selected.configured.local_auth_key().is_some())
            .map(|selected| {
                (
                    selected.device.device_key.clone(),
                    WifiSessionCoordinator::new(selected.configured.lan_ip),
                )
            })
            .collect::<HashMap<_, _>>()
    } else {
        HashMap::new()
    };
    let mut local_sessions = AddonLocalSessions {
        wifi,
        ..Default::default()
    };
    let monitor = build_monitor(
        &config,
        &selected,
        &mut local_sessions,
        cloud.as_ref(),
        &mqtt_cache,
        #[cfg(feature = "cloud-mqtt")]
        cloud_mqtt.as_ref().map(|runtime| runtime.handle.clone()),
    )
    .await?;
    let data_devices = selected
        .iter()
        .map(|selected| selected.device.clone())
        .collect::<Vec<_>>();
    let mut control_routers = build_control_routers(
        &config,
        &selected,
        &local_sessions,
        cloud.as_ref(),
        cloud_mqtt.as_ref().map(|mqtt| mqtt.handle.clone()),
    )
    .await?;
    let managed_mqtt_cursor = cloud_mqtt.as_ref().map(|_| mqtt_cache.subscribe_ordered());
    let mut rule_runtime =
        build_addon_rule_runtime(&config, &selected, &control_routers, managed_mqtt_cursor)?;
    let (monitor, ready_restore) = match pending_restore {
        Some(restore) => {
            let monitor = monitor.with_output_restore(restore.events());
            let (executor, _) = addon_rule_targets(&selected, &control_routers)?;
            (monitor, Some((restore, executor)))
        }
        None => (monitor, None),
    };
    let monitor = Arc::new(monitor);

    let (command_sender, mut command_receiver) = mpsc::channel::<(String, String)>(128);
    let HaMqttService {
        bridge,
        client: ha_client,
        stop_replay,
        shutdown: ha_shutdown,
        task: bridge_task,
    } = HaMqttService::start(
        &config.home_assistant,
        "pecron_ha_addon",
        selected
            .iter()
            .map(|entry| (&entry.device, entry.tsl.as_slice())),
        command_sender,
    )?;

    if let Some(runtime) = rule_runtime.as_mut() {
        let (startup_telemetry, startup_outcomes) = runtime.drain_ordered_mqtt().await;
        report_rule_outcomes(startup_outcomes);
        let (now, local_time) = unofficial_pecron_api_rs::rules::managed_rule_clock();
        report_rule_outcomes(
            runtime
                .initialize_with_telemetry(&startup_telemetry, now, &local_time)
                .await,
        );
    }

    let (warmup_renewal, warmup_lease) = WarmupRenewal::coordinate();
    let reporting_warmup = AddonReportingWarmup::start(
        &config,
        cloud.as_ref(),
        cloud_mqtt.as_ref(),
        &bound_devices,
        mqtt_cache.cloud_availability(),
        Some(warmup_lease),
    );
    let mut renewal_handoffs = None;
    let mut renewal_client = cloud.clone();
    let mut token_renewal = if bound_devices.is_empty() {
        None
    } else {
        cloud.as_ref().and_then(|client| {
            let (renewal, handoffs) = start_addon_token_renewal(
                &config,
                client,
                &selected,
                None,
                cloud_mqtt.as_ref(),
                Some(warmup_renewal),
            )?;
            renewal_handoffs = Some(handoffs);
            Some(renewal)
        })
    };
    let mut cloud_recovery =
        if addon_cloud_recovery_eligible(mode, has_cloud_credentials, !bound_devices.is_empty()) {
            let config = config.clone();
            let local = selected.clone();
            let recovery_monitor = monitor.clone();
            let catalog_state = Mutex::new(catalog_state);
            Some(tokio::spawn(async move {
                let login_preference = Mutex::new(login_preference);
                let cooldown = Duration::from_secs(if config.cloud_retry_interval == 0 {
                    config.poll_interval
                } else {
                    config.cloud_retry_interval
                });
                retry_addon_cloud(cooldown, || {
                    probe_addon_cloud(
                        &config,
                        &local,
                        &catalog_state,
                        &recovery_monitor,
                        &login_preference,
                    )
                })
                .await
            }))
        } else {
            None
        };
    let mut refresh_discovery = None;

    let mut alerts = AlertManager::new(config.alerts.clone())?
        .with_cloud_routes(mqtt_cache.cloud_availability());
    let restore_runtime = ready_restore.map(|(restore, executor)| restore.start(executor));
    let (monitor_shutdown, monitor_receiver) = watch::channel(false);
    let (snapshot_sender, mut snapshot_receiver) = mpsc::channel(2);
    let active_monitor = monitor.clone();
    let mut monitor_task = tokio::spawn(async move {
        monitor
            .run_to_channel(monitor_receiver, snapshot_sender)
            .await
    });

    eprintln!(
        "pecron-addon: running with {} configured device(s); HA MQTT broker configured",
        data_devices.len()
    );
    let mut monitor_result = None;
    let shutdown_signal = wait_for_shutdown_signal();
    tokio::pin!(shutdown_signal);
    loop {
        tokio::select! {
            _ = &mut shutdown_signal => break,
            snapshot = snapshot_receiver.recv() => {
                let Some(snapshot) = snapshot else { break; };
                for warning in active_monitor.local_poll_warnings(&snapshot).await {
                    eprintln!("pecron-addon: {warning}");
                }
                record_health(&snapshot, config.poll_interval);
                deliver_alerts(&mut alerts, &snapshot).await;
                let (now, local_time) = unofficial_pecron_api_rs::rules::managed_rule_clock();
                report_rule_outcomes(
                    evaluate_addon_rule_snapshot(
                        &mut rule_runtime,
                        &snapshot,
                        now,
                        &local_time,
                    )
                    .await,
                );
                let publish_snapshot = async {
                    bridge.lock().await.publish_snapshot(&snapshot, &data_devices).await
                };
                tokio::select! {
                    _ = &mut shutdown_signal => break,
                    result = publish_snapshot => {
                        if let Err(error) = result {
                            log_safe("Home Assistant state publish failed", &error);
                        }
                    }
                }
                let unavailable = snapshot.devices.iter().filter(|device| {
                    !matches!(device.quality, unofficial_pecron_api_rs::MonitorQuality::Telemetry | unofficial_pecron_api_rs::MonitorQuality::Partial)
                }).count();
                eprintln!("pecron-addon: completed status cycle; devices={}, unavailable={unavailable}", snapshot.devices.len());
            }
            message = command_receiver.recv() => {
                let Some((topic, payload)) = message else { break; };
                tokio::select! {
                    _ = &mut shutdown_signal => break,
                    _ = execute_ha_command(&bridge, &control_routers, &selected, &topic, &payload) => {}
                }
            }
            recovered = async {
                if let Some(task) = cloud_recovery.as_mut() {
                    task.await
                } else {
                    std::future::pending().await
                }
            } => {
                cloud_recovery = None;
                match recovered {
                    Ok(recovered) => {
                        let client = recovered.client.clone();
                        let canonical = recovered.canonical.clone();
                        let (mqtt, discovery) = restore_addon_cloud(
                            recovered, AddonRecoveryTargets {
                                mode, monitor: &active_monitor, mqtt_cache: &mqtt_cache,
                                local_sessions: &mut local_sessions, selected: &mut selected,
                                control_routers: &mut control_routers, rule_runtime: &mut rule_runtime,
                                restore_runtime: restore_runtime.as_ref(),
                                bridge: &bridge, ha_client: &ha_client,
                            }, None, Duration::from_secs(config.mqtt_reconnect_interval),
                        ).await;
                        if let Some((renewal, handoffs)) = start_addon_token_renewal(&config, &client, &selected, Some(&canonical), mqtt.as_ref(), None) {
                            token_renewal = Some(renewal);
                            renewal_handoffs = Some(handoffs);
                            renewal_client = Some(client);
                        }
                        cloud_mqtt = mqtt;
                        refresh_discovery = discovery;
                    }
                    Err(_) => eprintln!("pecron-addon: Pecron cloud recovery task failed"),
                }
            }
            handoff = async {
                match renewal_handoffs.as_mut() {
                    Some(receiver) => receiver.recv().await,
                    None => std::future::pending().await,
                }
            } => {
                if let (Some(handoff), Some(client)) = (handoff, renewal_client.as_ref()) {
                    let apply = apply_addon_renewal_handoff(
                        &handoff, client, cloud_mqtt.as_ref().map(|mqtt| &mqtt.handle),
                        AddonRecoveryTargets {
                            mode, monitor: &active_monitor, mqtt_cache: &mqtt_cache,
                            local_sessions: &mut local_sessions, selected: &mut selected,
                            control_routers: &mut control_routers, rule_runtime: &mut rule_runtime,
                            restore_runtime: restore_runtime.as_ref(), bridge: &bridge, ha_client: &ha_client,
                        },
                    );
                    tokio::select! {
                        _ = &mut shutdown_signal => break,
                        result = apply => match result {
                            Ok(discovery) => {
                                cancel_addon_task(refresh_discovery.take()).await;
                                refresh_discovery = Some(discovery);
                                handoff.routes_installed();
                            }
                            Err(error) => log_safe("Pecron cloud renewal route update failed", &error),
                        },
                    }
                } else {
                    renewal_handoffs = None;
                }
            }
            joined = &mut monitor_task => {
                monitor_result = Some(joined);
                break;
            }
        }
    }

    let _ = monitor_shutdown.send(true);
    if let Some(warmup) = reporting_warmup {
        warmup.finish().await;
    }
    if let Some(restore) = restore_runtime {
        restore.stop().await;
    }
    cancel_addon_task(cloud_recovery).await;
    cancel_addon_task(refresh_discovery).await;
    if let Some(renewal) = token_renewal {
        renewal.stop().await;
    }
    let monitor_result = match monitor_result {
        Some(result) => result,
        None => monitor_task.await,
    };
    finish_addon_runtime(
        monitor_result,
        &bridge,
        stop_replay,
        ha_shutdown,
        bridge_task,
        cloud_mqtt,
    )
    .await
}

struct AddonRecoveryTargets<'a> {
    mode: TransportMode,
    monitor: &'a Monitor,
    mqtt_cache: &'a Arc<unofficial_pecron_api_rs::MqttStatusCache>,
    local_sessions: &'a mut AddonLocalSessions,
    selected: &'a mut Vec<SelectedDevice>,
    control_routers: &'a mut HashMap<String, Arc<ControlRouter>>,
    rule_runtime: &'a mut Option<ManagedRuleRuntime>,
    restore_runtime: Option<&'a unofficial_pecron_api_rs::restore::OutputRestoreRuntime>,
    bridge: &'a Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    ha_client: &'a AsyncClient,
}

async fn apply_addon_renewal_handoff(
    handoff: &unofficial_pecron_api_rs::CloudRenewalHandoff,
    client: &Arc<Mutex<CloudClient>>,
    mqtt: Option<&CloudMqttHandle>,
    targets: AddonRecoveryTargets<'_>,
) -> Result<tokio::task::JoinHandle<()>> {
    let AddonRecoveryTargets {
        mode,
        monitor,
        mqtt_cache,
        local_sessions,
        selected,
        control_routers,
        rule_runtime,
        restore_runtime,
        bridge,
        ha_client,
    } = targets;
    let rest = unofficial_pecron_api_rs::CloudRestControlSession::new(
        Some(client.clone()),
        handoff
            .devices
            .iter()
            .filter_map(|entry| entry.binding.clone())
            .collect(),
    );
    let mut next_selected = selected.clone();
    let mut next_routers = control_routers.clone();
    let mut discovery = Vec::new();
    for refreshed in &handoff.devices {
        let key = &refreshed.device.device_key;
        if !handoff.changed_keys.contains(key) {
            continue;
        }
        let entry = next_selected
            .iter_mut()
            .find(|entry| entry.device.device_key == *key)
            .ok_or_else(|| PecronError::DeviceNotFound(key.clone()))?;
        entry.account_bound = refreshed.binding.is_some();
        entry.tsl.clone_from(&refreshed.properties);
        let mut route_entry = entry.clone();
        if let Some(binding) = refreshed.binding.as_ref() {
            route_entry
                .device
                .product_key
                .clone_from(&binding.product_key);
        }
        let router =
            build_device_control_router(mode, &route_entry, local_sessions, &rest, mqtt).await?;
        next_routers.insert(key.clone(), router);
        discovery.push((refreshed.device.clone(), entry.tsl.clone()));
    }
    let rules = if rule_runtime.is_some() || restore_runtime.is_some() {
        Some(addon_rule_targets(&next_selected, &next_routers)?)
    } else {
        None
    };

    let mut route_floors = Vec::new();
    let availability = mqtt_cache.cloud_availability();
    for refreshed in &handoff.devices {
        let key = &refreshed.device.device_key;
        if !handoff.changed_keys.contains(key) {
            availability
                .record_rest_status(key, handoff.account_online(refreshed))
                .await;
            continue;
        }
        route_floors.push((key.clone(), mqtt_cache.invalidate_device_route(key).await));
        let mut sources: Vec<Arc<dyn unofficial_pecron_api_rs::StatusSource>> = Vec::new();
        if let Some(binding) = refreshed.binding.as_ref() {
            if mode_uses_rest(mode) {
                sources.push(Arc::new(CloudRestStatusSource::new(
                    client.clone(),
                    binding.clone(),
                    unofficial_pecron_api_rs::CloudRetryPolicy::default(),
                )));
            }
            if let Some(handle) = mqtt {
                sources.push(Arc::new(
                    unofficial_pecron_api_rs::CloudMqttStatusSource::new(
                        mqtt_cache,
                        handle.clone(),
                    ),
                ));
            }
        }
        monitor
            .replace_cloud_sources(key, refreshed.properties.clone(), sources)
            .await?;
        availability
            .record_rest_status(key, handoff.account_online(refreshed))
            .await;
    }
    if let Some((executor, devices)) = rules {
        if let Some(restore) = restore_runtime {
            restore.replace_executor(executor.clone());
        }
        if let Some(runtime) = rule_runtime {
            let tsl = next_selected
                .iter()
                .map(|entry| (entry.device.device_key.clone(), entry.tsl.clone()))
                .collect();
            runtime.replace_control_routing(executor, devices, tsl);
            for (key, floor) in &route_floors {
                runtime.invalidate_cloud_route(key, *floor);
            }
        }
    }
    *selected = next_selected;
    *control_routers = next_routers;
    {
        let mut bridge = bridge.lock().await;
        for (key, floor) in route_floors {
            bridge.invalidate_cloud_route(&key, floor);
        }
        for (device, tsl) in &discovery {
            bridge.register_device(device, tsl)?;
        }
    }
    let bridge = bridge.clone();
    let ha_client = ha_client.clone();
    Ok(tokio::spawn(async move {
        refresh_recovered_discovery(&bridge, &ha_client, discovery).await;
    }))
}

async fn restore_addon_cloud(
    recovery: AddonCloudRecovery,
    targets: AddonRecoveryTargets<'_>,
    connector: Option<Arc<dyn unofficial_pecron_api_rs::MqttConnector>>,
    broker_rejection_delay: Duration,
) -> (
    Option<CloudMqttRuntime>,
    Option<tokio::task::JoinHandle<()>>,
) {
    let AddonCloudRecovery {
        client,
        selected: recovered_devices,
        canonical,
        account_status,
        mut local_routes,
    } = recovery;
    let AddonRecoveryTargets {
        mode,
        monitor,
        mqtt_cache,
        local_sessions,
        selected,
        control_routers,
        rule_runtime,
        restore_runtime,
        bridge,
        ha_client,
    } = targets;
    for entry in recovered_devices.iter().filter(|entry| entry.account_bound) {
        mqtt_cache
            .cloud_availability()
            .record_rest_status(
                &entry.device.device_key,
                account_status.online(&entry.device),
            )
            .await;
    }
    let next_mqtt = start_cloud_mqtt(
        &client,
        &recovered_devices,
        Some(&canonical),
        mqtt_cache.clone(),
        connector,
        broker_rejection_delay,
    )
    .await
    .map_err(|error| log_safe("Pecron MQTT setup after recovery failed", &error))
    .ok();
    let mqtt_handle = next_mqtt.as_ref().map(|mqtt| mqtt.handle.clone());
    let restored_rest = unofficial_pecron_api_rs::CloudRestControlSession::new(
        Some(client.clone()),
        canonical.values().cloned().collect(),
    );
    let mut discovered = Vec::new();
    for entry in recovered_devices.iter().filter(|entry| entry.account_bound) {
        let key = &entry.device.device_key;
        if let Err(error) = attach_addon_recovered_status(
            monitor,
            &client,
            mqtt_cache,
            mqtt_handle.as_ref(),
            entry,
            &canonical[key],
        )
        .await
        {
            log_safe("Pecron cloud status recovery failed", &error);
            continue;
        }
        if let Some((routes, monitored)) = local_routes.remove(key).zip(
            monitor
                .devices()
                .iter()
                .find(|entry| entry.device.device_key == *key),
        ) {
            routes.attach(monitored, local_sessions).await;
        }
        let Some(current) = selected
            .iter_mut()
            .find(|current| current.device.device_key == *key)
        else {
            continue;
        };
        // Keep the existing Home Assistant entity identity
        // while updating the verified Pecron route.
        discovered.push((current.device.clone(), entry.tsl.clone()));
        *current = entry.clone();
        let router = match build_device_control_router(
            mode,
            entry,
            local_sessions,
            &restored_rest,
            mqtt_handle.as_ref(),
        )
        .await
        {
            Ok(router) => router,
            Err(error) => {
                log_safe("Pecron controls could not be restored safely", &error);
                Arc::new(ControlRouter::new(Vec::new()))
            }
        };
        control_routers.insert(key.clone(), router);
    }
    if rule_runtime.is_some() || restore_runtime.is_some() {
        match addon_rule_targets(selected, control_routers) {
            Ok((executor, devices)) => {
                if let Some(restore) = restore_runtime {
                    restore.replace_executor(executor.clone());
                }
                if let Some(runtime) = rule_runtime.as_mut() {
                    let tsl = selected
                        .iter()
                        .map(|entry| (entry.device.device_key.clone(), entry.tsl.clone()))
                        .collect();
                    let mqtt_cursor = next_mqtt.as_ref().map(|_| mqtt_cache.subscribe_ordered());
                    runtime.replace_routing(executor, devices, tsl, mqtt_cursor);
                }
            }
            Err(error) => {
                log_safe("Pecron rule routes could not be restored safely", &error);
                *rule_runtime = None;
            }
        }
    }
    if discovered.is_empty() {
        return (next_mqtt, None);
    }
    {
        let mut bridge = bridge.lock().await;
        for (device, tsl) in &discovered {
            if let Err(error) = bridge.register_device(device, tsl) {
                log_safe(
                    "Home Assistant recovered catalog could not be registered",
                    &error,
                );
            }
        }
    }
    let bridge = bridge.clone();
    let client = ha_client.clone();
    let discovery = tokio::spawn(async move {
        refresh_recovered_discovery(&bridge, &client, discovered).await;
    });
    (next_mqtt, Some(discovery))
}

async fn finish_addon_runtime(
    monitor_result: std::result::Result<Result<()>, tokio::task::JoinError>,
    bridge: &Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    stop_replay: watch::Sender<bool>,
    ha_shutdown: watch::Sender<bool>,
    bridge_task: tokio::task::JoinHandle<()>,
    cloud_mqtt: Option<CloudMqttRuntime>,
) -> Result<()> {
    stop_ha_mqtt(bridge, stop_replay, ha_shutdown, bridge_task).await;
    if let Some(mqtt) = cloud_mqtt {
        mqtt.stop().await;
    }
    monitor_result.map_err(|_| PecronError::Transport("monitor task failed".into()))?
}

async fn connect_cloud(
    config: &AppConfig,
    preference: &mut CloudLoginPreference,
) -> Result<CloudClient> {
    let email = config
        .email
        .as_deref()
        .ok_or_else(|| PecronError::InvalidInput("Pecron cloud email is required".into()))?;
    let password = config
        .password
        .as_ref()
        .ok_or_else(|| PecronError::InvalidInput("Pecron cloud password is required".into()))?;
    let mut client = CloudClient::new(config.region.into())?;
    client.set_login_preference(*preference);
    client.login(email, password.expose_secret()).await?;
    *preference = client.login_preference();
    Ok(client)
}

async fn cancel_addon_task<T>(task: Option<tokio::task::JoinHandle<T>>) {
    if let Some(task) = task {
        task.abort();
        let _ = task.await;
    }
}

fn start_addon_token_renewal(
    config: &AppConfig,
    client: &Arc<Mutex<CloudClient>>,
    selected: &[SelectedDevice],
    canonical: Option<&HashMap<String, Device>>,
    mqtt: Option<&CloudMqttRuntime>,
    warmup: Option<WarmupRenewal>,
) -> Option<(
    unofficial_pecron_api_rs::CloudSessionRenewal,
    mpsc::Receiver<unofficial_pecron_api_rs::CloudRenewalHandoff>,
)> {
    let devices = selected
        .iter()
        .map(|entry| unofficial_pecron_api_rs::CloudRenewalDevice {
            device: entry.device.clone(),
            binding: if entry.account_bound {
                canonical
                    .and_then(|map| map.get(&entry.device.device_key))
                    .cloned()
                    .or_else(|| Some(entry.device.clone()))
            } else {
                None
            },
            properties: entry.tsl.clone(),
        })
        .collect();
    Some(
        unofficial_pecron_api_rs::CloudSessionRenewal::start_managed_with_warmup(
            client.clone(),
            config.email.clone()?,
            config.password.clone()?,
            devices,
            warmup,
            mqtt.map(|mqtt| mqtt.handle.clone()),
        ),
    )
}

fn addon_cloud_recovery_eligible(
    mode: TransportMode,
    has_credentials: bool,
    has_cloud_binding: bool,
) -> bool {
    mode == TransportMode::Automatic && has_credentials && !has_cloud_binding
}

async fn retry_addon_cloud<T, F, Fut>(cooldown: Duration, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut attempt = tokio::time::Instant::now();
    loop {
        let Some(next) = attempt.checked_add(cooldown) else {
            return std::future::pending().await;
        };
        tokio::time::sleep_until(next).await;
        attempt = tokio::time::Instant::now();
        match probe().await {
            Ok(recovered) => return recovered,
            Err(error) => log_safe("Pecron cloud recovery probe failed", &error),
        }
    }
}

async fn probe_addon_cloud(
    config: &AppConfig,
    local: &[SelectedDevice],
    catalog_state: &Mutex<ControlCatalogStateStore>,
    monitor: &Monitor,
    login_preference: &Mutex<CloudLoginPreference>,
) -> Result<AddonCloudRecovery> {
    let client = {
        let mut preference = login_preference.lock().await;
        connect_cloud(config, &mut preference).await?
    };
    let mut recovered = resolve_addon_cloud_recovery(client, local, catalog_state).await?;
    prepare_addon_local_recovery(&mut recovered, monitor, config.transport).await;
    Ok(recovered)
}

async fn prepare_addon_local_recovery(
    recovery: &mut AddonCloudRecovery,
    monitor: &Monitor,
    mode: TransportMode,
) {
    for entry in recovery
        .selected
        .iter_mut()
        .filter(|entry| entry.account_bound)
    {
        let key = &entry.device.device_key;
        let Some(monitored) = monitor
            .devices()
            .iter()
            .find(|device| device.device.device_key == *key)
        else {
            continue;
        };
        let coordinator = &monitored.coordinator;
        let wifi = mode_uses_wifi(mode)
            && entry.configured.lan_ip.is_some()
            && !coordinator
                .has_status_source(unofficial_pecron_api_rs::TransportKind::Wifi)
                .await;
        let ble = cfg!(feature = "ble")
            && mode_uses_ble(mode)
            && entry.configured.uses_ble()
            && !coordinator
                .has_status_source(unofficial_pecron_api_rs::TransportKind::Ble)
                .await;
        if !wifi && !ble {
            continue;
        }
        let client = recovery.client.lock().await;
        let read_key = entry
            .configured
            .fetch_missing_local_auth_key(&client, &recovery.canonical[key])
            .await;
        drop(client);
        if let Err(error) = read_key {
            log_safe(
                "Pecron local auth key could not be read after cloud recovery",
                &error,
            );
            continue;
        }
        let model = entry
            .configured
            .recovered_local_model(&entry.device, &monitored.model);
        let mut routes = RecoveredAddonLocalRoutes {
            model: model.to_owned(),
            ..Default::default()
        };
        if wifi {
            let session = WifiSessionCoordinator::new(entry.configured.lan_ip);
            match addon_wifi_status_source(entry, model, coordinator.status_tsl(), session.clone())
            {
                Ok(Some(source)) => routes.wifi = Some((source, session)),
                Ok(None) => {}
                Err(error) => log_safe(
                    "Pecron Wi-Fi source is unavailable after cloud recovery",
                    &error,
                ),
            }
        }
        #[cfg(feature = "ble")]
        if ble {
            match addon_ble_status_source(entry, coordinator.status_tsl()).await {
                Ok(route) => routes.ble = route,
                Err(error) => log_safe(
                    "Pecron BLE source is unavailable after cloud recovery",
                    &error,
                ),
            }
        }
        recovery.local_routes.insert(key.clone(), routes);
    }
}

async fn resolve_addon_cloud_recovery(
    cloud: CloudClient,
    local: &[SelectedDevice],
    catalog_state: &Mutex<ControlCatalogStateStore>,
) -> Result<AddonCloudRecovery> {
    let candidates = local
        .iter()
        .map(|entry| entry.device.clone())
        .collect::<Vec<_>>();
    let (bindings, account_status) = cloud
        .resolve_configured_device_bindings_with_status(&candidates)
        .await?;
    if !bindings.iter().any(Option::is_some) {
        return Err(PecronError::DeviceNotFound(
            "cloud recovery resolved no configured account devices".into(),
        ));
    }
    let mut selected = local.to_vec();
    let mut canonical = HashMap::new();
    for (entry, binding) in selected.iter_mut().zip(bindings) {
        let Some(wire_device) = binding else {
            entry.account_bound = false;
            continue;
        };
        let key = entry.device.device_key.clone();
        let same_product = wire_device.product_key == entry.device.product_key;
        let live = cloud.get_product_tsl_catalog(&wire_device).await.ok();
        // The durable key is the configured product and device. A
        // corrected account product only supplies its catalog to this run.
        let cached = if same_product {
            let mut catalog_state = catalog_state.lock().await;
            let cached =
                catalog_state.cached_catalog(&entry.configured, cached_tsl(&entry.configured));
            if let Some(catalog) = live.as_ref() {
                catalog_state.observe_live_catalog(
                    &entry.configured,
                    catalog.is_complete(),
                    catalog.properties(),
                    cached.as_deref(),
                );
            }
            if let Err(error) = catalog_state.save() {
                log_safe(
                    "Pecron recovered control catalog could not be persisted",
                    &error,
                );
            }
            cached
        } else {
            None
        };
        entry.tsl = select_control_tsl_catalog(live, cached);
        entry.device = wire_device.clone();
        entry.device.device_key.clone_from(&key);
        entry.account_bound = true;
        canonical.insert(key, wire_device);
    }
    Ok(AddonCloudRecovery {
        client: Arc::new(Mutex::new(cloud)),
        selected,
        canonical,
        account_status,
        local_routes: HashMap::new(),
    })
}

async fn attach_addon_recovered_status(
    monitor: &Monitor,
    client: &Arc<Mutex<CloudClient>>,
    cache: &Arc<unofficial_pecron_api_rs::MqttStatusCache>,
    mqtt: Option<&CloudMqttHandle>,
    entry: &SelectedDevice,
    wire_device: &Device,
) -> Result<()> {
    let mut sources: Vec<Arc<dyn unofficial_pecron_api_rs::StatusSource>> =
        vec![Arc::new(CloudRestStatusSource::new(
            client.clone(),
            wire_device.clone(),
            unofficial_pecron_api_rs::CloudRetryPolicy::default(),
        ))];
    if let Some(handle) = mqtt {
        sources.push(Arc::new(
            unofficial_pecron_api_rs::CloudMqttStatusSource::new(cache, handle.clone()),
        ));
    }
    let key = &entry.device.device_key;
    monitor
        .attach_recovered_cloud(key, entry.tsl.clone(), sources)
        .await?;
    Ok(())
}

#[cfg(test)]
async fn prepare_devices(
    config: &AppConfig,
    cloud: Option<&Arc<Mutex<CloudClient>>>,
) -> Result<Vec<SelectedDevice>> {
    let path = std::env::temp_dir().join(format!(
        "pecron-addon-prepare-devices-{}-{}.json",
        std::process::id(),
        CONTROL_CATALOG_TEMP_ID.fetch_add(1, Ordering::Relaxed)
    ));
    let mut catalog_state = ControlCatalogStateStore {
        path: path.clone(),
        known_devices: Vec::new(),
        entries: Vec::new(),
        dirty: false,
    };
    let result = prepare_devices_with_catalog_state(config, cloud, &mut catalog_state).await;
    let _ = fs::remove_file(path);
    result.map(|(selected, _)| selected)
}

async fn prepare_devices_with_catalog_state(
    config: &AppConfig,
    cloud: Option<&Arc<Mutex<CloudClient>>>,
    catalog_state: &mut ControlCatalogStateStore,
) -> Result<(Vec<SelectedDevice>, AccountDeviceSnapshot)> {
    let candidates: Vec<_> = config.devices.iter().map(config_device_as_device).collect();
    let (bound_devices, account_status) = if let Some(client) = cloud {
        match client
            .lock()
            .await
            .resolve_configured_device_bindings_with_status(&candidates)
            .await
        {
            Ok(devices) => devices,
            Err(error) if config.transport == TransportMode::Automatic => {
                log_safe(
                    "cloud device lookup is unavailable; automatic mode will try local sources",
                    &error,
                );
                (
                    vec![None; candidates.len()],
                    AccountDeviceSnapshot::default(),
                )
            }
            Err(error) => return Err(error),
        }
    } else {
        (
            vec![None; candidates.len()],
            AccountDeviceSnapshot::default(),
        )
    };
    let mut selected = Vec::with_capacity(config.devices.len());
    for ((configured, candidate), bound) in config.devices.iter().zip(candidates).zip(bound_devices)
    {
        let account_bound = bound.is_some();
        if matches!(
            config.transport,
            TransportMode::CloudOnly | TransportMode::RestOnly | TransportMode::MqttOnly
        ) && !account_bound
        {
            return Err(PecronError::DeviceNotFound(format!(
                "configured device {} is not bound to this Pecron account",
                configured.device_key
            )));
        }
        let device = bound.unwrap_or(candidate);
        let mut managed_config = configured.clone();
        let live_tsl = if let (Some(client), true) = (cloud, account_bound) {
            let client = client.lock().await;
            if config.transport == TransportMode::Automatic
                && (configured.lan_ip.is_some() || cfg!(feature = "ble") && configured.uses_ble())
                && managed_config
                    .fetch_missing_local_auth_key(&client, &device)
                    .await
                    .is_err()
            {
                eprintln!(
                    "pecron-addon: could not read a local auth key for {}; continuing with configured cloud sources",
                    device.device_key
                );
            }
            match client.get_product_tsl_catalog(&device).await {
                Ok(catalog) => Some(catalog),
                Err(error) => {
                    log_safe(
                        "product TSL read failed; using cached or default control metadata",
                        &error,
                    );
                    None
                }
            }
        } else {
            None
        };
        let same_product = device.product_key == configured.product_key;
        let cached = if same_product {
            let cached = catalog_state.cached_catalog(configured, cached_tsl(configured));
            if let Some(catalog) = live_tsl.as_ref() {
                catalog_state.observe_live_catalog(
                    configured,
                    catalog.is_complete(),
                    catalog.properties(),
                    cached.as_deref(),
                );
            }
            cached
        } else {
            // A catalog validated for the corrected product cannot be read
            // from or written to the durable entry for the configured key.
            None
        };
        let used_default_fallback = same_product && live_tsl.is_none() && cached.is_none();
        let tsl = select_control_tsl_catalog(live_tsl, cached);
        if used_default_fallback && is_default_control_tsl(&tsl) {
            catalog_state.observe_default_fallback(configured);
        }
        // Persist each device's response before preparing the next one, so a
        // later startup error cannot erase an earlier fail-closed decision.
        catalog_state.save()?;
        selected.push(SelectedDevice {
            device,
            configured: managed_config,
            account_bound,
            tsl,
        });
    }
    if selected.is_empty() {
        return Err(PecronError::InvalidInput(
            "no Pecron devices are configured".into(),
        ));
    }
    Ok((selected, account_status))
}

fn cached_tsl(configured: &ConfigDevice) -> Option<Vec<unofficial_pecron_api_rs::TslProperty>> {
    if configured.tsl_cache_is_default == Some(true) {
        return None;
    }
    if configured.tsl_cache_authoritative {
        return Some(
            configured
                .tsl_cache
                .as_deref()
                .unwrap_or_default()
                .iter()
                .filter_map(|value| {
                    serde_json::from_value::<unofficial_pecron_api_rs::TslProperty>(value.clone())
                        .ok()
                })
                .collect(),
        );
    }
    let cache = configured.tsl_cache.as_ref()?;
    // An empty raw cache has no metadata; `Some(empty)` after this mapping is
    // reserved for a nonempty malformed cache and must fail closed.
    if cache.is_empty() {
        return None;
    }
    let properties = cache
        .iter()
        .filter_map(|value| serde_json::from_value(value.clone()).ok())
        .collect::<Vec<_>>();
    if configured.tsl_cache_is_default.is_none() && is_default_control_tsl(&properties) {
        return None;
    }
    Some(properties)
}

fn config_device_as_device(configured: &ConfigDevice) -> Device {
    Device {
        device_name: if configured.name.trim().is_empty() {
            configured.device_key.clone()
        } else {
            configured.name.clone()
        },
        product_key: configured.product_key.clone(),
        device_key: configured.device_key.clone(),
        product_name: configured
            .product_name
            .clone()
            .or_else(|| configured.model.clone())
            .unwrap_or_default(),
        ..Device::default()
    }
}

#[derive(Default)]
struct AddonLocalSessions {
    wifi: HashMap<String, WifiSessionCoordinator>,
    #[cfg(feature = "ble")]
    ble: HashMap<String, unofficial_pecron_api_rs::transport::ble::BleDeviceSession>,
}

fn addon_wifi_status_source(
    selected: &SelectedDevice,
    model: &str,
    status_tsl: unofficial_pecron_api_rs::transport::selection::StatusTsl,
    session: WifiSessionCoordinator,
) -> Result<Option<Arc<dyn StatusSource>>> {
    let (Some(ip), Some(key)) = (
        selected.configured.lan_ip,
        selected.configured.local_auth_key(),
    ) else {
        return Ok(None);
    };
    Ok(Some(Arc::new(
        WifiTcpStatusSource::for_model(ip.to_string(), key.expose_secret(), model)?
            .with_product_key(&selected.device.product_key)
            .with_status_tsl(status_tsl)
            .with_session_coordinator(session),
    )))
}

#[cfg(feature = "ble")]
async fn addon_ble_status_source(
    selected: &SelectedDevice,
    status_tsl: unofficial_pecron_api_rs::transport::selection::StatusTsl,
) -> Result<Option<AddonBleRoute>> {
    let Some(key) = selected.configured.local_auth_key() else {
        return Ok(None);
    };
    let transport = unofficial_pecron_api_rs::transport::ble::BleTransport::new(
        key.expose_secret(),
        selected.configured.ble_address.clone(),
        Some(selected.device.device_key.clone()),
    )
    .await?;
    let session = unofficial_pecron_api_rs::transport::ble::BleDeviceSession::new(transport);
    Ok(Some((
        Arc::new(BleStatusSource::for_session(session.clone(), status_tsl)),
        session,
    )))
}

async fn build_monitor(
    config: &AppConfig,
    selected: &[SelectedDevice],
    local_sessions: &mut AddonLocalSessions,
    cloud: Option<&Arc<Mutex<CloudClient>>>,
    mqtt_cache: &Arc<unofficial_pecron_api_rs::MqttStatusCache>,
    #[cfg(feature = "cloud-mqtt")] mqtt_handle: Option<CloudMqttHandle>,
) -> Result<Monitor> {
    let mode = config.transport;
    let poll_interval = Duration::from_secs(config.poll_interval);
    let transport_policy = TransportPolicy::new(mode, poll_interval)?;
    let monitor_policy = MonitorPolicy::new(poll_interval, mode)?;
    let mut monitor_devices = Vec::with_capacity(selected.len());
    for selected in selected {
        let status_tsl =
            unofficial_pecron_api_rs::transport::selection::StatusTsl::new(selected.tsl.clone());
        let model = selected
            .configured
            .model
            .as_deref()
            .or(selected.configured.product_name.as_deref())
            .unwrap_or(&selected.device.product_name)
            .to_owned();
        let mut sources: Vec<Arc<dyn unofficial_pecron_api_rs::StatusSource>> = Vec::new();
        if mode_uses_wifi(mode) {
            let session = local_sessions
                .wifi
                .get(&selected.device.device_key)
                .cloned()
                .unwrap_or_else(|| WifiSessionCoordinator::new(selected.configured.lan_ip));
            sources.extend(addon_wifi_status_source(
                selected,
                &model,
                status_tsl.clone(),
                session,
            )?);
        }
        #[cfg(feature = "ble")]
        if mode_uses_ble(mode) && selected.configured.uses_ble() {
            match addon_ble_status_source(selected, status_tsl.clone()).await {
                Ok(Some((source, session))) => {
                    sources.push(source);
                    local_sessions
                        .ble
                        .insert(selected.device.device_key.clone(), session);
                }
                Ok(None) => {}
                Err(error) if mode == TransportMode::BleOnly => return Err(error),
                Err(error) => log_safe("BLE source is unavailable", &error),
            }
        }
        #[cfg(feature = "cloud-mqtt")]
        if mode_uses_cloud_mqtt(mode) && selected.account_bound {
            // Give this device coordinator its own incremental cursor so an
            // older event is not re-observed as a fresh packet every cycle.
            if let Some(handle) = mqtt_handle.as_ref() {
                let subscription: Arc<dyn unofficial_pecron_api_rs::StatusSource> =
                    Arc::new(unofficial_pecron_api_rs::CloudMqttStatusSource::new(
                        mqtt_cache,
                        handle.clone(),
                    ));
                sources.push(subscription);
            }
        }
        if mode_uses_rest(mode) && selected.account_bound {
            if let Some(client) = cloud {
                sources.push(Arc::new(CloudRestStatusSource::new(
                    client.clone(),
                    selected.device.clone(),
                    unofficial_pecron_api_rs::CloudRetryPolicy::default(),
                )));
            }
        }
        if sources.is_empty() {
            return Err(PecronError::InvalidInput(format!(
                "no configured status source is available for device {}",
                selected.device.device_key
            )));
        }
        let coordinator = Arc::new(
            TransportCoordinator::new(transport_policy.clone(), model.clone(), sources)?
                .with_status_tsl(status_tsl)
                .with_cloud_availability(mqtt_cache.cloud_availability()),
        );
        monitor_devices
            .push(MonitorDevice::new(selected.device.clone(), coordinator).with_model(model));
    }
    Monitor::new(monitor_policy, monitor_devices)
}

async fn build_control_routers(
    config: &AppConfig,
    selected: &[SelectedDevice],
    local_sessions: &AddonLocalSessions,
    cloud: Option<&Arc<Mutex<CloudClient>>>,
    mqtt_handle: Option<CloudMqttHandle>,
) -> Result<HashMap<String, Arc<ControlRouter>>> {
    let cloud_control = addon_rest_control_session(selected, cloud);
    let mut routers = HashMap::new();
    for entry in selected {
        let router = build_device_control_router(
            config.transport,
            entry,
            local_sessions,
            &cloud_control,
            mqtt_handle.as_ref(),
        )
        .await?;
        routers.insert(entry.device.device_key.clone(), router);
    }
    Ok(routers)
}

fn addon_rest_control_session(
    selected: &[SelectedDevice],
    cloud: Option<&Arc<Mutex<CloudClient>>>,
) -> unofficial_pecron_api_rs::CloudRestControlSession {
    unofficial_pecron_api_rs::CloudRestControlSession::new(
        cloud.cloned(),
        selected
            .iter()
            .filter(|entry| entry.account_bound)
            .map(|entry| entry.device.clone())
            .collect(),
    )
}

async fn build_device_control_router(
    mode: TransportMode,
    selected: &SelectedDevice,
    local_sessions: &AddonLocalSessions,
    cloud_control: &unofficial_pecron_api_rs::CloudRestControlSession,
    mqtt_handle: Option<&CloudMqttHandle>,
) -> Result<Arc<ControlRouter>> {
    let mappings = control_datapoints_for_tsl(
        &selected.tsl,
        selected
            .configured
            .controls_for_product(&selected.device.product_key),
    )?;
    let mut backends: Vec<Arc<dyn ControlBackend>> = Vec::new();
    if mode_uses_wifi(mode) {
        if let (Some(ip), Some(key)) = (
            selected.configured.lan_ip,
            selected.configured.local_auth_key(),
        ) {
            let transport = unofficial_pecron_api_rs::transport::tcp::LocalTcpTransport::new(
                ip.to_string(),
                key.expose_secret(),
            )?;
            backends.push(Arc::new(WifiControlBackend::new_with_session(
                &selected.device,
                transport,
                mappings.clone(),
                local_sessions
                    .wifi
                    .get(&selected.device.device_key)
                    .cloned()
                    .unwrap_or_else(|| WifiSessionCoordinator::new(Some(ip))),
            )?));
        }
    }
    #[cfg(feature = "ble")]
    if let Some(session) = local_sessions
        .ble
        .get(&selected.device.device_key)
        .filter(|_| mode_uses_ble(mode) && selected.configured.uses_ble())
    {
        backends.push(Arc::new(BleControlBackend::for_session(
            &selected.device,
            session.clone(),
            Some(mappings.clone()),
        )?));
    }
    #[cfg(feature = "cloud-mqtt")]
    if mode_uses_cloud_mqtt(mode) && selected.account_bound {
        if let Some(handle) = mqtt_handle {
            backends.push(Arc::new(
                unofficial_pecron_api_rs::CloudMqttControlBackend::new_for_device_session(
                    unofficial_pecron_api_rs::CloudMqttControlSession::new(Some(handle.clone())),
                    &selected.device,
                    mappings.clone(),
                )?,
            ));
        }
    }
    if mode_uses_rest(mode) && selected.account_bound {
        backends.push(Arc::new(CloudRestControlBackend::new_for_session(
            cloud_control.clone(),
        )));
    }
    Ok(Arc::new(ControlRouter::new(backends)))
}

fn build_addon_rule_runtime(
    config: &AppConfig,
    selected: &[SelectedDevice],
    routers: &HashMap<String, Arc<ControlRouter>>,
    managed_mqtt_cursor: Option<unofficial_pecron_api_rs::MqttOrderedSubscription>,
) -> Result<Option<ManagedRuleRuntime>> {
    if config.rules.is_empty() {
        return Ok(None);
    }
    let (executor, rule_devices) = addon_rule_targets(selected, routers)?;
    let runtime = ManagedRuleRuntime::from_config(config, executor, rule_devices)?;
    Ok(runtime.map(|runtime| {
        let runtime = selected.iter().fold(runtime, |runtime, selected| {
            runtime.with_device_tsl(selected.device.device_key.clone(), selected.tsl.clone())
        });
        match managed_mqtt_cursor {
            Some(cursor) => runtime.with_ordered_mqtt_cursor(cursor),
            None => runtime,
        }
    }))
}

fn addon_rule_targets(
    selected: &[SelectedDevice],
    routers: &HashMap<String, Arc<ControlRouter>>,
) -> Result<(Arc<RoutedRuleExecutor>, Vec<RuleDevice>)> {
    let mut executor = RoutedRuleExecutor::new_for_devices().with_command_executor(Arc::new(
        ProcessRuleCommandExecutor::default().with_output_reporter(|output| {
            let mut log = std::io::stderr().lock();
            if let Some(stdout) = output.stdout {
                let _ = writeln!(log, "pecron-addon: rule command stdout: {stdout}");
            }
            if let Some(stderr) = output.stderr {
                let _ = writeln!(log, "pecron-addon: warning: rule command stderr: {stderr}");
            }
        }),
    ));
    let mut rule_devices = Vec::with_capacity(selected.len());
    for selected in selected {
        let controls = selected
            .tsl
            .iter()
            .filter(|property| property.writable)
            .map(|property| property.code.clone())
            .collect::<Vec<_>>();
        let router = routers
            .get(&selected.device.device_key)
            .cloned()
            .ok_or_else(|| {
                PecronError::InvalidInput(format!(
                    "no control router exists for configured device {}",
                    selected.device.device_key
                ))
            })?;
        executor.register_device_with_router(selected.device.clone(), selected.tsl.clone(), router);
        rule_devices.push(RuleDevice::new(
            selected.device.device_key.clone(),
            controls,
        ));
    }
    Ok((Arc::new(executor), rule_devices))
}

async fn evaluate_addon_rule_snapshot(
    runtime: &mut Option<ManagedRuleRuntime>,
    snapshot: &MonitorSnapshot,
    now: f64,
    local_time: &str,
) -> Vec<RuleExecution> {
    match runtime.as_mut() {
        Some(runtime) => {
            runtime
                .observe_snapshot_with_ordered_mqtt(snapshot, now, local_time)
                .await
        }
        None => Vec::new(),
    }
}

fn report_rule_outcomes(outcomes: Vec<RuleExecution>) {
    for outcome in outcomes {
        if let Some(error) = outcome.error {
            eprintln!(
                "pecron-addon: rule '{}' failed for device {}: {error}",
                outcome.rule_name, outcome.target_device_key
            );
        }
    }
}

async fn start_cloud_mqtt(
    client: &Arc<Mutex<CloudClient>>,
    selected: &[SelectedDevice],
    canonical: Option<&HashMap<String, Device>>,
    cache: Arc<unofficial_pecron_api_rs::MqttStatusCache>,
    connector: Option<Arc<dyn unofficial_pecron_api_rs::MqttConnector>>,
    broker_rejection_delay: Duration,
) -> Result<CloudMqttRuntime> {
    let (region, tokens) = {
        let client = client.lock().await;
        let tokens = client
            .tokens()
            .cloned()
            .ok_or_else(|| PecronError::Authentication {
                message: "Pecron cloud MQTT requires an authenticated account".into(),
                code: None,
            })?;
        (client.region(), tokens)
    };
    let devices = selected
        .iter()
        .filter(|entry| entry.account_bound)
        .map(|entry| {
            let key = &entry.device.device_key;
            let wire_device = canonical
                .and_then(|devices| devices.get(key))
                .unwrap_or(&entry.device);
            unofficial_pecron_api_rs::MqttDevice::try_from(wire_device)?.with_device_key_alias(key)
        })
        .collect::<Result<Vec<_>>>()?;
    let user_id = tokens.user_id().ok_or_else(|| {
        PecronError::InvalidResponse("Pecron cloud MQTT requires an authenticated user ID".into())
    })?;
    let mut config = CloudMqttConfig::new(region, user_id, tokens.access_token(), devices)?;
    config.set_broker_rejection_delay(broker_rejection_delay);
    for selected in selected.iter().filter(|selected| selected.account_bound) {
        config.set_device_tsl(&selected.device.device_key, selected.tsl.clone())?;
    }
    let (session, handle) = match connector {
        Some(connector) => CloudMqttSession::with_connector(config, connector),
        None => CloudMqttSession::new(config),
    };
    cache.bind_cloud_mqtt_session(&handle);
    let events = handle.subscribe_with_arrival();
    let (shutdown, receiver) = watch::channel(false);
    let (guidance_sender, mut guidance_receiver) = mpsc::unbounded_channel();
    let event_cache = cache;
    let event_shutdown = receiver.clone();
    let event_task = tokio::spawn(async move {
        event_cache
            .run_cloud_mqtt_arrivals(events, event_shutdown, guidance_sender)
            .await;
    });
    let task = tokio::spawn(session.run(receiver));
    let guidance_task = tokio::spawn(async move {
        while let Some(message) = guidance_receiver.recv().await {
            eprintln!("pecron-addon: Cloud MQTT: {message}");
        }
    });
    Ok(CloudMqttRuntime {
        shutdown,
        task,
        event_task,
        guidance_task,
        handle,
    })
}

async fn execute_ha_command(
    bridge: &Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    routers: &HashMap<String, Arc<ControlRouter>>,
    selected: &[SelectedDevice],
    topic: &str,
    payload: &str,
) {
    let command: HaControlCommand = match bridge.lock().await.parse_command(topic, payload) {
        Ok(command) => command,
        Err(error) => {
            log_safe("Home Assistant control command was rejected", &error);
            return;
        }
    };
    let Some(router) = routers.get(&command.device.device_key) else {
        eprintln!("pecron-addon: no control router exists for the selected device");
        return;
    };
    let Some(selected_device) = selected
        .iter()
        .find(|selected| selected.device.device_key == command.device.device_key)
    else {
        eprintln!("pecron-addon: Home Assistant command selected an unknown device");
        return;
    };
    let Some(property) = selected_device
        .tsl
        .iter()
        .find(|property| property.code == command.property_code)
    else {
        eprintln!("pecron-addon: Home Assistant command property is unavailable");
        return;
    };
    match router
        .set(&selected_device.device, property, command.value, true)
        .await
    {
        Ok(result) => eprintln!(
            "pecron-addon: Home Assistant control accepted via {:?} ({:?})",
            result.transport, result.verification
        ),
        Err(error) => log_safe("Home Assistant control failed", &error),
    }
}

fn record_health(snapshot: &MonitorSnapshot, poll_interval_seconds: u64) {
    let unavailable_count = snapshot
        .devices
        .iter()
        .filter(|device| {
            !matches!(
                device.quality,
                unofficial_pecron_api_rs::MonitorQuality::Telemetry
                    | unofficial_pecron_api_rs::MonitorQuality::Partial
            )
        })
        .count();
    let health = AddonHealth {
        healthy: true,
        updated_at_unix_ms: snapshot.collected_at_unix_ms,
        poll_interval_seconds,
        device_count: snapshot.devices.len(),
        unavailable_count,
        error_class: None,
    };
    if health.write_private(Path::new(HEALTH_PATH)).is_err() {
        eprintln!("pecron-addon: health snapshot could not be written");
    }
}

async fn deliver_alerts(alerts: &mut AlertManager, snapshot: &MonitorSnapshot) {
    for notice in alerts.observe_snapshot(snapshot).await {
        eprintln!("pecron-addon: {notice}");
    }
}

fn mode_uses_cloud(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::Automatic
            | TransportMode::CloudOnly
            | TransportMode::RestOnly
            | TransportMode::MqttOnly
    )
}

fn mode_uses_cloud_mqtt(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::Automatic | TransportMode::CloudOnly | TransportMode::MqttOnly
    )
}

fn mode_uses_rest(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::Automatic | TransportMode::CloudOnly | TransportMode::RestOnly
    )
}

fn mode_uses_wifi(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::Automatic | TransportMode::LocalOnly | TransportMode::WifiOnly
    )
}

fn mode_uses_ble(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::Automatic | TransportMode::LocalOnly | TransportMode::BleOnly
    )
}

fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(u64::MAX)
}

fn error_class(error: &PecronError) -> &'static str {
    match error {
        PecronError::Authentication { .. } => "authentication",
        PecronError::Api { .. } => "cloud_api",
        PecronError::RateLimited { .. } => "rate_limited",
        PecronError::Transport(_) => "transport",
        PecronError::MqttPublishNotSent { .. } => "transport",
        PecronError::MqttPublishIndeterminate { .. } | PecronError::LocalControlIndeterminate => {
            "transport"
        }
        PecronError::Http(_) => "http",
        PecronError::Ttlv(_) | PecronError::Crypto => "protocol",
        PecronError::Json(_) => "serialization",
        PecronError::DeviceNotFound(_) => "device_selection",
        PecronError::RuleControlCatalogChanged(_) => "control_catalog",
        PecronError::Command { .. } => "command",
        PecronError::InvalidInput(_) | PecronError::InvalidResponse(_) => {
            "configuration_or_response"
        }
    }
}

fn log_safe(context: &str, error: &PecronError) {
    eprintln!("pecron-addon: {context} ({})", error_class(error));
}

fn install_shutdown_handlers() -> std::io::Result<()> {
    #[cfg(unix)]
    unsafe {
        let handler = request_shutdown as *const () as libc::sighandler_t;
        if libc::signal(libc::SIGTERM, handler) == libc::SIG_ERR
            || libc::signal(libc::SIGINT, handler) == libc::SIG_ERR
        {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(unix)]
extern "C" fn request_shutdown(_signal: libc::c_int) {
    SHUTDOWN_REQUESTED.store(true, Ordering::Relaxed);
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    loop {
        if SHUTDOWN_REQUESTED.swap(false, Ordering::Relaxed) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    #[cfg(not(unix))]
    std::future::pending::<()>().await;
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        io,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use serde_json::json;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };
    use url::Url;

    use super::*;

    #[cfg(feature = "ble")]
    #[tokio::test]
    async fn managed_ble_explicit_disable_wins_over_saved_address_in_addon() {
        let configured = ConfigDevice {
            product_key: "pk".into(),
            device_key: "dk".into(),
            ble_address: Some("AA:BB:CC:DD:EE:FF".into()),
            ble_enabled: Some(false),
            auth_key: Some(unofficial_pecron_api_rs::SecretString::new(
                "BwcHBwcHBwcHBwcHBwcHBw==",
            )),
            ..Default::default()
        };
        let selected = SelectedDevice {
            device: Device {
                product_key: "pk".into(),
                device_key: "dk".into(),
                ..Default::default()
            },
            configured: configured.clone(),
            account_bound: false,
            tsl: Vec::new(),
        };
        let config = AppConfig {
            devices: vec![configured],
            transport: TransportMode::BleOnly,
            ..Default::default()
        };
        let mut sessions = AddonLocalSessions::default();
        let result = build_monitor(
            &config,
            &[selected],
            &mut sessions,
            None,
            &Arc::new(unofficial_pecron_api_rs::MqttStatusCache::default()),
            None,
        )
        .await;
        assert!(
            matches!(result, Err(PecronError::InvalidInput(message)) if message.contains("no configured status source"))
        );
        assert!(sessions.ble.is_empty());
    }

    #[derive(Default)]
    struct RecordingAlertSender(StdMutex<Vec<unofficial_pecron_api_rs::AlertNotification>>);

    #[async_trait::async_trait]
    impl unofficial_pecron_api_rs::AlertSender for RecordingAlertSender {
        async fn send(
            &self,
            _config: &unofficial_pecron_api_rs::AlertConfig,
            _channel: unofficial_pecron_api_rs::AlertChannel,
            notification: &unofficial_pecron_api_rs::AlertNotification,
        ) -> std::result::Result<(), unofficial_pecron_api_rs::AlertDeliveryError> {
            self.0.lock().unwrap().push(notification.clone());
            Ok(())
        }
    }

    fn alert_snapshot(
        device_key: &str,
        source: unofficial_pecron_api_rs::TransportKind,
        frame: serde_json::Value,
        arrival_id: u64,
    ) -> MonitorSnapshot {
        let telemetry = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&frame).unwrap();
        let accumulated_telemetry = (source == unofficial_pecron_api_rs::TransportKind::CloudMqtt)
            .then(|| telemetry.clone());
        MonitorSnapshot {
            collected_at_unix_ms: 10_000_000,
            arrival_id_cutoff: None,
            devices: vec![unofficial_pecron_api_rs::DeviceStatus {
                device_key: device_key.into(),
                device_name: device_key.into(),
                product_name: "E1500LFP".into(),
                model: "E1500LFP".into(),
                source: Some(source),
                cloud_availability: None,
                quality: unofficial_pecron_api_rs::MonitorQuality::Telemetry,
                observed_age_seconds: Some(0),
                telemetry: Some(telemetry.clone()),
                fresh_observations: Some(vec![
                    unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
                        source,
                        telemetry,
                        accumulated_telemetry,
                        arrival_id,
                        ..unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation::default()
                    },
                ]),
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            }],
        }
    }

    #[tokio::test]
    async fn addon_alert_ingest_skips_placeholders_without_consuming_cooldown() {
        let delivery = Arc::new(RecordingAlertSender::default());
        let config = unofficial_pecron_api_rs::AlertConfig {
            low_battery_percent: Some(20),
            cooldown_minutes: Some(30),
            webhook: unofficial_pecron_api_rs::AlertEndpointConfig {
                enabled: true,
                url: Some(unofficial_pecron_api_rs::SecretString::new(
                    "https://hooks.example.invalid/pecron",
                )),
            },
            ..unofficial_pecron_api_rs::AlertConfig::default()
        };
        let mut alerts = AlertManager::with_sender(config, delivery.clone()).unwrap();

        for (index, frame) in [
            json!({"battery_percentage":10}),
            json!({"battery_percentage":10,"voltage":48.2}),
            json!({"battery_percentage":10,"voltage":48.2,"host_packet_data_jdb":{"host_packet_voltage":0.0},"total_input_power":0,"total_output_power":0}),
            json!({"battery_percentage":-1,"host_packet_data_jdb":{"host_packet_voltage":0.0},"total_input_power":0,"total_output_power":0}),
        ].into_iter().enumerate() {
            deliver_alerts(
                &mut alerts,
                &alert_snapshot(
                    "device-a",
                    unofficial_pecron_api_rs::TransportKind::CloudMqtt,
                    frame,
                    index as u64 + 1,
                ),
            )
            .await;
        }
        deliver_alerts(
            &mut alerts,
            &alert_snapshot(
                "device-a",
                unofficial_pecron_api_rs::TransportKind::Wifi,
                json!({"battery_percentage":0,"host_packet_data_jdb":{"host_packet_voltage":47.7},"total_input_power":0,"total_output_power":0,"remain_time":0}),
                5,
            ),
        )
        .await;
        assert!(delivery.0.lock().unwrap().is_empty());

        let mut cached_only = alert_snapshot(
            "device-a",
            unofficial_pecron_api_rs::TransportKind::CloudMqtt,
            json!({"battery_percentage":10,"host_packet_data_jdb":{"host_packet_voltage":48.2}}),
            6,
        );
        cached_only.devices[0].fresh_observations = Some(Vec::new());
        deliver_alerts(&mut alerts, &cached_only).await;
        assert!(delivery.0.lock().unwrap().is_empty());

        // A complete idle reading remains eligible even when all power and
        // remaining-time values are zero. Skipped snapshots above must not
        // consume the same device's cooldown.
        deliver_alerts(
            &mut alerts,
            &alert_snapshot(
                "device-a",
                unofficial_pecron_api_rs::TransportKind::CloudMqtt,
                json!({"battery_percentage":10,"voltage":12.3,"host_packet_data_jdb":{"host_packet_voltage":48.2},"total_input_power":0,"total_output_power":0,"remain_time":0}),
                7,
            ),
        )
        .await;
        let notifications = delivery.0.lock().unwrap();
        assert_eq!(notifications.len(), 1);
        assert_eq!(notifications[0].voltage, Some(48.2));
    }

    struct NoopRuleExecutor;

    fn control_catalog_state_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "pecron-addon-{name}-{}-{}.json",
            std::process::id(),
            AtomicUsize::new(0).fetch_add(1, Ordering::Relaxed)
        ))
    }

    fn catalog_state_device() -> ConfigDevice {
        ConfigDevice {
            product_key: "PRODUCT-STATE".into(),
            device_key: "DEVICE-STATE".into(),
            ..ConfigDevice::default()
        }
    }

    async fn read_http_request(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 2048];
        loop {
            let count = stream.read(&mut chunk).await?;
            if count == 0 {
                return Ok(bytes);
            }
            bytes.extend_from_slice(&chunk[..count]);
            if let Some(header_end) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&bytes[..header_end]);
                let content_length = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                if bytes.len() >= header_end + 4 + content_length {
                    return Ok(bytes);
                }
            }
        }
    }

    fn known_writable_catalog() -> Vec<unofficial_pecron_api_rs::TslProperty> {
        vec![unofficial_pecron_api_rs::TslProperty {
            datapoint_id: Some(40),
            code: "ac_switch_hm".into(),
            name: "AC output".into(),
            data_type: "BOOL".into(),
            sub_type: "RW".into(),
            writable: true,
            specs: None,
            enum_values: Vec::new(),
            int_spec: None,
        }]
    }

    #[tokio::test]
    async fn pecron_addon_tsl_fail_closed_restart_and_valid_catalog_recovery() {
        let path = control_catalog_state_path("tsl-fail-closed-restart");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();

        // Startup 1: malformed live metadata and no configured cache.
        let mut first = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = first.cached_catalog(&device, cached_tsl(&device));
        assert!(cache.is_none());
        first.observe_live_catalog(&device, false, &[], cache.as_deref());
        first.save().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }

        // Startup 2: the Supervisor options are regenerated and the cloud TSL
        // endpoint is unavailable. The previous fail-closed decision survives.
        let mut restarted = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = restarted.cached_catalog(&device, cached_tsl(&device));
        assert_eq!(cache, Some(Vec::new()));
        let selected = select_control_tsl_catalog(None, cache);
        assert!(selected.is_empty());
        assert!(
            control_datapoints_for_tsl(&selected, None)
                .unwrap()
                .is_empty()
        );
        let station = Device {
            device_name: "Station".into(),
            product_key: device.product_key.clone(),
            device_key: device.device_key.clone(),
            product_name: "E1500".into(),
            ..Device::default()
        };
        let (publisher, _) = RumqttPublisher::new();
        let mut bridge =
            HomeAssistantBridge::new(Arc::new(publisher), HomeAssistantMqttConfig::default())
                .unwrap();
        bridge.register_device(&station, &selected).unwrap();
        let bridge = Arc::new(Mutex::new(bridge));
        let control_calls = Arc::new(AtomicUsize::new(0));
        let routers = HashMap::from([(
            station.device_key.clone(),
            Arc::new(ControlRouter::new(vec![Arc::new(RecordingControlBackend(
                control_calls.clone(),
            ))])),
        )]);
        let selected_devices = vec![SelectedDevice {
            device: station.clone(),
            configured: device.clone(),
            account_bound: false,
            tsl: selected,
        }];
        execute_ha_command(
            &bridge,
            &routers,
            &selected_devices,
            "pecron/DEVICE-STATE/ac/set",
            "ON",
        )
        .await;
        assert_eq!(control_calls.load(Ordering::SeqCst), 0);

        // A complete live catalog replaces the fail-closed marker and is
        // retained as trusted metadata for a later offline startup.
        let live = known_writable_catalog();
        let cache = restarted.cached_catalog(&device, None);
        restarted.observe_live_catalog(&device, true, &live, cache.as_deref());
        restarted.save().unwrap();
        let mut recovered = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = recovered.cached_catalog(&device, None);
        assert_eq!(cache, Some(live.clone()));
        assert_eq!(select_control_tsl_catalog(None, cache), live);

        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_fail_closed_restart_accepts_explicit_valid_cache_recovery() {
        let path = control_catalog_state_path("tsl-explicit-cache-recovery");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        state.observe_live_catalog(&device, false, &[], None);
        state.save().unwrap();

        let mut restarted = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let explicit_cache = known_writable_catalog();
        assert_eq!(
            restarted.cached_catalog(&device, Some(explicit_cache.clone())),
            Some(explicit_cache.clone())
        );
        restarted.save().unwrap();

        let mut next_start = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(
            next_start.cached_catalog(&device, None),
            Some(explicit_cache)
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_fail_closed_restart_recovers_on_valid_empty_catalog() {
        let path = control_catalog_state_path("tsl-valid-empty-restart");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        state.observe_live_catalog(&device, false, &[], None);
        state.save().unwrap();

        let mut restarted = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = restarted.cached_catalog(&device, None);
        assert_eq!(cache, Some(Vec::new()));
        restarted.observe_live_catalog(&device, true, &[], cache.as_deref());
        restarted.save().unwrap();

        let mut next_start = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = next_start.cached_catalog(&device, None);
        assert!(cache.is_none());
        let selected = select_control_tsl_catalog(None, cache);
        assert_eq!(selected.len(), 15);
        assert_eq!(selected[0].code, "ac_switch_hm");
        next_start.observe_default_fallback(&device);
        next_start.save().unwrap();
        let persisted =
            serde_json::from_slice::<ControlCatalogStateDocument>(&fs::read(&path).unwrap())
                .unwrap();
        assert!(persisted.entries[0].valid_empty);
        assert!(!persisted.entries[0].allow_default_fallback);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_default_fallback_survives_restart_without_cache() {
        let path = control_catalog_state_path("tsl-default-fallback-restart");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();
        let mut peer = device.clone();
        peer.product_key = "PRODUCT-PEER".into();
        peer.device_key = "DEVICE-PEER".into();
        let mut initial = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        initial.observe_live_catalog(&device, false, &[], None);
        initial.observe_default_fallback(&peer);
        initial.save().unwrap();

        let mut restarted = ControlCatalogStateStore::load(&path, &[device.clone(), peer.clone()]);
        assert_eq!(restarted.cached_catalog(&device, None), Some(Vec::new()));
        // An outage-driven default choice survives when no explicit catalog
        // was supplied; a later malformed cache is covered as fail-closed.
        let cache = restarted.cached_catalog(&peer, None);
        assert!(cache.is_none());
        let selected = select_control_tsl_catalog(None, cache);
        assert!(is_default_control_tsl(&selected));

        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_default_fallback_yields_to_new_malformed_cache() {
        let path = control_catalog_state_path("tsl-default-fallback-malformed-cache");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        state.observe_default_fallback(&device);
        state.save().unwrap();

        let mut restarted = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(
            restarted.cached_catalog(&device, Some(Vec::new())),
            Some(Vec::new())
        );
        restarted.save().unwrap();
        let mut next_start = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(next_start.cached_catalog(&device, None), Some(Vec::new()));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_saved_catalog_wins_over_stale_empty_options_cache() {
        let path = control_catalog_state_path("tsl-saved-catalog-over-empty-options");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();
        let catalog = known_writable_catalog();
        let mut initial = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        initial.observe_live_catalog(&device, true, &catalog, None);
        initial.save().unwrap();

        let mut restarted = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(
            restarted.cached_catalog(&device, Some(Vec::new())),
            Some(catalog)
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_corrupt_persistence_fails_closed_for_configured_devices() {
        let path = control_catalog_state_path("tsl-corrupt-state");
        let _ = fs::write(&path, b"{malformed");
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = state.cached_catalog(&device, None);
        assert_eq!(cache, Some(Vec::new()));
        assert!(select_control_tsl_catalog(None, cache).is_empty());
        state.save().unwrap();

        let mut repaired = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(repaired.cached_catalog(&device, None), Some(Vec::new()));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_incomplete_parseable_persistence_fails_closed() {
        let path = control_catalog_state_path("tsl-incomplete-state");
        let device = catalog_state_device();
        let incomplete = serde_json::json!({
            "version": 2,
            "known_devices": [{
                "product_key": device.product_key.clone(),
                "device_key": device.device_key.clone()
            }],
            "entries": [{
                "product_key": device.product_key.clone(),
                "device_key": device.device_key.clone(),
                "fail_closed": false
            }]
        });
        fs::write(&path, serde_json::to_vec(&incomplete).unwrap()).unwrap();

        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = state.cached_catalog(&device, None);
        assert_eq!(cache, Some(Vec::new()));
        assert!(select_control_tsl_catalog(None, cache).is_empty());
        state.save().unwrap();

        let mut repaired = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(repaired.cached_catalog(&device, None), Some(Vec::new()));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_incomplete_entry_does_not_change_another_devices_catalog() {
        let path = control_catalog_state_path("tsl-device-isolation");
        let trusted_device = catalog_state_device();
        let mut incomplete_device = trusted_device.clone();
        incomplete_device.product_key = "OTHER-PRODUCT".into();
        incomplete_device.device_key = "OTHER-DEVICE".into();
        let trusted_catalog = known_writable_catalog();
        let document = serde_json::json!({
            "version": 2,
            "known_devices": [
                {
                    "product_key": trusted_device.product_key.clone(),
                    "device_key": trusted_device.device_key.clone()
                },
                {
                    "product_key": incomplete_device.product_key.clone(),
                    "device_key": incomplete_device.device_key.clone()
                }
            ],
            "entries": [
                {
                    "product_key": trusted_device.product_key.clone(),
                    "device_key": trusted_device.device_key.clone(),
                    "fail_closed": false,
                    "valid_empty": false,
                    "verified_catalog": trusted_catalog
                },
                {
                    "product_key": incomplete_device.product_key.clone(),
                    "device_key": incomplete_device.device_key.clone(),
                    "fail_closed": false
                }
            ]
        });
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();

        let mut state = ControlCatalogStateStore::load(
            &path,
            &[trusted_device.clone(), incomplete_device.clone()],
        );
        assert_eq!(
            state.cached_catalog(&trusted_device, None),
            Some(trusted_catalog)
        );
        assert_eq!(
            state.cached_catalog(&incomplete_device, None),
            Some(Vec::new())
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_new_device_uses_default_controls_and_is_persisted() {
        let path = control_catalog_state_path("tsl-new-device-defaults");
        let _ = fs::remove_file(&path);
        let existing = catalog_state_device();
        let mut added = existing.clone();
        added.product_key = "ADDED-PRODUCT".into();
        added.device_key = "ADDED-DEVICE".into();

        let mut initial = ControlCatalogStateStore::load(&path, std::slice::from_ref(&existing));
        initial.observe_default_fallback(&existing);
        initial.save().unwrap();

        // A structurally valid prior file can omit a newly configured device.
        // It must not suppress that device's normal upstream defaults.
        let mut adding = ControlCatalogStateStore::load(&path, &[existing.clone(), added.clone()]);
        assert!(adding.cached_catalog(&added, None).is_none());
        adding.observe_default_fallback(&added);
        adding.save().unwrap();

        let mut restarted =
            ControlCatalogStateStore::load(&path, &[existing.clone(), added.clone()]);
        for device in [&existing, &added] {
            let selected = select_control_tsl_catalog(None, restarted.cached_catalog(device, None));
            assert_eq!(selected.len(), 15);
        }
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_missing_known_device_entry_fails_closed() {
        let path = control_catalog_state_path("tsl-missing-known-device");
        let first = catalog_state_device();
        let mut missing = first.clone();
        missing.product_key = "MISSING-PRODUCT".into();
        missing.device_key = "MISSING-DEVICE".into();
        let document = serde_json::json!({
            "version": 2,
            "known_devices": [
                {"product_key": first.product_key.clone(), "device_key": first.device_key.clone()},
                {"product_key": missing.product_key.clone(), "device_key": missing.device_key.clone()}
            ],
            "entries": [{
                "product_key": first.product_key.clone(),
                "device_key": first.device_key.clone(),
                "fail_closed": false,
                "valid_empty": false,
                "verified_catalog": known_writable_catalog()
            }]
        });
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();

        let mut state = ControlCatalogStateStore::load(&path, &[first, missing.clone()]);
        assert_eq!(state.cached_catalog(&missing, None), Some(Vec::new()));
        let _ = fs::remove_file(path);
    }

    #[tokio::test]
    async fn pecron_addon_tsl_incomplete_persisted_property_fails_closed() {
        let path = control_catalog_state_path("tsl-incomplete-persisted-property");
        let device = catalog_state_device();
        let document = serde_json::json!({
            "version": 2,
            "known_devices": [{
                "product_key": device.product_key.clone(),
                "device_key": device.device_key.clone()
            }],
            "entries": [{
                "product_key": device.product_key.clone(),
                "device_key": device.device_key.clone(),
                "fail_closed": false,
                "valid_empty": false,
                "verified_catalog": [{
                    "code": "ac_switch_hm",
                    "name": "AC switch",
                    "sub_type": "RW",
                    "writable": true
                }]
            }]
        });
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();

        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = state.cached_catalog(&device, None);
        assert_eq!(cache, Some(Vec::new()));
        assert!(
            control_datapoints_for_tsl(&select_control_tsl_catalog(None, cache), None)
                .unwrap()
                .is_empty()
        );
        state.save().unwrap();
        let mut restarted = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = restarted.cached_catalog(&device, None);
        assert_eq!(cache, Some(Vec::new()));
        let selected = select_control_tsl_catalog(None, cache);
        let station = config_device_as_device(&device);
        let (publisher, _) = RumqttPublisher::new();
        let mut bridge =
            HomeAssistantBridge::new(Arc::new(publisher), HomeAssistantMqttConfig::default())
                .unwrap();
        bridge.register_device(&station, &selected).unwrap();
        let bridge = Arc::new(Mutex::new(bridge));
        let control_calls = Arc::new(AtomicUsize::new(0));
        let routers = HashMap::from([(
            station.device_key.clone(),
            Arc::new(ControlRouter::new(vec![Arc::new(RecordingControlBackend(
                control_calls.clone(),
            ))])),
        )]);
        let selected_devices = vec![SelectedDevice {
            device: station.clone(),
            configured: device.clone(),
            account_bound: false,
            tsl: selected,
        }];
        execute_ha_command(
            &bridge,
            &routers,
            &selected_devices,
            "pecron/DEVICE-STATE/ac/set",
            "ON",
        )
        .await;
        assert_eq!(control_calls.load(Ordering::SeqCst), 0);
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_persistence_round_trips_upstream_normalized_empty_fields() {
        let path = control_catalog_state_path("tsl-normalized-empty-fields");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();
        let mut catalog = known_writable_catalog();
        catalog.push(unofficial_pecron_api_rs::TslProperty {
            datapoint_id: None,
            code: "read_only_without_type".into(),
            name: String::new(),
            data_type: String::new(),
            sub_type: String::new(),
            writable: false,
            specs: None,
            enum_values: Vec::new(),
            int_spec: None,
        });

        let mut initial = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        initial.observe_live_catalog(&device, true, &catalog, None);
        initial.save().unwrap();
        let mut restarted = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(restarted.cached_catalog(&device, None), Some(catalog));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_conflicting_duplicate_entries_fail_closed() {
        let path = control_catalog_state_path("tsl-conflicting-duplicate-state");
        let device = catalog_state_device();
        let trusted_catalog = known_writable_catalog();
        let document = serde_json::json!({
            "version": 2,
            "known_devices": [{
                "product_key": device.product_key.clone(),
                "device_key": device.device_key.clone()
            }],
            "entries": [
                {
                    "product_key": device.product_key.clone(),
                    "device_key": device.device_key.clone(),
                    "fail_closed": false,
                    "valid_empty": false,
                    "verified_catalog": trusted_catalog
                },
                {
                    "product_key": device.product_key.clone(),
                    "device_key": device.device_key.clone(),
                    "fail_closed": true,
                    "valid_empty": false,
                    "verified_catalog": null
                }
            ]
        });
        fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();

        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        let cache = state.cached_catalog(&device, None);
        assert_eq!(cache, Some(Vec::new()));
        assert!(select_control_tsl_catalog(None, cache).is_empty());

        // The corrupt duplicate set is collapsed to one fail-closed row;
        // a later live recovery then survives another offline restart.
        let recovered_catalog = known_writable_catalog();
        state.observe_live_catalog(&device, true, &recovered_catalog, None);
        state.save().unwrap();
        let mut recovered = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(
            recovered.cached_catalog(&device, None),
            Some(recovered_catalog)
        );
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_oversized_persistence_fails_closed() {
        let path = control_catalog_state_path("tsl-oversized-state");
        fs::write(
            &path,
            vec![b' '; MAX_CONTROL_CATALOG_STATE_BYTES as usize + 1],
        )
        .unwrap();
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(state.cached_catalog(&device, None), Some(Vec::new()));
        state.save().unwrap();
        let mut repaired = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(repaired.cached_catalog(&device, None), Some(Vec::new()));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_writer_refuses_state_larger_than_reader_limit() {
        let path = control_catalog_state_path("tsl-oversized-write");
        let _ = fs::remove_file(&path);
        let device = catalog_state_device();
        let mut catalog = known_writable_catalog();
        catalog[0].name = "x".repeat(MAX_CONTROL_CATALOG_STATE_BYTES as usize);
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        state.observe_live_catalog(&device, true, &catalog, None);
        assert!(state.save().is_err());
        assert!(!path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn pecron_addon_tsl_symlinked_state_fails_closed() {
        use std::os::unix::fs::symlink;

        let target = control_catalog_state_path("tsl-symlink-target");
        let path = control_catalog_state_path("tsl-symlink-state");
        fs::write(&target, b"{\"version\":1,\"entries\":[]}").unwrap();
        let _ = fs::remove_file(&path);
        symlink(&target, &path).unwrap();
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(state.cached_catalog(&device, None), Some(Vec::new()));
        let _ = fs::remove_file(path);
        let _ = fs::remove_file(target);
    }

    #[cfg(unix)]
    #[test]
    fn pecron_addon_tsl_fifo_state_fails_closed_without_blocking() {
        use std::{ffi::CString, os::unix::ffi::OsStrExt};

        let path = control_catalog_state_path("tsl-fifo-state");
        let _ = fs::remove_file(&path);
        let c_path = CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: c_path is NUL-terminated and remains alive for the call.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        assert_eq!(state.cached_catalog(&device, None), Some(Vec::new()));
        let _ = fs::remove_file(path);
    }

    #[test]
    fn pecron_addon_tsl_fail_closed_state_write_failure_is_reported() {
        let blocker = control_catalog_state_path("tsl-state-write-blocker");
        let _ = fs::remove_file(&blocker);
        fs::write(&blocker, b"file blocks parent directory").unwrap();
        let path = blocker.join("control-catalog-state.json");
        let device = catalog_state_device();
        let mut state = ControlCatalogStateStore::load(&path, std::slice::from_ref(&device));
        state.observe_live_catalog(&device, false, &[], None);
        assert!(state.save().is_err());
        let _ = fs::remove_file(blocker);
    }

    #[unofficial_pecron_api_rs::async_trait]
    impl unofficial_pecron_api_rs::RuleActionExecutor for NoopRuleExecutor {
        async fn set_control(
            &self,
            _device_key: &str,
            _control: unofficial_pecron_api_rs::ControlAlias,
            _enabled: bool,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn addon_managed_rule_event_time_handler_uses_event_minute_and_ignores_stale_snapshots() {
        let device_a = "ADDON-EVENT-A";
        let device_b = "ADDON-EVENT-B";
        let cache = unofficial_pecron_api_rs::MqttStatusCache::default();
        let local_telemetry = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
            "battery_percentage": 50,
            "host_packet_data_jdb": {"host_packet_voltage": 52},
            "total_output_power": 10
        }))
        .unwrap();
        let local_stamp =
            unofficial_pecron_api_rs::transport::selection::SourceObservation::from_telemetry(
                local_telemetry.clone(),
            );
        let local_event =
            unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation {
                source: unofficial_pecron_api_rs::TransportKind::Wifi,
                telemetry: local_telemetry.clone(),
                accumulated_telemetry: None,
                mqtt_field_versions: None,
                mqtt_sequence: None,
                observed_at: local_stamp.observed_at,
                observed_at_unix_nanos: local_stamp.observed_at_unix_nanos,
                local_time: "07:00".into(),
                arrival_id: local_stamp.arrival_id,
                alert_only: false,
            };
        assert!(
            cache
                .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
                    device_key: device_b.into(),
                    delta: json!({"total_output_power": 10})
                        .as_object()
                        .unwrap()
                        .clone(),
                    accumulated: json!({
                        "battery_percentage": 50,
                        "host_packet_data_jdb": {"host_packet_voltage": 52},
                        "total_output_power": 10
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                })
                .await
        );
        let packet_id = cache.subscribe_ordered().read().await.packets[0].arrival_id;
        assert!(local_event.arrival_id < packet_id);
        let state_path = std::env::temp_dir().join(format!(
            "pecron-addon-event-time-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules = vec![
            unofficial_pecron_api_rs::RuleConfig {
                name: "event minute arms state".into(),
                device_key: Some(device_a.into()),
                condition: json!({"schedule": "07:00"}),
                action: json!({"set_state": {"mode": "armed"}}),
                cooldown_minutes: Some(0),
            },
            unofficial_pecron_api_rs::RuleConfig {
                name: "later cloud event sees state".into(),
                device_key: Some(device_b.into()),
                condition: json!({"state": {"mode": "armed"}, "output_power_above": 1}),
                action: json!({"set_ac": true}),
                cooldown_minutes: Some(0),
            },
        ];
        let mut runtime = Some(
            ManagedRuleRuntime::from_config(
                &config,
                Arc::new(NoopRuleExecutor),
                vec![
                    RuleDevice::new(device_a, std::iter::empty()),
                    RuleDevice::new(device_b, ["ac_switch_hm".to_owned()]),
                ],
            )
            .unwrap()
            .unwrap()
            .with_ordered_mqtt_cursor(cache.subscribe_ordered()),
        );
        let make_status = |key: &str,
                           source: unofficial_pecron_api_rs::TransportKind,
                           telemetry: Option<unofficial_pecron_api_rs::DeviceTelemetry>,
                           fresh_observations: Option<
            Vec<unofficial_pecron_api_rs::transport::selection::FreshTelemetryObservation>,
        >| {
            unofficial_pecron_api_rs::DeviceStatus {
                device_key: key.into(),
                device_name: key.into(),
                product_name: "E1000LFP".into(),
                model: "E1000LFP".into(),
                source: Some(source),
                cloud_availability: None,
                quality: unofficial_pecron_api_rs::MonitorQuality::Telemetry,
                observed_age_seconds: Some(0),
                telemetry,
                fresh_observations,
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            }
        };
        let snapshot = MonitorSnapshot {
            collected_at_unix_ms: 1,
            arrival_id_cutoff: Some(packet_id),
            devices: vec![
                make_status(
                    device_b,
                    unofficial_pecron_api_rs::TransportKind::CloudMqtt,
                    None,
                    None,
                ),
                make_status(
                    device_a,
                    unofficial_pecron_api_rs::TransportKind::Wifi,
                    Some(local_telemetry),
                    Some(vec![local_event]),
                ),
            ],
        };

        let outcomes =
            evaluate_addon_rule_snapshot(&mut runtime, &snapshot, 1_700_000_001.0, "23:59").await;
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.iter().any(|outcome| {
            outcome.rule_name == "later cloud event sees state"
                && outcome.target_device_key == device_b
        }));

        let mut cached = snapshot;
        for status in &mut cached.devices {
            status.fresh_observations = None;
        }
        assert!(
            evaluate_addon_rule_snapshot(&mut runtime, &cached, 1_700_000_002.0, "07:00")
                .await
                .is_empty()
        );
        let _ = std::fs::remove_file(state_path);
    }

    struct RecordingControlBackend(Arc<AtomicUsize>);

    #[tokio::test]
    async fn addon_reporting_warmup_cleans_up_before_cloud_shutdown() {
        for early_shutdown in [false, true] {
            let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = Url::parse(&format!("http://{}", server.local_addr().unwrap())).unwrap();
            let (enabled, seen_enables) = oneshot::channel();
            let cloud_server = tokio::spawn(async move {
                let mut enabled = Some(enabled);
                let mut requests = Vec::new();
                for (index, body) in [
                    r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
                    r#"{"code":200,"data":{"properties":[{"code":"high_frequency_reporting","id":51,"dataType":"INT","subType":"RW"}]}}"#,
                    r#"{"code":200}"#,
                    r#"{"code":4007}"#,
                    r#"{"code":200}"#,
                    r#"{"code":200}"#,
                ].into_iter().enumerate() {
                    let (mut stream, _) = server.accept().await.unwrap();
                    requests.push(read_http_request(&mut stream).await.unwrap());
                    let response = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                    stream.write_all(response.as_bytes()).await.unwrap();
                    stream.shutdown().await.unwrap();
                    if index == 3 {
                        enabled.take().unwrap().send(()).unwrap();
                    }
                }
                requests
            });
            let mut client = CloudClient::with_http_client_and_base_url(
                unofficial_pecron_api_rs::Region::US,
                endpoint,
                reqwest::Client::new(),
            )
            .unwrap();
            client
                .login("fixture@example.invalid", "synthetic-pass")
                .await
                .unwrap();
            let active = Arc::new(Mutex::new(client));
            let control = Arc::new(CloudHighFrequencyReportingControl::new(active.clone()));
            let cache = unofficial_pecron_api_rs::MqttStatusCache::default();
            let availability = cache.cloud_availability();
            let device = |key: &str, model: &str| Device {
                device_key: key.into(),
                product_key: "pk".into(),
                product_name: model.into(),
                ..Device::default()
            };
            let devices = vec![
                device("first", "E1500"),
                device("excluded-model", "E3600LFP"),
                device("offline", "E1500"),
                device("second", "E300LFP"),
            ];
            availability.record_account_status("offline", false).await;
            let (shutdown, shutdown_rx) = watch::channel(false);
            let task = tokio::spawn(run_addon_reporting_warmup(
                HighFrequencyWarmupPolicy {
                    enabled: true,
                    duration: if early_shutdown {
                        Duration::from_secs(30)
                    } else {
                        Duration::from_millis(25)
                    },
                    stagger: Duration::ZERO,
                },
                devices,
                availability,
                control,
                shutdown_rx,
                None,
            ));
            assert!(!task.is_finished());
            cache
                .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Connected)
                .await;
            tokio::time::timeout(Duration::from_secs(3), seen_enables)
                .await
                .unwrap()
                .unwrap();
            if early_shutdown {
                shutdown.send_replace(true);
            }
            let report = tokio::time::timeout(Duration::from_secs(3), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(report.restored_devices, 2);
            assert_eq!(report.restore_failures, 0);
            assert_eq!(report.skipped_ineffective_model, 1);
            assert_eq!(report.skipped_offline, 1);
            if !early_shutdown {
                assert_eq!(report.enabled_devices, 1);
                assert_eq!(report.enable_failures, 1);
            }
            assert!(active.lock().await.tokens().is_some());
            let requests = cloud_server.await.unwrap();
            assert!(String::from_utf8_lossy(&requests[1]).contains("productTSL?pk=pk"));
            for (request, (device_key, value)) in
                requests[2..]
                    .iter()
                    .zip([("first", 3), ("second", 3), ("first", 0), ("second", 0)])
            {
                let request = String::from_utf8_lossy(request);
                assert!(request.starts_with("POST /v2/binding/enduserapi/batchControlDevice "));
                let body: serde_json::Value =
                    serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
                assert_eq!(body["deviceList"][0]["deviceKey"], device_key);
                let values: serde_json::Value =
                    serde_json::from_str(body["data"].as_str().unwrap()).unwrap();
                assert_eq!(values, json!([{"high_frequency_reporting":value}]));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn addon_reporting_warmup_cleans_up_before_cloud_shutdown_requires_connection() {
        struct ForbiddenReporting;
        #[unofficial_pecron_api_rs::async_trait]
        impl HighFrequencyReportingControl for ForbiddenReporting {
            async fn set_reporting(&self, _: &Device, _: i64) -> Result<bool> {
                panic!("no reporting write without an eligible connected startup");
            }
        }
        let cache = unofficial_pecron_api_rs::MqttStatusCache::default();
        let device = Device {
            device_key: "synthetic".into(),
            product_key: "pk".into(),
            product_name: "E1500".into(),
            ..Device::default()
        };
        let (_stop, stop_rx) = watch::channel(false);
        assert_eq!(
            run_addon_reporting_warmup(
                HighFrequencyWarmupPolicy::default(),
                vec![device.clone()],
                cache.cloud_availability(),
                Arc::new(ForbiddenReporting),
                stop_rx.clone(),
                None,
            )
            .await
            .unwrap(),
            HighFrequencyWarmupReport::default()
        );
        cache
            .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Connected)
            .await;
        assert_eq!(
            run_addon_reporting_warmup(
                HighFrequencyWarmupPolicy {
                    duration: Duration::ZERO,
                    ..HighFrequencyWarmupPolicy::default()
                },
                vec![device],
                cache.cloud_availability(),
                Arc::new(ForbiddenReporting),
                stop_rx,
                None,
            )
            .await
            .unwrap(),
            HighFrequencyWarmupReport::default()
        );
    }

    #[tokio::test]
    async fn ha_numeric_command_legacy_spelling_respects_tsl_allowlist() {
        use unofficial_pecron_api_rs::{
            BackendWrite, ControlVerification, PropertyValue, TransportKind, TslProperty,
        };

        #[derive(Default)]
        struct NumericWrites(Mutex<Vec<(String, PropertyValue)>>);

        #[unofficial_pecron_api_rs::async_trait]
        impl ControlBackend for NumericWrites {
            fn kind(&self) -> TransportKind {
                TransportKind::CloudRest
            }

            fn supports(&self, _: &Device, _: &TslProperty, _: &PropertyValue) -> bool {
                true
            }

            async fn write(
                &self,
                _: &Device,
                property: &TslProperty,
                value: &PropertyValue,
                verify: bool,
            ) -> Result<BackendWrite> {
                assert!(verify);
                self.0
                    .lock()
                    .await
                    .push((property.code.clone(), value.clone()));
                Ok(BackendWrite::Applied {
                    verification: ControlVerification::AcceptedOnly,
                    ticket: None,
                })
            }
        }

        let device = Device {
            product_key: "synthetic".into(),
            device_key: "DK".into(),
            product_name: "E3600LFP".into(),
            ..Device::default()
        };
        let power = TslProperty::from_api(&json!({
            "code":"ac_charging_power_ios", "dataType":"ENUM", "subType":"RW",
            "specs":[{"value":1,"name":"Ten"},{"value":5,"name":"Fifty"},{"value":10,"name":"Full"},{"value":11,"name":"Invalid"}]
        })).unwrap();
        let ups = TslProperty::from_api(&json!({
            "code":"ups_start_charge_value_as", "dataType":"INT", "subType":"RW", "specs":{"min":30,"max":100,"step":10}
        })).unwrap();
        let tsl = vec![power.clone(), ups];
        let selected = vec![SelectedDevice {
            device: device.clone(),
            configured: ConfigDevice::default(),
            account_bound: false,
            tsl: tsl.clone(),
        }];
        let (publisher, _requests) = RumqttPublisher::new();
        let mut bridge =
            HomeAssistantBridge::new(Arc::new(publisher), HomeAssistantMqttConfig::default())
                .unwrap();
        bridge.register_device(&device, &tsl).unwrap();
        let bridge = Arc::new(Mutex::new(bridge));
        let backend = Arc::new(NumericWrites::default());
        let routers = HashMap::from([(
            "DK".into(),
            Arc::new(ControlRouter::new(vec![backend.clone()])),
        )]);
        let power_topic = "pecron/DK/ac_charging_power/set";
        let ups_topic = "pecron/DK/ups_charge_threshold/set";
        for (topic, code, spellings) in [
            (
                power_topic,
                "ac_charging_power_ios",
                &[
                    ("10%", 1),
                    ("10", 10),
                    ("11", 1),
                    ("50%", 5),
                    ("5", 5),
                    (" 50 ", 5),
                    ("59%", 5),
                    ("５９%", 5),
                    ("5_9%", 5),
                    ("109%", 10),
                ][..],
            ),
            (
                ups_topic,
                "ups_start_charge_value_as",
                &[("30%", 30), (" 50 ", 50), ("080%", 80), ("100", 100)][..],
            ),
        ] {
            for (payload, expected) in spellings {
                execute_ha_command(&bridge, &routers, &selected, topic, payload).await;
                assert_eq!(
                    backend.0.lock().await.pop(),
                    Some((code.into(), PropertyValue::Integer(*expected))),
                    "{topic} {payload}"
                );
            }
        }
        for (topic, spellings) in [
            (
                power_topic,
                &["60", "-1%", "5%9", "50%%", "50.0", "110%", "110", "cheese"][..],
            ),
            (ups_topic, &["29", "101%", "31%", "30%%"][..]),
            ("pecron/other/ac_charging_power/set", &["50"][..]),
        ] {
            for payload in spellings {
                execute_ha_command(&bridge, &routers, &selected, topic, payload).await;
                assert!(backend.0.lock().await.is_empty(), "{topic} {payload}");
            }
        }
        let readonly = TslProperty {
            writable: false,
            sub_type: "R".into(),
            ..power
        };
        bridge
            .lock()
            .await
            .register_device(&device, &[readonly])
            .unwrap();
        execute_ha_command(&bridge, &routers, &selected, power_topic, "50").await;
        assert!(backend.0.lock().await.is_empty());
    }

    #[unofficial_pecron_api_rs::async_trait]
    impl ControlBackend for RecordingControlBackend {
        fn kind(&self) -> unofficial_pecron_api_rs::TransportKind {
            unofficial_pecron_api_rs::TransportKind::CloudRest
        }

        fn supports(
            &self,
            _device: &Device,
            _property: &unofficial_pecron_api_rs::TslProperty,
            _value: &unofficial_pecron_api_rs::PropertyValue,
        ) -> bool {
            true
        }

        async fn write(
            &self,
            _device: &Device,
            _property: &unofficial_pecron_api_rs::TslProperty,
            _value: &unofficial_pecron_api_rs::PropertyValue,
            _verify: bool,
        ) -> Result<unofficial_pecron_api_rs::controls::BackendWrite> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(unofficial_pecron_api_rs::controls::BackendWrite::Applied {
                verification: unofficial_pecron_api_rs::ControlVerification::AcceptedOnly,
                ticket: None,
            })
        }
    }

    async fn read_packet<R>(stream: &mut R) -> io::Result<(u8, Vec<u8>)>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        let mut fixed = [0_u8; 1];
        stream.read_exact(&mut fixed).await?;
        let mut remaining = 0_usize;
        let mut multiplier = 1_usize;
        for _ in 0..4 {
            let mut byte = [0_u8; 1];
            stream.read_exact(&mut byte).await?;
            remaining += usize::from(byte[0] & 0x7f) * multiplier;
            if byte[0] & 0x80 == 0 {
                let mut body = vec![0; remaining];
                stream.read_exact(&mut body).await?;
                return Ok((fixed[0], body));
            }
            multiplier *= 128;
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid MQTT remaining length",
        ))
    }

    fn read_mqtt_string(body: &[u8], cursor: &mut usize) -> io::Result<Vec<u8>> {
        let length_bytes = body.get(*cursor..*cursor + 2).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "short MQTT string length")
        })?;
        let length = usize::from(u16::from_be_bytes([length_bytes[0], length_bytes[1]]));
        *cursor += 2;
        let value = body
            .get(*cursor..*cursor + length)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short MQTT string value"))?;
        *cursor += length;
        Ok(value.to_vec())
    }

    type MqttLastWill = (String, Vec<u8>, u8, bool);

    fn mqtt_connect_last_will(body: &[u8]) -> io::Result<Option<MqttLastWill>> {
        if body.len() < 10 || &body[2..6] != b"MQTT" || body[6] != 4 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "fake broker expected an MQTT 3.1.1 CONNECT packet",
            ));
        }
        let connect_flags = body[7];
        let mut cursor = 10;
        let _client_id = read_mqtt_string(body, &mut cursor)?;
        if connect_flags & 0x04 == 0 {
            return Ok(None);
        }
        let will_topic = String::from_utf8(read_mqtt_string(body, &mut cursor)?)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 Will topic"))?;
        let will_payload = read_mqtt_string(body, &mut cursor)?;
        let will_qos = (connect_flags >> 3) & 0x03;
        let will_retain = connect_flags & 0x20 != 0;
        Ok(Some((will_topic, will_payload, will_qos, will_retain)))
    }

    async fn write_packet<W>(stream: &mut W, header: u8, body: &[u8]) -> io::Result<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let mut remaining = body.len();
        let mut packet = vec![header];
        loop {
            let mut byte = (remaining % 128) as u8;
            remaining /= 128;
            if remaining > 0 {
                byte |= 0x80;
            }
            packet.push(byte);
            if remaining == 0 {
                break;
            }
        }
        packet.extend_from_slice(body);
        stream.write_all(&packet).await
    }

    async fn write_packet_shared<W>(
        writer: &Arc<Mutex<W>>,
        header: u8,
        body: &[u8],
    ) -> io::Result<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let mut writer = writer.lock().await;
        write_packet(&mut *writer, header, body).await
    }

    fn subscribe_topics(body: &[u8]) -> io::Result<(u16, HashSet<String>)> {
        if body.len() < 2 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "short SUBSCRIBE",
            ));
        }
        let packet_id = u16::from_be_bytes([body[0], body[1]]);
        let mut cursor = 2;
        let mut topics = HashSet::new();
        while cursor < body.len() {
            if cursor + 2 > body.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "short topic length",
                ));
            }
            let length = usize::from(u16::from_be_bytes([body[cursor], body[cursor + 1]]));
            cursor += 2;
            if cursor + length + 1 > body.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "short topic value",
                ));
            }
            let topic = std::str::from_utf8(&body[cursor..cursor + length])
                .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 topic"))?;
            topics.insert(topic.to_owned());
            cursor += length + 1; // Topic plus requested QoS.
        }
        Ok((packet_id, topics))
    }

    fn unsubscribe_topics(body: &[u8]) -> io::Result<(u16, HashSet<String>)> {
        if body.len() < 2 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "short UNSUBSCRIBE",
            ));
        }
        let packet_id = u16::from_be_bytes([body[0], body[1]]);
        let mut cursor = 2;
        let mut topics = HashSet::new();
        while cursor < body.len() {
            if cursor + 2 > body.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "short unsubscribe topic length",
                ));
            }
            let length = usize::from(u16::from_be_bytes([body[cursor], body[cursor + 1]]));
            cursor += 2;
            if cursor + length > body.len() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "short unsubscribe topic value",
                ));
            }
            let topic = std::str::from_utf8(&body[cursor..cursor + length]).map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 unsubscribe topic")
            })?;
            topics.insert(topic.to_owned());
            cursor += length;
        }
        Ok((packet_id, topics))
    }

    async fn send_publish(
        stream: &mut (impl tokio::io::AsyncWrite + Unpin),
        topic: &str,
        payload: &str,
        retain: bool,
    ) -> io::Result<()> {
        let mut body = Vec::with_capacity(2 + topic.len() + payload.len());
        body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        body.extend_from_slice(topic.as_bytes());
        body.extend_from_slice(payload.as_bytes());
        write_packet(stream, 0x30 | u8::from(retain), &body).await
    }

    async fn send_publish_shared<W>(
        writer: &Arc<Mutex<W>>,
        topic: &str,
        payload: &str,
        retain: bool,
    ) -> io::Result<()>
    where
        W: tokio::io::AsyncWrite + Unpin,
    {
        let mut writer = writer.lock().await;
        send_publish(&mut *writer, topic, payload, retain).await
    }

    async fn mqtt_topic(body: &[u8]) -> io::Result<String> {
        if body.len() < 2 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH"));
        }
        let length = usize::from(u16::from_be_bytes([body[0], body[1]]));
        if body.len() < length + 2 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "short PUBLISH topic",
            ));
        }
        std::str::from_utf8(&body[2..length + 2])
            .map(str::to_owned)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 PUBLISH topic"))
    }

    async fn fake_mqtt_broker(
        listener: TcpListener,
        replay_seen: oneshot::Sender<()>,
        shutdown_seen: oneshot::Sender<()>,
        saturate_replay: bool,
    ) -> io::Result<()> {
        let command_topic = "pecron/ADDON-TEST/ac/set";
        let state_topic = "pecron/ADDON-TEST/state";
        let mut replay_seen = Some(replay_seen);
        for connection_number in 1..=2 {
            let (stream, _) = listener.accept().await?;
            let (mut reader, writer) = stream.into_split();
            let writer = Arc::new(Mutex::new(writer));
            let mut discovery_topics = HashSet::new();
            let mut subscribed_commands = HashSet::new();
            let mut command_subscribed = false;
            let mut state_subscribed = false;
            let mut state_subscribed_at: Option<tokio::time::Instant> = None;
            let retained_delivery_sent = Arc::new(AtomicBool::new(false));
            let (timeout_replay_sender, timeout_replay_receiver) = oneshot::channel();
            let mut timeout_replay_sender = Some(timeout_replay_sender);
            let mut timeout_replay_receiver = Some(timeout_replay_receiver);
            let mut state_unsubscribed = false;
            let mut state_replayed = false;
            let mut reconnect_timeout_replay_seen = false;
            let mut bridge_online_seen = false;
            loop {
                // The reader is never canceled while it may hold a partial
                // TCP frame. A separate writer task sends the delayed
                // retained snapshot so this loop can keep parsing every
                // client packet throughout the wait.
                let (header, body) = read_packet(&mut reader).await?;
                match header >> 4 {
                    1 => write_packet_shared(&writer, 0x20, &[0, 0]).await?, // CONNACK
                    3 => {
                        let topic = mqtt_topic(&body).await?;
                        if topic == state_topic {
                            if !state_subscribed {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "cached state was published before state subscription",
                                ));
                            }
                            let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                            let qos = (header >> 1) & 0b11;
                            let retained = header & 1 != 0;
                            if qos != 1 || !retained {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "cached state was not published retained at QoS 1",
                                ));
                            }
                            let payload_offset = 2 + topic_length + if qos == 0 { 0 } else { 2 };
                            let state: serde_json::Value = serde_json::from_slice(
                                body.get(payload_offset..).ok_or_else(|| {
                                    io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "short state payload",
                                    )
                                })?,
                            )
                            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                            if state.get("device_status_hm") != Some(&json!("Charging"))
                                || state.get("temperature") != Some(&json!(32))
                                || state.get("voltage") != Some(&json!(56.9))
                                || state.get("soc_percent") != Some(&json!(65))
                            {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    format!(
                                        "retained state was overwritten by an incomplete cache: {state}"
                                    ),
                                ));
                            }
                            if connection_number == 1 {
                                state_replayed = true;
                            } else if connection_number == 2 {
                                match state.get("reconnect_marker") {
                                    None => {
                                        if retained_delivery_sent.load(Ordering::Acquire) {
                                            return Err(io::Error::new(
                                                io::ErrorKind::InvalidData,
                                                "timeout replay was observed only after the retained snapshot had already been sent",
                                            ));
                                        }
                                        if state_subscribed_at.is_some_and(|started| {
                                            started.elapsed() < Duration::from_millis(1_800)
                                        }) {
                                            return Err(io::Error::new(
                                                io::ErrorKind::InvalidData,
                                                "reconnect replay occurred before the retained-state wait bound",
                                            ));
                                        }
                                        // This markerless publication must be
                                        // observed before the fake broker sends
                                        // the delayed retained snapshot.
                                        reconnect_timeout_replay_seen = true;
                                        if let Some(sender) = timeout_replay_sender.take() {
                                            let _ = sender.send(());
                                        }
                                    }
                                    Some(marker) if marker == &json!("new-retained") => {
                                        if !retained_delivery_sent.load(Ordering::Acquire)
                                            || !reconnect_timeout_replay_seen
                                        {
                                            return Err(io::Error::new(
                                                io::ErrorKind::InvalidData,
                                                "late retained state did not produce a corrective publish after timeout replay",
                                            ));
                                        }
                                        state_replayed = true;
                                    }
                                    Some(marker) => {
                                        return Err(io::Error::new(
                                            io::ErrorKind::InvalidData,
                                            format!(
                                                "timeout replay must omit reconnect_marker and correction must contain new-retained, got {marker}"
                                            ),
                                        ));
                                    }
                                }
                            }
                        }
                        if topic.starts_with("homeassistant/") && topic.ends_with("/config") {
                            let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                            let qos = (header >> 1) & 0b11;
                            assert_eq!(qos, 1, "discovery must use QoS 1");
                            assert_ne!(header & 1, 0, "discovery must be retained");
                            if body.len() > 2 + topic_length + 2 {
                                let first = discovery_topics.is_empty();
                                let new_topic = discovery_topics.insert(topic.clone());
                                assert!(
                                    !saturate_replay || new_topic,
                                    "replay restarted discovery at {topic}"
                                );
                                if saturate_replay
                                    && (first
                                        || (connection_number == 1 && discovery_topics.len() == 2))
                                {
                                    // With one in-flight slot and a capacity-one
                                    // queue, pause after one active config so the
                                    // next publish fills the channel and later
                                    // discoveries exercise deferred admission.
                                    // Withhold two consecutive ACKs past the
                                    // ordinary dispatch deadline on startup.
                                    // The worker must resume at the next config.
                                    let delay = if connection_number == 1 {
                                        Duration::from_millis(5_400)
                                    } else {
                                        Duration::from_millis(150)
                                    };
                                    tokio::time::sleep(delay).await;
                                }
                            }
                        }
                        if topic == "pecron/bridge/availability" {
                            let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                            let qos = (header >> 1) & 0b11;
                            let payload_offset = 2 + topic_length + if qos == 0 { 0 } else { 2 };
                            if body.get(payload_offset..) == Some(b"online") && !command_subscribed
                            {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "bridge went online before command subscription",
                                ));
                            }
                            bridge_online_seen = body.get(payload_offset..) == Some(b"online");
                        }
                        if (header >> 1) & 0b11 == 1 {
                            let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                            let packet_id_offset = 2 + topic_length;
                            if body.len() < packet_id_offset + 2 {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "short QoS 1 PUBLISH packet identifier",
                                ));
                            }
                            write_packet_shared(
                                &writer,
                                0x40,
                                &body[packet_id_offset..packet_id_offset + 2],
                            )
                            .await?; // PUBACK
                        }
                    }
                    8 => {
                        let (packet_id, topics) = subscribe_topics(&body)?;
                        let grants = vec![0; topics.len()];
                        let mut ack = packet_id.to_be_bytes().to_vec();
                        ack.extend(grants);
                        write_packet_shared(&writer, 0x90, &ack).await?; // SUBACK
                        subscribed_commands.extend(
                            topics
                                .iter()
                                .filter(|topic| topic.ends_with("/set"))
                                .cloned(),
                        );
                        if topics.contains(command_topic) {
                            if discovery_topics.is_empty() {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "command subscription preceded discovery replay",
                                ));
                            }
                            if saturate_replay {
                                for topic in [
                                    "homeassistant/sensor/pecron_ADDON-TEST/battery/config",
                                    "homeassistant/sensor/pecron_ADDON-TEST/voltage/config",
                                    "homeassistant/switch/pecron_ADDON-TEST/ac/config",
                                    "homeassistant/switch/pecron_ADDON-TEST/dc/config",
                                ] {
                                    assert!(
                                        discovery_topics.contains(topic),
                                        "missing active discovery before command subscriptions: {topic}",
                                    );
                                }
                            }
                            command_subscribed = true;
                            if connection_number == 1 {
                                send_publish_shared(&writer, command_topic, "OFF", true).await?;
                                send_publish_shared(&writer, command_topic, "ON", false).await?;
                            }
                        }
                        if topics.contains(state_topic) {
                            state_subscribed = true;
                            state_subscribed_at = Some(tokio::time::Instant::now());
                            // Exercise the retained-delivery window: the
                            // first connection arrives within the settle
                            // window. On reconnect, the retained PUBLISH lands
                            // after the 2s bound: prior-session delivery must
                            // not satisfy this connection's wait, and the late
                            // seed must repair the retained state publication.
                            let retained_delay = if connection_number == 1 {
                                Duration::from_millis(350)
                            } else {
                                Duration::from_millis(2_200)
                            };
                            let writer = writer.clone();
                            let state_topic = state_topic.to_owned();
                            let retained_delivery_sent = retained_delivery_sent.clone();
                            let subscribed_at = state_subscribed_at
                                .expect("state subscription timestamp was just recorded");
                            let timeout_replay_receiver = if connection_number == 2 {
                                timeout_replay_receiver.take()
                            } else {
                                None
                            };
                            tokio::spawn(async move {
                                // On reconnect, release the retained snapshot
                                // only after the reader has actually consumed
                                // the timeout replay. This prevents scheduler
                                // stalls from making the delivery flag race
                                // ahead of an already-buffered client packet.
                                if let Some(receiver) = timeout_replay_receiver {
                                    let _ = receiver.await;
                                }
                                let elapsed = subscribed_at.elapsed();
                                if elapsed < retained_delay {
                                    tokio::time::sleep(retained_delay - elapsed).await;
                                }
                                // Upstream ignores a live echo and seeds only
                                // from the retained copy that follows it.
                                let _ = send_publish_shared(
                                    &writer,
                                    &state_topic,
                                    r#"{"temperature":99,"live_echo_only":"wrong"}"#,
                                    false,
                                )
                                .await;
                                let retained_payload = if connection_number == 1 {
                                    r#"{"device_status_hm":"Charging","temperature":32,"voltage":56.7,"live_echo_only":"retained"}"#
                                } else {
                                    r#"{"device_status_hm":"Charging","temperature":32,"voltage":56.7,"live_echo_only":"retained","reconnect_marker":"new-retained"}"#
                                };
                                // Set before writing: no response containing
                                // the retained-only marker can reach the
                                // broker before this point.
                                retained_delivery_sent.store(true, Ordering::Release);
                                let _ = send_publish_shared(
                                    &writer,
                                    &state_topic,
                                    retained_payload,
                                    true,
                                )
                                .await;
                            });
                        }
                    }
                    10 => {
                        let (packet_id, topics) = unsubscribe_topics(&body)?;
                        write_packet_shared(&writer, 0xb0, &packet_id.to_be_bytes()).await?;
                        if topics.contains(state_topic) {
                            if !retained_delivery_sent.load(Ordering::Acquire) {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "state subscription was removed before current retained delivery",
                                ));
                            }
                            state_unsubscribed = true;
                        }
                    }
                    14 if connection_number == 2 => {
                        let _ = shutdown_seen.send(());
                        return Ok(());
                    }
                    _ => {}
                }
                if !discovery_topics.is_empty()
                    && command_subscribed
                    && bridge_online_seen
                    && state_subscribed
                    && state_unsubscribed
                    && state_replayed
                {
                    if saturate_replay {
                        assert_eq!(
                            subscribed_commands,
                            HashSet::from([
                                command_topic.into(),
                                "pecron/ADDON-TEST/dc/set".into(),
                                "pecron/ADDON-TEST/auto_light_flag_as/set".into(),
                            ]),
                        );
                    }
                    if connection_number == 1 {
                        // Drop the first connection after the service processed the command. This
                        // forces rumqttc through its reconnect path before the second handshake.
                        tokio::time::sleep(Duration::from_millis(150)).await;
                        break;
                    }
                    if let Some(sender) = replay_seen.take() {
                        let _ = sender.send(());
                    }
                }
            }
        }
        Ok(())
    }

    async fn fake_mqtt_availability_broker(
        listener: TcpListener,
        will_sender: oneshot::Sender<(String, Vec<u8>, u8, bool)>,
        online_sender: oneshot::Sender<()>,
        shutdown_sender: oneshot::Sender<()>,
    ) -> io::Result<Vec<(String, String, u8, bool)>> {
        let mut online_sender = Some(online_sender);
        let (mut stream, _) = listener.accept().await?;
        let (header, connect_body) = read_packet(&mut stream).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "first packet was not CONNECT",
            ));
        }
        let will = mqtt_connect_last_will(&connect_body)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "CONNECT packet omitted its Will",
            )
        })?;
        let _ = will_sender.send(will);
        write_packet(&mut stream, 0x20, &[0, 0]).await?;

        let mut messages = Vec::new();
        loop {
            let (header, body) = read_packet(&mut stream).await?;
            match header >> 4 {
                3 => {
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let topic =
                        String::from_utf8(body[2..2 + topic_length].to_vec()).map_err(|_| {
                            io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 topic")
                        })?;
                    let qos = (header >> 1) & 0x03;
                    let retained = header & 1 != 0;
                    let packet_id_offset = 2 + topic_length;
                    let payload_offset = packet_id_offset + if qos == 0 { 0 } else { 2 };
                    let payload = String::from_utf8(
                        body.get(payload_offset..)
                            .ok_or_else(|| {
                                io::Error::new(io::ErrorKind::InvalidData, "short payload")
                            })?
                            .to_vec(),
                    )
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 payload"))?;
                    if topic == "pecron/bridge/availability" && payload == "online" {
                        if let Some(sender) = online_sender.take() {
                            let _ = sender.send(());
                        }
                    }
                    messages.push((topic, payload, qos, retained));
                    if qos == 1 {
                        write_packet(
                            &mut stream,
                            0x40,
                            body.get(packet_id_offset..packet_id_offset + 2)
                                .ok_or_else(|| {
                                    io::Error::new(io::ErrorKind::InvalidData, "short PUBACK id")
                                })?,
                        )
                        .await?;
                    }
                }
                8 => {
                    let (packet_id, topics) = subscribe_topics(&body)?;
                    let mut ack = packet_id.to_be_bytes().to_vec();
                    ack.extend(vec![0; topics.len()]);
                    write_packet(&mut stream, 0x90, &ack).await?;
                }
                14 => {
                    let _ = shutdown_sender.send(());
                    return Ok(messages);
                }
                _ => {}
            }
        }
    }

    async fn fake_mqtt_broker_withheld_suback(
        listener: TcpListener,
        online_sender: oneshot::Sender<(u8, bool)>,
        state_sender: oneshot::Sender<(u8, bool)>,
        device_sender: oneshot::Sender<(u8, bool)>,
        rejected_sender: oneshot::Sender<()>,
        shutdown_sender: oneshot::Sender<()>,
    ) -> io::Result<()> {
        let state_topic = "pecron/MISSING-SUBACK/state";
        let (mut stream, _) = listener.accept().await?;
        let (header, _) = read_packet(&mut stream).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected CONNECT",
            ));
        }
        write_packet(&mut stream, 0x20, &[0, 0]).await?;
        let mut command_subscriptions = 0;
        let mut later_subscription = false;
        let mut online_sender = Some(online_sender);
        let mut state_sender = Some(state_sender);
        let mut device_sender = Some(device_sender);
        let mut rejected_sender = Some(rejected_sender);
        loop {
            let (header, body) = read_packet(&mut stream).await?;
            match header >> 4 {
                3 => {
                    let topic = mqtt_topic(&body).await?;
                    let qos = (header >> 1) & 0x03;
                    let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let packet_id_offset = 2 + topic_len;
                    let payload_offset = packet_id_offset + if qos == 0 { 0 } else { 2 };
                    let payload = body.get(payload_offset..).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH")
                    })?;
                    if qos == 1 {
                        write_packet(
                            &mut stream,
                            0x40,
                            body.get(packet_id_offset..packet_id_offset + 2)
                                .ok_or_else(|| {
                                    io::Error::new(io::ErrorKind::InvalidData, "short PUBACK")
                                })?,
                        )
                        .await?;
                    }
                    if topic == "pecron/bridge/availability"
                        && payload == b"online"
                        && (qos != 1 || header & 1 == 0)
                    {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "bridge online was not retained QoS 1",
                        ));
                    }
                    if topic == "pecron/bridge/availability"
                        && payload == b"online"
                        && later_subscription
                    {
                        if let Some(sender) = online_sender.take() {
                            let _ = sender.send((qos, header & 1 != 0));
                        }
                    }
                    if topic == state_topic {
                        if qos != 1 || header & 1 == 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "device state was not retained QoS 1",
                            ));
                        }
                        if let Some(sender) = state_sender.take() {
                            let _ = sender.send((qos, header & 1 != 0));
                        }
                    }
                    if topic == "pecron/MISSING-SUBACK/availability" {
                        if qos != 1 || header & 1 == 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "device availability was not retained QoS 1",
                            ));
                        }
                        if let Some(sender) = device_sender.take() {
                            let _ = sender.send((qos, header & 1 != 0));
                        }
                    }
                }
                8 => {
                    let (packet_id, topics) = subscribe_topics(&body)?;
                    if topics.contains(state_topic) {
                        let mut ack = packet_id.to_be_bytes().to_vec();
                        ack.extend(vec![0; topics.len()]);
                        write_packet(&mut stream, 0x90, &ack).await?;
                        continue;
                    }
                    command_subscriptions += 1;
                    if command_subscriptions == 1 {
                        // Deliberately omit a command SUBACK. The next
                        // subscription must still be sent and retained
                        // availability must not wait for this packet forever.
                        continue;
                    }
                    if command_subscriptions == 2 {
                        // A rejected command SUBACK is also nonfatal. Prove a
                        // later subscription is sent and acknowledged.
                        let mut ack = packet_id.to_be_bytes().to_vec();
                        ack.extend(vec![0x80; topics.len()]);
                        write_packet(&mut stream, 0x90, &ack).await?;
                        if let Some(sender) = rejected_sender.take() {
                            let _ = sender.send(());
                        }
                        continue;
                    }
                    later_subscription = true;
                    let mut ack = packet_id.to_be_bytes().to_vec();
                    ack.extend(vec![0; topics.len()]);
                    write_packet(&mut stream, 0x90, &ack).await?;
                }
                14 => {
                    let _ = shutdown_sender.send(());
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    async fn fake_mqtt_broker_rejecting_state_suback(
        listener: TcpListener,
        rejected_sender: oneshot::Sender<()>,
        state_sender: oneshot::Sender<Vec<u8>>,
        availability_sender: oneshot::Sender<String>,
        shutdown_sender: oneshot::Sender<()>,
    ) -> io::Result<()> {
        let (mut stream, _) = listener.accept().await?;
        let (header, _) = read_packet(&mut stream).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected CONNECT",
            ));
        }
        write_packet(&mut stream, 0x20, &[0, 0]).await?;
        let state_topic = "pecron/REJECT-STATE/state";
        let availability_topic = "pecron/REJECT-STATE/availability";
        let mut rejected_sender = Some(rejected_sender);
        let mut state_sender = Some(state_sender);
        let mut availability_sender = Some(availability_sender);
        loop {
            let (header, body) = read_packet(&mut stream).await?;
            match header >> 4 {
                3 => {
                    let topic = mqtt_topic(&body).await?;
                    let qos = (header >> 1) & 0x03;
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let packet_id_offset = 2 + topic_length;
                    let payload_offset = packet_id_offset + if qos == 0 { 0 } else { 2 };
                    let payload = body.get(payload_offset..).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH")
                    })?;
                    if topic == state_topic {
                        if let Some(sender) = state_sender.take() {
                            let _ = sender.send(payload.to_vec());
                        }
                    }
                    if topic == availability_topic && payload == b"online" {
                        if let Some(sender) = availability_sender.take() {
                            let _ = sender.send(String::from_utf8_lossy(payload).into_owned());
                        }
                    }
                    if qos == 1 {
                        write_packet(
                            &mut stream,
                            0x40,
                            body.get(packet_id_offset..packet_id_offset + 2)
                                .ok_or_else(|| {
                                    io::Error::new(io::ErrorKind::InvalidData, "short PUBACK")
                                })?,
                        )
                        .await?;
                    }
                }
                8 => {
                    let (packet_id, topics) = subscribe_topics(&body)?;
                    let mut ack = packet_id.to_be_bytes().to_vec();
                    if topics.contains(state_topic) {
                        ack.push(0x80);
                        write_packet(&mut stream, 0x90, &ack).await?;
                        if let Some(sender) = rejected_sender.take() {
                            let _ = sender.send(());
                        }
                    } else {
                        ack.extend(vec![0; topics.len()]);
                        write_packet(&mut stream, 0x90, &ack).await?;
                    }
                }
                14 => {
                    let _ = shutdown_sender.send(());
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    async fn fake_mqtt_abrupt_lwt_broker(
        listener: TcpListener,
    ) -> io::Result<(String, Vec<u8>, u8, bool)> {
        let (mut stream, _) = listener.accept().await?;
        let (header, connect_body) = read_packet(&mut stream).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "first packet was not CONNECT",
            ));
        }
        let will = mqtt_connect_last_will(&connect_body)?.ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                "CONNECT packet omitted its Will",
            )
        })?;
        write_packet(&mut stream, 0x20, &[0, 0]).await?;
        loop {
            match read_packet(&mut stream).await {
                Ok((header, _)) if header >> 4 == 14 => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "client sent DISCONNECT instead of losing the connection",
                    ));
                }
                Ok(_) => {}
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset
                    ) =>
                {
                    // Model the broker applying the CONNECT Will to its
                    // retained store after unexpected loss, then deliver that
                    // retained record to a later subscriber.
                    let mut retained = HashMap::new();
                    if will.3 {
                        retained.insert(will.0.clone(), will.clone());
                    }
                    let (mut subscriber, _) = listener.accept().await?;
                    let (header, connect) = read_packet(&mut subscriber).await?;
                    if header >> 4 != 1 || mqtt_connect_last_will(&connect)?.is_some() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "retained-state subscriber sent an invalid CONNECT",
                        ));
                    }
                    write_packet(&mut subscriber, 0x20, &[0, 0]).await?;
                    let (header, request) = read_packet(&mut subscriber).await?;
                    if header >> 4 != 8 {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "retained-state subscriber did not send SUBSCRIBE",
                        ));
                    }
                    let (subscription_id, topics) = subscribe_topics(&request)?;
                    let mut suback = subscription_id.to_be_bytes().to_vec();
                    suback.extend(vec![1; topics.len()]);
                    write_packet(&mut subscriber, 0x90, &suback).await?;
                    let retained_will = retained
                        .into_values()
                        .find(|(topic, _, _, _)| topics.contains(topic))
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::NotFound,
                                "Will was not available from retained store",
                            )
                        })?;
                    let (topic, payload, qos, retain) = retained_will;
                    let mut publish = Vec::with_capacity(2 + topic.len() + payload.len() + 2);
                    publish.extend_from_slice(&(topic.len() as u16).to_be_bytes());
                    publish.extend_from_slice(topic.as_bytes());
                    let packet_id = 1_u16;
                    if qos > 0 {
                        publish.extend_from_slice(&packet_id.to_be_bytes());
                    }
                    publish.extend_from_slice(&payload);
                    let fixed_header = 0x30 | (qos << 1) | u8::from(retain);
                    write_packet(&mut subscriber, fixed_header, &publish).await?;
                    let (ack_header, ack_body) = read_packet(&mut subscriber).await?;
                    if ack_header >> 4 != 4 || ack_body.as_slice() != packet_id.to_be_bytes() {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "subscriber did not acknowledge retained QoS 1 Will",
                        ));
                    }
                    return Ok((topic, payload, qos, retain));
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn fake_mqtt_broker_fills_command_queue(
        listener: TcpListener,
        commands_sent: oneshot::Sender<()>,
        online_seen: oneshot::Sender<()>,
        shutdown_seen: oneshot::Sender<()>,
        send_malformed: bool,
    ) -> io::Result<Vec<(String, String, u8, bool)>> {
        let command_topic = "pecron/ADDON-FULL-COMMAND/ac/set";
        let mut commands_sent = Some(commands_sent);
        let mut online_seen = Some(online_seen);
        let mut messages = Vec::new();
        let (mut stream, _) = listener.accept().await?;
        loop {
            let (header, body) = read_packet(&mut stream).await?;
            match header >> 4 {
                1 => write_packet(&mut stream, 0x20, &[0, 0]).await?,
                3 => {
                    let topic = mqtt_topic(&body).await?;
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let qos = (header >> 1) & 0b11;
                    let packet_id_offset = 2 + topic_length;
                    let payload_offset = packet_id_offset + if qos == 0 { 0 } else { 2 };
                    let payload = String::from_utf8(
                        body.get(payload_offset..)
                            .ok_or_else(|| {
                                io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH payload")
                            })?
                            .to_vec(),
                    )
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 payload"))?;
                    if topic == "pecron/bridge/availability" && payload == "online" {
                        if let Some(sender) = online_seen.take() {
                            let _ = sender.send(());
                        }
                    }
                    messages.push((topic, payload, qos, header & 1 != 0));
                    if qos == 1 {
                        write_packet(
                            &mut stream,
                            0x40,
                            body.get(packet_id_offset..packet_id_offset + 2)
                                .ok_or_else(|| {
                                    io::Error::new(io::ErrorKind::InvalidData, "short PUBACK id")
                                })?,
                        )
                        .await?;
                    }
                }
                8 => {
                    let (packet_id, topics) = subscribe_topics(&body)?;
                    let mut ack = packet_id.to_be_bytes().to_vec();
                    ack.extend(vec![0; topics.len()]);
                    write_packet(&mut stream, 0x90, &ack).await?;
                    if topics.contains(command_topic) {
                        if send_malformed {
                            for (topic, retained) in [
                                ("pecron/ADDON-FULL-COMMAND/unknown", false),
                                ("other/ADDON-FULL-COMMAND/ac/set", false),
                                ("pecron//ac/set", false),
                                ("pecron/ADDON-FULL-COMMAND/ac/extra/set", false),
                                ("pecron/ADDON-FULL-COMMAND/state", false),
                                (command_topic, true),
                            ] {
                                send_publish(&mut stream, topic, "OFF", retained).await?;
                            }
                            let topic = "pecron/ADDON-FULL-COMMAND/ac/other";
                            let mut packet = (topic.len() as u16).to_be_bytes().to_vec();
                            packet.extend_from_slice(topic.as_bytes());
                            packet.push(0xff); // malformed UTF-8 on an out-of-scope topic
                            write_packet(&mut stream, 0x30, &packet).await?;
                        } else {
                            send_publish(&mut stream, command_topic, "OFF", false).await?;
                        }
                        send_publish(&mut stream, command_topic, "ON", false).await?;
                        if let Some(sender) = commands_sent.take() {
                            let _ = sender.send(());
                        }
                    }
                }
                14 => {
                    let _ = shutdown_seen.send(());
                    return Ok(messages);
                }
                _ => {}
            }
        }
    }

    async fn fake_mqtt_broker_times_out_cleanup_then_retries_after_reconnect(
        listener: TcpListener,
        cleanup_seen: oneshot::Sender<()>,
        first_window: oneshot::Sender<std::result::Result<(), String>>,
        reconnect: oneshot::Receiver<()>,
        replay_seen: oneshot::Sender<()>,
    ) -> io::Result<()> {
        let (mut first, _) = listener.accept().await?;
        let (header, _) = read_packet(&mut first).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected CONNECT",
            ));
        }
        write_packet(&mut first, 0x20, &[0, 0]).await?;
        let (header, body) = read_packet(&mut first).await?;
        if header >> 4 != 3 || (header >> 1) & 0b11 != 1 || header & 1 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "initial cleanup was not a retained QoS 1 PUBLISH",
            ));
        }
        let topic = mqtt_topic(&body).await?;
        let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let payload_offset = 2 + topic_length + 2;
        if !topic.starts_with("homeassistant/")
            || !topic.ends_with("/config")
            || body.get(payload_offset..) != Some(b"")
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "first publish was not an empty retained discovery tombstone",
            ));
        }
        let _ = cleanup_seen.send(());

        // Withhold PUBACK past the publisher's five-second confirmation
        // timeout. Any additional MQTT output here is premature replay.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        if let Ok(read) = tokio::time::timeout_at(deadline, read_packet(&mut first)).await {
            let (header, body) = match read {
                Ok(packet) => packet,
                Err(error) => {
                    let _ = first_window.send(Err(format!("broker read failed: {error}")));
                    return Err(error);
                }
            };
            let detail = if header >> 4 == 3 {
                mqtt_topic(&body)
                    .await
                    .unwrap_or_else(|_| "<bad topic>".into())
            } else if header >> 4 == 8 {
                "SUBSCRIBE".to_owned()
            } else {
                format!("packet type {}", header >> 4)
            };
            let message = format!("unexpected {detail} before cleanup PUBACK");
            let _ = first_window.send(Err(message.clone()));
            return Err(io::Error::new(io::ErrorKind::InvalidData, message));
        }
        let _ = first_window.send(Ok(()));
        reconnect
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "reconnect signal closed"))?;
        drop(first);

        let (mut second, _) = tokio::time::timeout(Duration::from_secs(10), listener.accept())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "client did not reconnect"))??;
        let (header, _) = read_packet(&mut second).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected reconnect CONNECT",
            ));
        }
        write_packet(&mut second, 0x20, &[0, 0]).await?;

        let mut cleanup_acknowledged = false;
        let mut active_config_seen = false;
        let mut deferred_port_seen = false;
        let mut deferred_pack_seen = false;
        let mut replay_seen = Some(replay_seen);
        loop {
            let (header, body) =
                tokio::time::timeout(Duration::from_secs(15), read_packet(&mut second))
                    .await
                    .map_err(|_| {
                        io::Error::new(io::ErrorKind::TimedOut, "replay did not complete")
                    })??;
            match header >> 4 {
                3 => {
                    let topic = mqtt_topic(&body).await?;
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let qos = (header >> 1) & 0b11;
                    let packet_id_offset = 2 + topic_length;
                    let payload_offset = packet_id_offset + if qos == 0 { 0 } else { 2 };
                    let payload = body.get(payload_offset..).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH payload")
                    })?;
                    let is_config =
                        topic.starts_with("homeassistant/") && topic.ends_with("/config");
                    if is_config && payload.is_empty() {
                        cleanup_acknowledged = true;
                    } else if is_config {
                        if !cleanup_acknowledged {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "active config preceded cleanup acknowledgement",
                            ));
                        }
                        active_config_seen = true;
                        deferred_port_seen |= topic.ends_with("gx16mf2_input_power/config");
                        deferred_pack_seen |= topic.ends_with("pack_0_voltage/config");
                    }
                    if qos == 1 {
                        write_packet(
                            &mut second,
                            0x40,
                            body.get(packet_id_offset..packet_id_offset + 2)
                                .ok_or_else(|| {
                                    io::Error::new(io::ErrorKind::InvalidData, "short PUBACK id")
                                })?,
                        )
                        .await?;
                    }
                }
                8 => {
                    let (packet_id, topics) = subscribe_topics(&body)?;
                    if topics.iter().any(|topic| topic.starts_with("pecron/")) {
                        if !active_config_seen
                            || !cleanup_acknowledged
                            || !deferred_port_seen
                            || !deferred_pack_seen
                        {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "command subscription preceded cleanup, active and deferred discovery",
                            ));
                        }
                        if let Some(sender) = replay_seen.take() {
                            let _ = sender.send(());
                        }
                    }
                    let mut ack = packet_id.to_be_bytes().to_vec();
                    ack.extend(vec![0; topics.len()]);
                    write_packet(&mut second, 0x90, &ack).await?;
                }
                12 => write_packet(&mut second, 0xd0, &[]).await?,
                14 => return Ok(()),
                _ => {}
            }
        }
    }

    async fn fake_mqtt_broker_drops_before_initial_discovery_tombstone_ack(
        listener: TcpListener,
        replay_seen: oneshot::Sender<()>,
        shutdown_seen: oneshot::Sender<()>,
    ) -> io::Result<()> {
        let (mut first, _) = listener.accept().await?;
        let (header, _) = read_packet(&mut first).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "first packet was not CONNECT",
            ));
        }
        write_packet(&mut first, 0x20, &[0, 0]).await?;
        let (header, body) = read_packet(&mut first).await?;
        if header >> 4 != 3 || (header >> 1) & 0b11 != 1 || header & 1 == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "startup discovery cleanup was not a retained QoS 1 publish",
            ));
        }
        let topic = mqtt_topic(&body).await?;
        let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
        let payload_offset = 2 + topic_length + 2;
        if !topic.starts_with("homeassistant/")
            || !topic.ends_with("/config")
            || body.get(payload_offset..) != Some(b"")
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "first startup discovery message was not an empty config tombstone",
            ));
        }
        // Simulate a broker drop after receiving the tombstone but before it
        // can acknowledge/persist it. The bridge must leave cleanup pending.
        drop(first);

        let (mut second, _) = tokio::time::timeout(Duration::from_secs(8), listener.accept())
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no broker reconnect"))??;
        let (header, _) = read_packet(&mut second).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reconnected session did not start with CONNECT",
            ));
        }
        write_packet(&mut second, 0x20, &[0, 0]).await?;
        let mut saw_tombstone = false;
        let mut saw_config = false;
        loop {
            let packet = if saw_tombstone && saw_config {
                match tokio::time::timeout(Duration::from_millis(300), read_packet(&mut second))
                    .await
                {
                    Ok(packet) => packet?,
                    Err(_) => {
                        let _ = replay_seen.send(());
                        break;
                    }
                }
            } else {
                read_packet(&mut second).await?
            };
            let (header, body) = packet;
            match header >> 4 {
                3 => {
                    let topic = mqtt_topic(&body).await?;
                    if topic.starts_with("synthetic/lost/") {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "clean reconnect replayed an old collided publish",
                        ));
                    }
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let qos = (header >> 1) & 0b11;
                    let packet_id_offset = 2 + topic_length;
                    let payload_offset = packet_id_offset + if qos > 0 { 2 } else { 0 };
                    let payload = body.get(payload_offset..).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH payload")
                    })?;
                    if qos == 1 {
                        write_packet(
                            &mut second,
                            0x40,
                            body.get(packet_id_offset..packet_id_offset + 2)
                                .ok_or_else(|| {
                                    io::Error::new(io::ErrorKind::InvalidData, "short packet id")
                                })?,
                        )
                        .await?;
                    }
                    if topic.starts_with("homeassistant/") && topic.ends_with("/config") {
                        if payload.is_empty() {
                            saw_tombstone = true;
                        } else {
                            if !saw_tombstone {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "active discovery config replayed before cleanup retry",
                                ));
                            }
                            saw_config = true;
                        }
                    }
                }
                14 => {
                    let _ = shutdown_seen.send(());
                    return Ok(());
                }
                _ => {}
            }
            if saw_tombstone && saw_config {
                // Continue ACKing retained configs until a quiet period proves
                // the replay queue has drained, then notify the test.
            }
        }
        loop {
            let (header, body) = read_packet(&mut second).await?;
            match header >> 4 {
                3 if (header >> 1) & 0b11 == 1 => {
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let packet_id_offset = 2 + topic_length;
                    let packet_id = body
                        .get(packet_id_offset..packet_id_offset + 2)
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "short QoS 1 PUBLISH packet identifier after replay",
                            )
                        })?;
                    write_packet(&mut second, 0x40, packet_id).await?; // PUBACK
                }
                14 => {
                    let _ = shutdown_seen.send(());
                    return Ok(());
                }
                _ => {}
            }
        }
    }

    async fn fake_mqtt_broker_holds_bridge_offline_puback(
        listener: TcpListener,
        online_seen: oneshot::Sender<()>,
        pending_seen: oneshot::Sender<()>,
        release_puback: oneshot::Receiver<()>,
    ) -> io::Result<Vec<(String, String, u8, bool)>> {
        let (mut stream, _) = listener.accept().await?;
        let mut online_seen = Some(online_seen);
        let mut pending_seen = Some(pending_seen);
        let mut release_puback = Some(release_puback);
        let mut messages = Vec::new();
        loop {
            let (header, body) = read_packet(&mut stream).await?;
            match header >> 4 {
                1 => write_packet(&mut stream, 0x20, &[0, 0]).await?,
                3 => {
                    let topic = mqtt_topic(&body).await?;
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let qos = (header >> 1) & 0b11;
                    let packet_id_offset = 2 + topic_length;
                    let payload_offset = packet_id_offset + if qos == 0 { 0 } else { 2 };
                    let payload = String::from_utf8(
                        body.get(payload_offset..)
                            .ok_or_else(|| {
                                io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH payload")
                            })?
                            .to_vec(),
                    )
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 payload"))?;
                    messages.push((topic.clone(), payload.clone(), qos, header & 1 != 0));
                    if topic == "pecron/bridge/availability" && payload == "online" {
                        if let Some(sender) = online_seen.take() {
                            let _ = sender.send(());
                        }
                    }
                    let is_pending_offline =
                        topic == "pecron/bridge/availability" && payload == "offline";
                    if is_pending_offline {
                        if qos != 1 || header & 1 == 0 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "pending bridge-offline publication must be retained QoS 1",
                            ));
                        }
                        if let Some(sender) = pending_seen.take() {
                            let _ = sender.send(());
                        }
                        if let Some(release) = release_puback.take() {
                            release.await.map_err(|_| {
                                io::Error::new(
                                    io::ErrorKind::BrokenPipe,
                                    "test did not release the pending bridge PUBACK",
                                )
                            })?;
                        }
                    }
                    if qos == 1 {
                        let packet_id = body
                            .get(packet_id_offset..packet_id_offset + 2)
                            .ok_or_else(|| {
                                io::Error::new(io::ErrorKind::InvalidData, "short PUBACK id")
                            })?;
                        write_packet(&mut stream, 0x40, packet_id).await?;
                    }
                }
                8 => {
                    let (packet_id, topics) = subscribe_topics(&body)?;
                    let mut ack = packet_id.to_be_bytes().to_vec();
                    ack.extend(vec![0; topics.len()]);
                    write_packet(&mut stream, 0x90, &ack).await?;
                }
                14 => return Ok(messages),
                _ => {}
            }
        }
    }

    async fn fake_mqtt_broker_during_shutdown_retry(
        listener: TcpListener,
        shutdown_seen: oneshot::Sender<()>,
    ) -> io::Result<()> {
        let (mut first, _) = listener.accept().await?;
        let (header, _) = read_packet(&mut first).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "first packet was not CONNECT",
            ));
        }
        write_packet(&mut first, 0x20, &[0, 0]).await?;
        drop(first);

        let (mut second, _) = listener.accept().await?;
        let (header, _) = read_packet(&mut second).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reconnected session did not start with CONNECT",
            ));
        }
        write_packet(&mut second, 0x20, &[0, 0]).await?;
        loop {
            let (header, _) = read_packet(&mut second).await?;
            if header >> 4 == 14 {
                let _ = shutdown_seen.send(());
                return Ok(());
            }
        }
    }

    async fn fake_mqtt_broker_rejects_then_accepts(
        listener: Arc<TcpListener>,
        replay_seen: oneshot::Sender<()>,
        shutdown_seen: oneshot::Sender<()>,
    ) -> io::Result<()> {
        let (mut rejected, _) = listener.accept().await?;
        let (header, _) = read_packet(&mut rejected).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "first packet was not CONNECT",
            ));
        }
        // MQTT 3.1.1 CONNACK with "not authorized". rumqttc reports this as a
        // connection error, so the add-on must not replay or subscribe yet.
        write_packet(&mut rejected, 0x20, &[0, 5]).await?;
        match tokio::time::timeout(Duration::from_millis(300), read_packet(&mut rejected)).await {
            Ok(Ok((header, _))) if matches!(header >> 4, 3 | 8) => {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "rejected CONNACK caused publish or subscription traffic",
                ));
            }
            _ => {}
        }
        drop(rejected);

        let (mut accepted, _) = tokio::time::timeout(Duration::from_secs(6), listener.accept())
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "no reconnect after rejection")
            })??;
        let (header, _) = read_packet(&mut accepted).await?;
        if header >> 4 != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "reconnected session did not start with CONNECT",
            ));
        }
        write_packet(&mut accepted, 0x20, &[0, 0]).await?;

        let mut first_publish = true;
        let mut discovery_seen = false;
        let mut command_subscribed = false;
        loop {
            let (header, body) = read_packet(&mut accepted).await?;
            match header >> 4 {
                3 => {
                    let topic = mqtt_topic(&body).await?;
                    let topic_length = usize::from(u16::from_be_bytes([body[0], body[1]]));
                    let qos = (header >> 1) & 0b11;
                    let packet_id_offset = 2 + topic_length;
                    let payload_offset = packet_id_offset + if qos > 0 { 2 } else { 0 };
                    let payload = body.get(payload_offset..).ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "short PUBLISH payload")
                    })?;
                    if first_publish {
                        if !topic.starts_with("homeassistant/")
                            || !topic.ends_with("/config")
                            || !payload.is_empty()
                            || header & 1 == 0
                            || qos != 1
                        {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "first accepted publish was not a retained QoS 1 discovery tombstone",
                            ));
                        }
                        first_publish = false;
                    }
                    if topic.starts_with("homeassistant/") && topic.ends_with("/config") {
                        discovery_seen |= !payload.is_empty();
                    }
                    if qos == 1 {
                        if body.len() < packet_id_offset + 2 {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "short QoS 1 PUBLISH packet identifier",
                            ));
                        }
                        write_packet(
                            &mut accepted,
                            0x40,
                            &body[packet_id_offset..packet_id_offset + 2],
                        )
                        .await?;
                    }
                }
                8 => {
                    let (packet_id, topics) = subscribe_topics(&body)?;
                    let mut ack = packet_id.to_be_bytes().to_vec();
                    ack.extend(vec![0; topics.len()]);
                    write_packet(&mut accepted, 0x90, &ack).await?;
                    command_subscribed |= topics.contains("pecron/ADDON-REJECT/ac/set");
                }
                14 => {
                    let _ = shutdown_seen.send(());
                    return Ok(());
                }
                _ => {}
            }
            if discovery_seen && command_subscribed {
                let _ = replay_seen.send(());
                // Keep the accepted connection alive until the test requests
                // shutdown, then observe the client's graceful DISCONNECT.
                loop {
                    let (header, _) = read_packet(&mut accepted).await?;
                    if header >> 4 == 14 {
                        let _ = shutdown_seen.send(());
                        return Ok(());
                    }
                }
            }
        }
    }

    #[test]
    fn mqtt_transport_uses_verified_tls_and_the_correct_default_port_when_enabled() {
        let config = unofficial_pecron_api_rs::HomeAssistantConfig {
            enabled: true,
            mqtt_host: Some("broker.example.test".into()),
            mqtt_tls: true,
            ..unofficial_pecron_api_rs::HomeAssistantConfig::default()
        };
        let options = home_assistant_mqtt_options(&config, "test-client").unwrap();
        assert_eq!(
            options.broker().tcp_address(),
            Some(("broker.example.test", 8883))
        );
        assert!(matches!(options.transport(), Transport::Tls(_)));

        let explicit = unofficial_pecron_api_rs::HomeAssistantConfig {
            mqtt_port: Some(8884),
            ..config
        };
        assert_eq!(
            home_assistant_mqtt_options(&explicit, "test-client")
                .unwrap()
                .broker()
                .tcp_address(),
            Some(("broker.example.test", 8884))
        );
    }

    #[tokio::test]
    async fn mqtt_optional_credentials_use_the_expected_connect_fields() {
        tokio::time::timeout(Duration::from_secs(3), async {
            for (fields, expected_user, expected_password) in [
                (json!({}), None, None),
                (json!({"mqtt_user": "", "mqtt_password": ""}), None, None),
                (json!({"mqtt_password": "unsent-orphan"}), None, None),
                (
                    json!({"mqtt_user": "", "mqtt_password": "unsent-orphan"}),
                    None,
                    None,
                ),
                (json!({"mqtt_user": "station"}), Some("station"), Some("")),
                (
                    json!({"mqtt_user": "station", "mqtt_password": ""}),
                    Some("station"),
                    Some(""),
                ),
                (
                    json!({"mqtt_username": "station", "mqtt_password": "synthetic-test-password"}),
                    Some("station"),
                    Some("synthetic-test-password"),
                ),
            ] {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let port = listener.local_addr().unwrap().port();
                let mut config = json!({
                    "transport": "local_only",
                    "devices": [{"product_key": "pk", "device_key": "dk"}],
                    "homeassistant": {"enabled": true, "mqtt_host": "127.0.0.1", "mqtt_port": port},
                });
                config["homeassistant"]
                    .as_object_mut()
                    .unwrap()
                    .extend(fields.as_object().unwrap().clone());
                let options =
                    AddonOptions::parse_json(&serde_json::to_vec(&config).unwrap()).unwrap();
                let options = home_assistant_mqtt_options(
                    &options.config().home_assistant,
                    "optional-broker-credentials",
                )
                .unwrap();
                let (_client, mut event_loop) = AsyncClient::new(options, 4);
                let broker = async {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let (header, body) = read_packet(&mut stream).await.unwrap();
                    assert_eq!(header >> 4, 1);
                    assert!(mqtt_connect_last_will(&body).unwrap().is_some());
                    let flags = body[7];
                    let mut cursor = 10;
                    for _ in 0..3 {
                        read_mqtt_string(&body, &mut cursor).unwrap(); // client ID, Will topic and payload
                    }
                    let username =
                        (flags & 0x80 != 0).then(|| read_mqtt_string(&body, &mut cursor).unwrap());
                    let password =
                        (flags & 0x40 != 0).then(|| read_mqtt_string(&body, &mut cursor).unwrap());
                    assert_eq!(username.as_deref(), expected_user.map(str::as_bytes));
                    assert_eq!(password.as_deref(), expected_password.map(str::as_bytes));
                    assert_eq!(cursor, body.len());
                    write_packet(&mut stream, 0x20, &[0, 0]).await.unwrap();
                };
                let (event, ()) = tokio::join!(event_loop.poll(), broker);
                assert!(matches!(
                    event.unwrap(),
                    Event::Incoming(Incoming::ConnAck(_))
                ));
            }
        })
        .await
        .expect("local broker sees each CONNECT packet");
    }

    #[tokio::test]
    async fn mqtt_bridge_lwt_and_graceful_availability_are_retained_qos1() {
        verify_mqtt_availability_during_addon_shutdown(false).await;
    }

    #[tokio::test]
    async fn mqtt_cleanup_on_monitor_join_error() {
        verify_mqtt_availability_during_addon_shutdown(true).await;
    }

    async fn verify_mqtt_availability_during_addon_shutdown(monitor_panics: bool) {
        tokio::time::timeout(Duration::from_secs(12), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (will_sender, will_receiver) = oneshot::channel();
            let (online_sender, online_receiver) = oneshot::channel();
            let (shutdown_sender, shutdown_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_availability_broker(
                listener,
                will_sender,
                online_sender,
                shutdown_sender,
            ));

            let ha = unofficial_pecron_api_rs::HomeAssistantConfig {
                enabled: true,
                mqtt_host: Some("127.0.0.1".into()),
                mqtt_port: Some(address.port()),
                ..unofficial_pecron_api_rs::HomeAssistantConfig::default()
            };
            let options = home_assistant_mqtt_options(&ha, "availability-contract-test").unwrap();
            let (client, event_loop) = AsyncClient::new(options, 4096);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publisher = Arc::new(publisher);
            let publish_acks = publisher.acks.clone();
            let stop_replay = publish_acks.stop_replay.clone();
            let device = Device {
                device_name: "Availability test station".into(),
                product_key: "PRODUCT-AVAILABILITY-TEST".into(),
                device_key: "AVAILABILITY-TEST".into(),
                ..Device::default()
            };
            let mut bridge =
                HomeAssistantBridge::new(publisher, HomeAssistantMqttConfig::default()).unwrap();
            bridge.register_device(&device, &[]).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (command_sender, _command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge.clone(),
                (publish_acks, publish_requests),
                vec![device.device_key.clone()],
                command_sender,
                shutdown_service,
                || {},
            ));

            let will = tokio::time::timeout(Duration::from_secs(3), will_receiver)
                .await
                .expect("broker received CONNECT Will")
                .expect("fake broker returned Will metadata");
            assert_eq!(will.0, "pecron/bridge/availability");
            assert_eq!(will.1, b"offline");
            assert_eq!(will.2, 1);
            assert!(will.3);

            tokio::time::timeout(Duration::from_secs(8), online_receiver)
                .await
                .expect("bridge publishes online after accepted CONNACK")
                .expect("fake broker saw retained online state");
            let (monitor_stop, mut monitor_receiver) = watch::channel(false);
            let monitor_task = tokio::spawn(async move {
                if monitor_panics {
                    panic!("synthetic internal monitor panic");
                }
                monitor_receiver.wait_for(|stop| *stop).await.unwrap();
                Ok(())
            });
            if !monitor_panics {
                monitor_stop.send(true).unwrap();
            }
            let monitor_result = monitor_task.await;
            let result = finish_addon_runtime(
                monitor_result, &bridge, stop_replay, shutdown, service, None,
            )
            .await;
            if monitor_panics {
                assert!(matches!(result, Err(PecronError::Transport(reason)) if reason == "monitor task failed"));
            } else {
                result.unwrap();
            }
            shutdown_receiver.await.expect("fake broker saw graceful DISCONNECT");
            let messages = broker.await.unwrap().unwrap();
            assert!(messages.iter().any(|(topic, payload, qos, retained)| {
                topic == "pecron/bridge/availability"
                    && payload == "online"
                    && *qos == 1
                    && *retained
            }));
            assert!(messages.iter().any(|(topic, payload, qos, retained)| {
                topic == "pecron/bridge/availability"
                    && payload == "offline"
                    && *qos == 1
                    && *retained
            }));
        })
        .await
        .expect("bridge MQTT availability lifecycle completes within the deadline");
    }

    #[tokio::test]
    async fn mqtt_abrupt_client_loss_uses_the_retained_offline_lwt() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let broker = tokio::spawn(fake_mqtt_abrupt_lwt_broker(listener));
        let ha = unofficial_pecron_api_rs::HomeAssistantConfig {
            enabled: true,
            mqtt_host: Some("127.0.0.1".into()),
            mqtt_port: Some(address.port()),
            ..unofficial_pecron_api_rs::HomeAssistantConfig::default()
        };
        let options = home_assistant_mqtt_options(&ha, "abrupt-lwt-contract-test").unwrap();
        let (client, mut event_loop) = AsyncClient::new(options, 8);
        let (connected_sender, connected_receiver) = oneshot::channel();
        let event_task = tokio::spawn(async move {
            let mut connected_sender = Some(connected_sender);
            loop {
                match event_loop.poll().await {
                    Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                        if let Some(sender) = connected_sender.take() {
                            let _ = sender.send(());
                        }
                    }
                    Ok(_) => {}
                    Err(_) => return,
                }
            }
        });
        tokio::time::timeout(Duration::from_secs(3), connected_receiver)
            .await
            .expect("fake broker accepted the MQTT client")
            .expect("event loop observed CONNACK");

        // Dropping the event loop closes the socket without MQTT DISCONNECT.
        event_task.abort();
        let _ = event_task.await;
        drop(client);
        let retained_delivery = tokio::time::timeout(Duration::from_secs(3), async {
            let mut subscriber = TcpStream::connect(address).await.unwrap();
            let mut connect = vec![0, 4, b'M', b'Q', b'T', b'T', 4, 0, 0, 30];
            let client_id = b"retained-will-subscriber";
            connect.extend_from_slice(&(client_id.len() as u16).to_be_bytes());
            connect.extend_from_slice(client_id);
            write_packet(&mut subscriber, 0x10, &connect).await.unwrap();
            let (header, connack) = read_packet(&mut subscriber).await.unwrap();
            assert_eq!(header >> 4, 2);
            assert_eq!(connack, [0, 0]);

            let topic = "pecron/bridge/availability";
            let mut request = 1_u16.to_be_bytes().to_vec();
            request.extend_from_slice(&(topic.len() as u16).to_be_bytes());
            request.extend_from_slice(topic.as_bytes());
            request.push(1);
            write_packet(&mut subscriber, 0x82, &request).await.unwrap();
            let (header, suback) = read_packet(&mut subscriber).await.unwrap();
            assert_eq!(header >> 4, 9);
            assert_eq!(suback, [0, 1, 1]);

            let (header, message) = read_packet(&mut subscriber).await.unwrap();
            let qos = (header >> 1) & 0b11;
            let retained = header & 1 != 0;
            let message_topic = mqtt_topic(&message).await.unwrap();
            let topic_length = usize::from(u16::from_be_bytes([message[0], message[1]]));
            let packet_id_offset = 2 + topic_length;
            let packet_id =
                u16::from_be_bytes([message[packet_id_offset], message[packet_id_offset + 1]]);
            let payload = message[packet_id_offset + 2..].to_vec();
            assert_eq!(qos, 1);
            write_packet(&mut subscriber, 0x40, &packet_id.to_be_bytes())
                .await
                .unwrap();
            Ok::<_, io::Error>((message_topic, payload, qos, retained))
        })
        .await
        .expect("fake subscriber receives the retained Will after abrupt loss")
        .unwrap();
        let broker_delivery = tokio::time::timeout(Duration::from_secs(3), broker)
            .await
            .expect("fake broker detected abrupt client loss")
            .expect("fake broker task joins")
            .expect("fake broker stored and delivered the Will");
        assert_eq!(broker_delivery.0, "pecron/bridge/availability");
        assert_eq!(broker_delivery.1, b"offline");
        assert_eq!(broker_delivery.2, 1);
        assert!(broker_delivery.3);
        assert_eq!(retained_delivery.0, "pecron/bridge/availability");
        assert_eq!(retained_delivery.1, b"offline");
        assert_eq!(retained_delivery.2, 1);
        assert!(retained_delivery.3);
    }

    #[tokio::test]
    async fn mqtt_lifecycle_replays_discovery_rejects_retained_commands_and_shuts_down() {
        verify_mqtt_lifecycle(false, false).await;
    }

    #[tokio::test]
    async fn ha_mqtt_replay_drains_saturated_queue_on_connection_and_reconnect() {
        verify_mqtt_lifecycle(false, true).await;
    }

    #[tokio::test]
    async fn ha_mqtt_replay_can_shut_down_while_publish_admission_is_pending() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let (first_config, config_seen) = oneshot::channel();
            let (release_window, wait_for_shutdown) = oneshot::channel();
            let broker = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                assert_eq!(read_packet(&mut stream).await.unwrap().0 >> 4, 1);
                write_packet(&mut stream, 0x20, &[0, 0]).await.unwrap();
                let (header, body) = read_packet(&mut stream).await.unwrap();
                assert_eq!(header >> 4, 3);
                assert_ne!(header & 1, 0);
                let topic = mqtt_topic(&body).await.unwrap();
                assert!(topic.starts_with("homeassistant/") && topic.ends_with("/config"));
                first_config.send(()).unwrap();
                wait_for_shutdown.await.unwrap();
                write_packet(&mut stream, 0x40, &body[2 + topic.len()..4 + topic.len()])
                    .await
                    .unwrap();
                loop {
                    let (header, body) = read_packet(&mut stream).await.unwrap();
                    match header >> 4 {
                        3 => {
                            let topic = mqtt_topic(&body).await.unwrap();
                            write_packet(
                                &mut stream,
                                0x40,
                                &body[2 + topic.len()..4 + topic.len()],
                            )
                            .await
                            .unwrap();
                        }
                        8 => {
                            let (id, topics) = subscribe_topics(&body).unwrap();
                            assert_eq!(topics, HashSet::from(["test/queue-probe".into()]));
                            let [high, low] = id.to_be_bytes();
                            write_packet(&mut stream, 0x90, &[high, low, 0])
                                .await
                                .unwrap();
                        }
                        14 => return,
                        kind => panic!("unexpected MQTT packet type {kind}"),
                    }
                }
            });

            let mut options =
                MqttOptions::new("ha-replay-shutdown", Broker::tcp("127.0.0.1", port));
            options.set_inflight(1);
            let (client, event_loop) = AsyncClient::new(options, 1);
            let queue_probe = client.clone();
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publish_acks = publisher.acks.clone();
            let stop_replay = publish_acks.stop_replay.clone();
            let mut bridge = HomeAssistantBridge::new(
                Arc::new(publisher),
                HomeAssistantMqttConfig {
                    clear_discovery_on_connect: false,
                    ..HomeAssistantMqttConfig::default()
                },
            )
            .unwrap();
            let device = Device {
                device_name: "Replay test station".into(),
                product_key: "test-product".into(),
                device_key: "test-device".into(),
                ..Device::default()
            };
            bridge.register_device(&device, &[]).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (commands, _command_rx) = mpsc::channel(1);
            let (shutdown, shutdown_rx) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge.clone(),
                (publish_acks, publish_requests),
                vec![device.device_key],
                commands,
                shutdown_rx,
                || {},
            ));

            config_seen.await.unwrap();
            let _ = queue_probe.try_subscribe("test/queue-probe", QoS::AtMostOnce);
            assert!(
                queue_probe
                    .try_subscribe("test/queue-probe", QoS::AtMostOnce)
                    .is_err()
            );
            assert!(bridge.try_lock().is_err(), "replay still holds the bridge");
            stop_replay.send_replace(true);
            drop(
                tokio::time::timeout(Duration::from_secs(1), bridge.lock())
                    .await
                    .expect("shutdown releases the bridge before the broker frees capacity"),
            );
            shutdown.send(true).unwrap();
            release_window.send(()).unwrap();
            service.await.unwrap();
            broker.await.unwrap();
        })
        .await
        .expect("saturated replay cancels and the event loop drains for DISCONNECT");
    }

    #[tokio::test]
    async fn clean_reconnect_ignores_old_incoming_home_assistant_events() {
        verify_mqtt_lifecycle(true, false).await;
    }

    #[tokio::test]
    async fn mqtt_state_unsubscribe_generation() {
        const STATE: &str = "pecron/UNSUBSCRIBE-TEST/state";
        const FILLER: &str = "synthetic/test/filler";

        tokio::time::timeout(Duration::from_secs(6), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let broker = tokio::spawn(async move {
                for clean_reconnect in [false, true] {
                    let (mut socket, _) = listener.accept().await.unwrap();
                    assert_eq!(read_packet(&mut socket).await.unwrap().0 >> 4, 1);
                    write_packet(&mut socket, 0x20, &[0, 0]).await.unwrap();

                    let (header, body) = read_packet(&mut socket).await.unwrap();
                    assert_eq!(header >> 4, 8);
                    let (id, topics) = subscribe_topics(&body).unwrap();
                    assert_eq!(topics, HashSet::from([STATE.into()]));
                    write_packet(
                        &mut socket,
                        0x90,
                        &[id.to_be_bytes()[0], id.to_be_bytes()[1], 0],
                    )
                    .await
                    .unwrap();

                    if clean_reconnect {
                        let (header, body) = read_packet(&mut socket).await.unwrap();
                        assert_eq!(
                            header >> 4,
                            8,
                            "unsubscribe arrived before new retained state"
                        );
                        assert_eq!(
                            subscribe_topics(&body).unwrap().1,
                            HashSet::from([FILLER.into()])
                        );
                    }
                    send_publish(&mut socket, STATE, r#"{"soc_percent":72}"#, true)
                        .await
                        .unwrap();

                    if !clean_reconnect {
                        assert_eq!(
                            read_packet(&mut socket).await.unwrap_err().kind(),
                            io::ErrorKind::UnexpectedEof
                        );
                        continue;
                    }
                    let (header, body) = read_packet(&mut socket).await.unwrap();
                    assert_eq!(header >> 4, 8);
                    assert_eq!(
                        subscribe_topics(&body).unwrap().1,
                        HashSet::from([FILLER.into()])
                    );
                    let (header, body) = read_packet(&mut socket).await.unwrap();
                    assert_eq!(header >> 4, 10);
                    assert_eq!(
                        unsubscribe_topics(&body).unwrap().1,
                        HashSet::from([STATE.into()])
                    );
                }
            });

            let options =
                MqttOptions::new("ha-state-unsubscribe-test", Broker::tcp("127.0.0.1", port));
            let (client, mut event_loop) = AsyncClient::new(options, 1);
            let mut retries = StateUnsubscribeRetries::default();
            for clean_reconnect in [false, true] {
                assert!(matches!(
                    event_loop.poll().await.unwrap(),
                    Event::Incoming(Incoming::ConnAck(_))
                ));
                retries.reset();
                client.try_subscribe(STATE, QoS::AtMostOnce).unwrap();

                if clean_reconnect {
                    assert!(matches!(
                        event_loop.poll().await.unwrap(),
                        Event::Outgoing(Outgoing::Subscribe(_))
                    ));
                    retries.retry(&client);
                    // The broker delays its new retained state until this
                    // filler arrives. An old unsubscribe would fill the queue.
                    client.try_subscribe(FILLER, QoS::AtMostOnce).unwrap();
                }
                let retained = loop {
                    if let Event::Incoming(Incoming::Publish(message)) =
                        event_loop.poll().await.unwrap()
                    {
                        break message;
                    }
                };
                assert!(retained.retain);
                assert_eq!(retained.topic, STATE);

                client.try_subscribe(FILLER, QoS::AtMostOnce).unwrap();
                retries.request(&client, String::from_utf8(retained.topic.to_vec()).unwrap());
                assert!(retries.pending.contains(STATE));
                if clean_reconnect {
                    assert!(matches!(
                        event_loop.poll().await.unwrap(),
                        Event::Outgoing(Outgoing::Subscribe(_))
                    ));
                    retries.retry(&client);
                    assert!(retries.pending.is_empty());
                    assert!(matches!(
                        event_loop.poll().await.unwrap(),
                        Event::Outgoing(Outgoing::Unsubscribe(_))
                    ));
                } else {
                    // A full real client queue caused the app retry. Dropping
                    // the old connection discards its admitted filler request.
                    event_loop.clean();
                }
            }
            broker.await.unwrap();
        })
        .await
        .expect("state unsubscribe generation scenario finishes");
    }

    async fn verify_mqtt_lifecycle(buffer_old_session: bool, saturate_replay: bool) {
        let command_budget = Duration::from_secs(if saturate_replay { 16 } else { 5 });
        let run_budget = Duration::from_secs(if saturate_replay { 23 } else { 10 });
        tokio::time::timeout(run_budget, async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (replay_sender, replay_receiver) = oneshot::channel();
            let (shutdown_sender, broker_shutdown_receiver) = oneshot::channel();
            let mut broker = tokio::spawn(fake_mqtt_broker(listener, replay_sender, shutdown_sender, saturate_replay));

            let device = Device {
                device_name: "E3800 test station".into(),
                product_key: "PRODUCT-ADDON-TEST".into(),
                device_key: "ADDON-TEST".into(),
                product_name: "E3800LFP".into(),
                ..Device::default()
            };
            let property = unofficial_pecron_api_rs::TslProperty {
                datapoint_id: None,
                code: "ac_switch_hm".into(),
                name: "AC switch".into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            };
            let mut options = MqttOptions::new("addon-contract-test", Broker::tcp("127.0.0.1", address.port()));
            let request_capacity = if saturate_replay {
                options.set_inflight(1);
                1
            } else {
                4096
            };
            let (client, mut event_loop) = AsyncClient::new(options, request_capacity);
            if buffer_old_session {
                let mut state = rumqttc_ha::Publish::new(
                    "pecron/ADDON-TEST/state",
                    QoS::AtMostOnce,
                    br#"{"old_session_only":true,"temperature":99}"#.to_vec(),
                );
                state.retain = true;
                let command = rumqttc_ha::Publish::new("pecron/ADDON-TEST/ac/set", QoS::AtMostOnce, "OFF");
                event_loop.state.events.extend([
                    Event::Incoming(Incoming::Publish(state)),
                    Event::Incoming(Incoming::Publish(command)),
                ]);
                // Reproduce notifications preserved by rumqttc after a lost
                // network session, before the broker returns clean CONNACK.
                event_loop.clean();
                assert_eq!(event_loop.state.events.len(), 2);
            }
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publisher = Arc::new(publisher);
            let publish_acks = publisher.acks.clone();
            let bridge = HomeAssistantBridge::new(
                publisher,
                HomeAssistantMqttConfig {
                    clear_discovery_on_connect: false,
                    ..HomeAssistantMqttConfig::default()
                },
            )
            .unwrap();
            let mut bridge = bridge;
            let mut properties = vec![property];
            if saturate_replay {
                properties.push(unofficial_pecron_api_rs::TslProperty::from_api(&json!({
                    "id": 38, "code": "dc_switch_hm", "name": "DC switch", "dataType": "BOOL", "subType": "RW"
                })).unwrap());
            }
            bridge.register_device(&device, &properties).unwrap();
            // Model a partial local observation arriving before CONNACK. It
            // must stay in memory while the retained full state is requested,
            // then merge with that retained state before any replay publish.
            bridge.begin_connection_replay();
            let telemetry = unofficial_pecron_api_rs::DeviceTelemetry::from_json(
                &json!({"battery_percentage": 65, "voltage": 56.9}),
            )
            .unwrap();
            let partial_status = unofficial_pecron_api_rs::DeviceStatus {
                device_key: device.device_key.clone(),
                device_name: device.device_name.clone(),
                product_name: device.product_name.clone(),
                model: device.product_name.clone(),
                source: Some(unofficial_pecron_api_rs::TransportKind::Wifi),
                cloud_availability: None,
                quality: unofficial_pecron_api_rs::MonitorQuality::Telemetry,
                observed_age_seconds: Some(0),
                telemetry: Some(telemetry),
                fresh_observations: None,
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            };
            let _ = bridge.publish_status(&device, &partial_status).await;
            assert_eq!(bridge.cached_state(&device.device_key).unwrap()["soc_percent"], 65);
            let bridge = Arc::new(Mutex::new(bridge));
            let (command_sender, mut command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_receiver) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge.clone(),
                (publish_acks, publish_requests),
                vec![device.device_key.clone()],
                command_sender,
                shutdown_receiver,
                || {},
            ));

            let snapshot_poller = saturate_replay.then(|| {
                let bridge = bridge.clone();
                let device = device.clone();
                tokio::spawn(async move {
                    loop {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        bridge.lock().await.publish_status(&device, &partial_status).await.unwrap();
                    }
                })
            });

            let received = tokio::select! {
                received = tokio::time::timeout(command_budget, command_receiver.recv()) =>
                    received.expect("fake MQTT command is delivered").expect("command receiver stays open"),
                broker_result = &mut broker => panic!("fake MQTT broker exited before command delivery: {broker_result:?}"),
            };
            assert_eq!(received, ("pecron/ADDON-TEST/ac/set".into(), "ON".into()));
            assert!(command_receiver.try_recv().is_err());
            if let Some(poller) = snapshot_poller {
                poller.abort();
                assert!(poller.await.unwrap_err().is_cancelled());
            }


            let control_calls = Arc::new(AtomicUsize::new(0));
            let router = ControlRouter::new(vec![Arc::new(RecordingControlBackend(
                control_calls.clone(),
            ))]);
            let routers = HashMap::from([("ADDON-TEST".into(), Arc::new(router))]);
            let selected = vec![SelectedDevice {
                device: device.clone(),
                configured: ConfigDevice::default(),
                account_bound: true,
                tsl: properties,
            }];
            execute_ha_command(&bridge, &routers, &selected, &received.0, &received.1).await;
            assert_eq!(control_calls.load(Ordering::SeqCst), 1);
            execute_ha_command(&bridge, &routers, &selected, "malformed/topic", "ON").await;
            execute_ha_command(&bridge, &routers, &selected, "pecron/UNKNOWN/ac/set", "ON").await;
            assert_eq!(control_calls.load(Ordering::SeqCst), 1);

            tokio::time::timeout(Duration::from_secs(5), replay_receiver)
                .await
                .expect("reconnected session replays discovery and state subscriptions")
                .expect("second broker connection observed");

            tokio::time::timeout(Duration::from_secs(1), async {
                loop {
                    if bridge
                        .lock()
                        .await
                        .cached_state("ADDON-TEST")
                        .is_some_and(|state| state.get("live_echo_only") == Some(&json!("retained")))
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("retained state is seeded without the live echo");
            let seeded = bridge.lock().await;
            let state = seeded.cached_state("ADDON-TEST").unwrap();
            assert_eq!(state["device_status_hm"], "Charging");
            assert_eq!(state["temperature"], 32);
            assert_eq!(state["voltage"], 56.9);
            assert_eq!(state["soc_percent"], 65);
            assert_eq!(state["live_echo_only"], "retained");
            assert!(state.get("old_session_only").is_none());
            drop(seeded);

            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(2), broker_shutdown_receiver)
                .await
                .expect("service sends a graceful MQTT disconnect")
                .expect("fake broker observed graceful disconnect");
            tokio::time::timeout(Duration::from_secs(2), service)
                .await
                .expect("MQTT task shuts down")
                .expect("MQTT task joins");
            broker.await.unwrap().unwrap();
        })
        .await
        .expect("MQTT lifecycle completes within the test deadline");
    }

    #[tokio::test]
    async fn mqtt_replay_resumes_after_missing_and_rejected_command_subacks() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (online_sender, online_receiver) = oneshot::channel();
            let (state_sender, state_receiver) = oneshot::channel();
            let (device_sender, device_receiver) = oneshot::channel();
            let (rejected_sender, rejected_receiver) = oneshot::channel();
            let (shutdown_sender, shutdown_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker_withheld_suback(
                listener,
                online_sender,
                state_sender,
                device_sender,
                rejected_sender,
                shutdown_sender,
            ));
            let device = Device {
                device_name: "Missing SUBACK test station".into(),
                product_key: "PRODUCT-MISSING-SUBACK".into(),
                device_key: "MISSING-SUBACK".into(),
                ..Device::default()
            };
            let property = |code: &str| unofficial_pecron_api_rs::TslProperty {
                datapoint_id: None,
                code: code.into(),
                name: code.into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            };
            let mut properties = vec![
                property("ac_switch_hm"),
                property("dc_switch_hm"),
                property("ups_status_hm"),
            ];
            properties[2].name = "UPS status".into();
            let options = MqttOptions::new(
                "addon-missing-suback-test",
                Broker::tcp("127.0.0.1", address.port()),
            );
            let (client, event_loop) = AsyncClient::new(options, 4096);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publish_acks = publisher.acks.clone();
            let mut bridge =
                HomeAssistantBridge::new(Arc::new(publisher), HomeAssistantMqttConfig::default())
                    .unwrap();
            bridge.register_device(&device, &properties).unwrap();
            assert!(bridge.command_topics(&device.device_key).len() >= 3);
            let bridge = Arc::new(Mutex::new(bridge));
            let bridge_for_status = bridge.clone();
            let (command_sender, _command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge,
                (publish_acks, publish_requests),
                vec![device.device_key.clone()],
                command_sender,
                shutdown_service,
                || {},
            ));

            let online = tokio::time::timeout(Duration::from_secs(3), online_receiver)
                .await
                .expect("retained bridge availability follows later command subscriptions")
                .expect("broker observes retained online state");
            assert_eq!(online, (1, true));
            tokio::time::timeout(Duration::from_secs(1), rejected_receiver)
                .await
                .expect("broker sends a rejected command SUBACK")
                .expect("rejected command SUBACK was observed");
            let telemetry = unofficial_pecron_api_rs::DeviceTelemetry::from_json(
                &json!({"battery_percentage": 80, "voltage": 52.0}),
            )
            .unwrap();
            let status = unofficial_pecron_api_rs::DeviceStatus {
                device_key: "MISSING-SUBACK".into(),
                device_name: "Missing SUBACK test station".into(),
                product_name: "E1500LFP".into(),
                model: "E1500LFP".into(),
                source: Some(unofficial_pecron_api_rs::TransportKind::Wifi),
                cloud_availability: None,
                quality: unofficial_pecron_api_rs::MonitorQuality::Telemetry,
                observed_age_seconds: Some(0),
                telemetry: Some(telemetry),
                fresh_observations: None,
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            };
            bridge_for_status
                .lock()
                .await
                .publish_status(&device, &status)
                .await
                .unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(3), state_receiver)
                    .await
                    .unwrap()
                    .unwrap(),
                (1, true)
            );
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(3), device_receiver)
                    .await
                    .unwrap()
                    .unwrap(),
                (1, true)
            );
            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(3), shutdown_receiver)
                .await
                .expect("service sends graceful disconnect")
                .expect("broker observes graceful disconnect");
            tokio::time::timeout(Duration::from_secs(3), service)
                .await
                .expect("MQTT service shuts down")
                .expect("MQTT service joins");
            broker.await.unwrap().unwrap();
        })
        .await
        .expect("missing SUBACK replay contract completes within the deadline");
    }

    #[tokio::test]
    async fn mqtt_rejected_state_subscription_ack_does_not_disable_live_state_or_availability() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (rejected_sender, rejected_receiver) = oneshot::channel();
            let (state_sender, state_receiver) = oneshot::channel();
            let (availability_sender, availability_receiver) = oneshot::channel();
            let (shutdown_sender, shutdown_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker_rejecting_state_suback(
                listener,
                rejected_sender,
                state_sender,
                availability_sender,
                shutdown_sender,
            ));
            let device = Device {
                device_name: "Rejected state subscription station".into(),
                product_key: "PRODUCT-REJECT-STATE".into(),
                device_key: "REJECT-STATE".into(),
                ..Device::default()
            };
            let options = MqttOptions::new(
                "addon-rejected-state-suback-test",
                Broker::tcp("127.0.0.1", address.port()),
            );
            let (client, event_loop) = AsyncClient::new(options, 4096);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publish_acks = publisher.acks.clone();
            let ha_config = HomeAssistantMqttConfig {
                stale_after: Duration::from_millis(50),
                ..HomeAssistantMqttConfig::default()
            };
            let mut bridge = HomeAssistantBridge::new(Arc::new(publisher), ha_config).unwrap();
            bridge.register_device(&device, &[]).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let bridge_for_status = bridge.clone();
            let (command_sender, _command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge,
                (publish_acks, publish_requests),
                vec![device.device_key.clone()],
                command_sender,
                shutdown_service,
                || {},
            ));

            tokio::time::timeout(Duration::from_secs(3), rejected_receiver)
                .await
                .expect("broker rejects the state subscription")
                .expect("state subscription rejection is observed");
            let telemetry = unofficial_pecron_api_rs::DeviceTelemetry::from_json(
                &json!({"battery_percentage": 73, "voltage": 51.5}),
            )
            .unwrap();
            let status = unofficial_pecron_api_rs::DeviceStatus {
                device_key: device.device_key.clone(),
                device_name: device.device_name.clone(),
                product_name: device.product_name.clone(),
                model: device.product_name.clone(),
                source: Some(unofficial_pecron_api_rs::TransportKind::Wifi),
                cloud_availability: None,
                quality: unofficial_pecron_api_rs::MonitorQuality::Telemetry,
                observed_age_seconds: Some(0),
                telemetry: Some(telemetry),
                fresh_observations: None,
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            };
            bridge_for_status
                .lock()
                .await
                .publish_status(&device, &status)
                .await
                .unwrap();

            let state = tokio::time::timeout(Duration::from_secs(4), state_receiver)
                .await
                .expect("state replay resumes after the bounded retained-state wait")
                .expect("fake broker receives live retained state");
            let state: serde_json::Value = serde_json::from_slice(&state).unwrap();
            assert_eq!(state.get("soc_percent"), Some(&json!(73)));
            assert_eq!(state.get("voltage"), Some(&json!(51.5)));
            bridge_for_status
                .lock()
                .await
                .publish_status(&device, &status)
                .await
                .unwrap();
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(3), availability_receiver)
                    .await
                    .expect("availability checks resume after the failed state subscription")
                    .expect("fake broker receives device availability"),
                "online"
            );

            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(3), shutdown_receiver)
                .await
                .expect("service sends graceful disconnect")
                .expect("broker observes graceful disconnect");
            tokio::time::timeout(Duration::from_secs(3), service)
                .await
                .expect("MQTT service shuts down")
                .expect("MQTT service joins");
            broker.await.unwrap().unwrap();
        })
        .await
        .expect("rejected state-subscription contract completes within the deadline");
    }

    #[tokio::test]
    async fn mqtt_retries_initial_discovery_clear_after_disconnect_before_puback() {
        verify_initial_discovery_cleanup_retry(false).await;
    }

    #[tokio::test]
    async fn clean_reconnect_discards_old_rumqttc_collision() {
        verify_initial_discovery_cleanup_retry(true).await;
    }

    async fn verify_initial_discovery_cleanup_retry(with_old_collision: bool) {
        tokio::time::timeout(Duration::from_secs(12), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (replay_sender, replay_receiver) = oneshot::channel();
            let (shutdown_sender, shutdown_receiver_broker) = oneshot::channel();
            let broker = tokio::spawn(
                fake_mqtt_broker_drops_before_initial_discovery_tombstone_ack(
                    listener,
                    replay_sender,
                    shutdown_sender,
                ),
            );

            let device = Device {
                device_name: "E3800 recovery test station".into(),
                product_key: "PRODUCT-ADDON-RECOVERY".into(),
                device_key: "ADDON-RECOVERY".into(),
                product_name: "E3800LFP".into(),
                ..Device::default()
            };
            let property = unofficial_pecron_api_rs::TslProperty {
                datapoint_id: None,
                code: "ac_switch_hm".into(),
                name: "AC switch".into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            };
            let options = MqttOptions::new(
                "addon-clear-retry-test",
                Broker::tcp("127.0.0.1", address.port()),
            );
            let (client, mut event_loop) = AsyncClient::new(options, 4096);
            if with_old_collision {
                let mut old =
                    rumqttc_ha::Publish::new("synthetic/lost/original", QoS::AtLeastOnce, "old");
                old.pkid = 7;
                assert!(
                    event_loop
                        .state
                        .handle_outgoing_packet(rumqttc_ha::Request::Publish(old))
                        .unwrap()
                        .is_some()
                );
                let mut collided =
                    rumqttc_ha::Publish::new("synthetic/lost/collision", QoS::AtLeastOnce, "stale");
                collided.pkid = 7;
                assert!(
                    event_loop
                        .state
                        .handle_outgoing_packet(rumqttc_ha::Request::Publish(collided))
                        .unwrap()
                        .is_none()
                );
                event_loop.clean();
                assert_eq!(event_loop.state.collision.as_ref().unwrap().pkid, 7);
                assert!(!event_loop.pending_is_empty());
            }
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publisher = Arc::new(publisher);
            let publish_acks = publisher.acks.clone();
            let mut bridge =
                HomeAssistantBridge::new(publisher, HomeAssistantMqttConfig::default()).unwrap();
            bridge.register_device(&device, &[property]).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (_command_sender, command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_receiver_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge.clone(),
                (publish_acks, publish_requests),
                Vec::new(),
                _command_sender,
                shutdown_receiver_service,
                || {},
            ));

            tokio::time::timeout(Duration::from_secs(8), replay_receiver)
                .await
                .expect("reconnect retries and acknowledges retained cleanup")
                .expect("fake broker observed config replay after a tombstone");
            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(3), service)
                .await
                .expect("HA MQTT task stops after shutdown")
                .expect("HA MQTT task joins");
            tokio::time::timeout(Duration::from_secs(2), broker)
                .await
                .expect("fake broker observes service shutdown")
                .expect("fake broker task joins")
                .expect("fake broker observed graceful disconnect");
            shutdown_receiver_broker
                .await
                .expect("fake broker signaled graceful disconnect");
            assert!(command_receiver.is_empty());
        })
        .await
        .expect("recovery after a lost startup PUBACK completes within the deadline");
    }

    #[tokio::test]
    async fn cleanup_puback_timeout_blocks_discovery_replay() {
        tokio::time::timeout(Duration::from_secs(22), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (cleanup_seen_sender, cleanup_seen_receiver) = oneshot::channel();
            let (first_window_sender, first_window_receiver) = oneshot::channel();
            let (reconnect_sender, reconnect_receiver) = oneshot::channel();
            let (replay_seen_sender, replay_seen_receiver) = oneshot::channel();
            let broker = tokio::spawn(
                fake_mqtt_broker_times_out_cleanup_then_retries_after_reconnect(
                    listener,
                    cleanup_seen_sender,
                    first_window_sender,
                    reconnect_receiver,
                    replay_seen_sender,
                ),
            );

            let device = Device {
                device_name: "E3800 cleanup timeout test station".into(),
                product_key: "PRODUCT-CLEANUP-TIMEOUT".into(),
                device_key: "ADDON-CLEANUP-TIMEOUT".into(),
                product_name: "E3800LFP".into(),
                ..Device::default()
            };
            let property = unofficial_pecron_api_rs::TslProperty {
                datapoint_id: None,
                code: "ac_switch_hm".into(),
                name: "AC switch".into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            };
            let options = MqttOptions::new(
                "addon-cleanup-timeout-test",
                Broker::tcp("127.0.0.1", address.port()),
            );
            let (client, event_loop) = AsyncClient::new(options, 4096);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publisher = Arc::new(publisher);
            let publish_acks = publisher.acks.clone();
            let mut bridge =
                HomeAssistantBridge::new(publisher, HomeAssistantMqttConfig::default()).unwrap();
            bridge.register_device(&device, &[property]).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (command_sender, _command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge.clone(),
                (publish_acks, publish_requests),
                vec![device.device_key.clone()],
                command_sender,
                shutdown_service,
                || {},
            ));

            tokio::time::timeout(Duration::from_secs(3), cleanup_seen_receiver)
                .await
                .expect("broker accepted connection and received initial tombstone")
                .expect("fake broker reports initial cleanup");
            tokio::time::timeout(Duration::from_secs(8), first_window_receiver)
                .await
                .expect("cleanup PUBACK confirmation timed out and replay remained idle")
                .expect("fake broker reports cleanup window")
                .expect("no config, state, availability or subscription escaped before cleanup");

            let telemetry = unofficial_pecron_api_rs::DeviceTelemetry::from_json(&json!({
                "battery_percentage": 73,
                "voltage": 51.8,
                "dc_data_input_hm": {
                    "gx16mf2_input_voltage": 0,
                    "gx16mf2_input_current": 1,
                    "gx16mf2_input_power": 12
                },
                "charging_pack_data_jdb": [{
                    "charging_pack_status": 3,
                    "charging_pack_battery": 90,
                    "charging_pack_voltage": 52,
                    "charging_pack_current": 1.2,
                    "charging_pack_temp": 29
                }]
            }))
            .unwrap();
            let status = unofficial_pecron_api_rs::DeviceStatus {
                device_key: device.device_key.clone(),
                device_name: device.device_name.clone(),
                product_name: device.product_name.clone(),
                model: device.product_name.clone(),
                source: Some(unofficial_pecron_api_rs::TransportKind::Wifi),
                cloud_availability: None,
                quality: unofficial_pecron_api_rs::MonitorQuality::Telemetry,
                observed_age_seconds: Some(0),
                telemetry: Some(telemetry),
                fresh_observations: None,
                mqtt_resync: None,
                mqtt_ingress_resync: None,
                mqtt_gap_generation: None,
                source_outcomes: Vec::new(),
                battery_capacity_wh: None,
                net_battery_power_w: None,
                discharge_time_minutes: None,
                discharge_time_unreliable_from_local: false,
                charge_time_minutes: None,
                estimated_empty_minutes: None,
                estimated_full_minutes: None,
                charging_packs: Vec::new(),
            };
            tokio::time::timeout(Duration::from_millis(500), async {
                bridge.lock().await.publish_status(&device, &status).await
            })
            .await
            .expect("cached status handling does not retry an unconfirmed cleanup inline")
            .expect("status remains cacheable while retained cleanup is pending");
            assert!(bridge.lock().await.initial_discovery_cleanup_pending());

            reconnect_sender
                .send(())
                .expect("fake broker is ready to trigger a clean reconnect");
            tokio::time::timeout(Duration::from_secs(12), replay_seen_receiver)
                .await
                .expect("reconnect confirms cleanup before command subscription")
                .expect("fake broker observed ordered discovery and command replay");
            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(4), broker)
                .await
                .expect("service sends graceful MQTT disconnect")
                .expect("broker task joins")
                .expect("broker observed DISCONNECT");
            tokio::time::timeout(Duration::from_secs(3), service)
                .await
                .expect("HA MQTT task stops")
                .expect("HA MQTT task joins");
        })
        .await
        .expect("cleanup timeout, suppression, and reconnect retry complete within deadline");
    }

    #[tokio::test]
    async fn mqtt_shutdown_publishes_offline_with_a_full_incoming_command_queue() {
        verify_command_queue_and_graceful_shutdown(false).await;
    }

    #[tokio::test]
    async fn mqtt_bad_topics_do_not_starve_commands() {
        assert!(is_ha_command_topic(
            "home/pecron/DEF/ac/set",
            "home/pecron/"
        ));
        assert!(!is_ha_command_topic(
            "home/pecron-other/DEF/ac/set",
            "home/pecron/"
        ));
        verify_command_queue_and_graceful_shutdown(true).await;
    }

    async fn verify_command_queue_and_graceful_shutdown(send_malformed: bool) {
        tokio::time::timeout(Duration::from_secs(8), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (commands_sent_sender, commands_sent_receiver) = oneshot::channel();
            let (online_seen_sender, online_seen_receiver) = oneshot::channel();
            let (shutdown_sender, shutdown_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker_fills_command_queue(
                listener,
                commands_sent_sender,
                online_seen_sender,
                shutdown_sender,
                send_malformed,
            ));

            let device = Device {
                device_name: "Full command queue test station".into(),
                product_key: "PRODUCT-FULL-COMMAND".into(),
                device_key: "ADDON-FULL-COMMAND".into(),
                product_name: "E1500LFP".into(),
                ..Device::default()
            };
            let property = unofficial_pecron_api_rs::TslProperty {
                datapoint_id: None,
                code: "ac_switch_hm".into(),
                name: "AC switch".into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            };
            let options = MqttOptions::new("addon-full-command-test", Broker::tcp("127.0.0.1", address.port()));
            let (client, event_loop) = AsyncClient::new(options, 32);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publish_acks = publisher.acks.clone();
            let mut bridge = HomeAssistantBridge::new(
                Arc::new(publisher),
                HomeAssistantMqttConfig {
                    clear_discovery_on_connect: false,
                    ..HomeAssistantMqttConfig::default()
                },
            )
            .unwrap();
            bridge.register_device(&device, &[property]).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (command_sender, mut command_receiver) = mpsc::channel(1);
            let command_probe = command_sender.clone();
            let (shutdown, shutdown_receiver_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge.clone(),
                (publish_acks, publish_requests),
                vec![device.device_key],
                command_sender,
                shutdown_receiver_service,
                || {},
            ));

            tokio::time::timeout(Duration::from_secs(3), commands_sent_receiver)
                .await
                .expect("broker sent both commands into the bounded channel")
                .expect("fake broker command sender remains alive");
            tokio::time::timeout(Duration::from_secs(1), async {
                while command_probe.capacity() > 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("first command occupies the bounded command channel");
            assert_eq!(command_receiver.len(), 1);
            if send_malformed {
                assert_eq!(
                    command_receiver.try_recv().unwrap(),
                    ("pecron/ADDON-FULL-COMMAND/ac/set".into(), "ON".into()),
                    "malformed input must leave capacity for the valid command"
                );
            }

            tokio::time::timeout(Duration::from_secs(2), online_seen_receiver)
                .await
                .expect("bridge replay completes after command SUBACK")
                .expect("fake broker sees bridge online");
            // Queue-full command delivery must not stall the MQTT event loop;
            // the bridge's shutdown publish still needs it to dispatch and
            // process the broker PUBACK before a graceful DISCONNECT.
            bridge.lock().await.mark_bridge_offline().await.unwrap();
            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(4), service)
                .await
                .expect("shutdown completes with command backpressure")
                .expect("HA MQTT task joins");
            tokio::time::timeout(Duration::from_secs(2), shutdown_receiver)
                .await
                .expect("fake broker observes graceful DISCONNECT")
                .expect("fake broker signaled graceful disconnect");
            let messages = broker.await.unwrap().unwrap();
            assert!(messages.iter().any(|(topic, payload, qos, retained)| {
                topic == "pecron/bridge/availability"
                    && payload == "online"
                    && *qos == 1
                    && *retained
            }));
            assert!(messages.iter().any(|(topic, payload, qos, retained)| {
                topic == "pecron/bridge/availability"
                    && payload == "offline"
                    && *qos == 1
                    && *retained
            }));
        })
        .await
        .expect("availability shutdown with a full incoming command queue completes within the deadline");
    }

    #[tokio::test(start_paused = true)]
    async fn mqtt_availability_checks_are_bounded_across_ticks_and_joined_at_shutdown() {
        let mut checks = tokio::task::JoinSet::new();
        let count = Arc::new(AtomicUsize::new(0));
        let (first_started, first_seen) = oneshot::channel();
        let (release, hold) = oneshot::channel();
        let started = count.clone();
        schedule_availability_check(&mut checks, async move {
            started.fetch_add(1, Ordering::SeqCst);
            first_started.send(()).unwrap();
            hold.await.unwrap();
        });
        first_seen.await.unwrap();

        for _ in 0..10 {
            tokio::time::advance(Duration::from_secs(1)).await;
            let started = count.clone();
            schedule_availability_check(&mut checks, async move {
                started.fetch_add(1, Ordering::SeqCst);
            });
            assert_eq!(checks.len(), 1);
        }
        assert_eq!(count.load(Ordering::SeqCst), 1);
        release.send(()).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;

        let (next_started, next_seen) = oneshot::channel();
        let (sender, mut cancelled) = oneshot::channel::<()>();
        let started = count.clone();
        schedule_availability_check(&mut checks, async move {
            started.fetch_add(1, Ordering::SeqCst);
            next_started.send(()).unwrap();
            let _sender = sender;
            std::future::pending::<()>().await;
        });
        next_seen.await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert!(matches!(
            cancelled.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        checks.shutdown().await;
        assert!(checks.is_empty());
        assert!(
            cancelled.await.is_err(),
            "shutdown joined the blocked check"
        );
    }

    #[tokio::test]
    async fn mqtt_shutdown_releases_bridge_lock_held_by_pending_confirmed_publish() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (online_seen_sender, online_seen_receiver) = oneshot::channel();
            let (pending_seen_sender, pending_seen_receiver) = oneshot::channel();
            let (release_puback_sender, release_puback_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker_holds_bridge_offline_puback(
                listener,
                online_seen_sender,
                pending_seen_sender,
                release_puback_receiver,
            ));

            let device = Device {
                device_name: "Pending shutdown test station".into(),
                product_key: "PRODUCT-PENDING-SHUTDOWN".into(),
                device_key: "ADDON-PENDING-SHUTDOWN".into(),
                product_name: "E1500LFP".into(),
                ..Device::default()
            };
            let options = MqttOptions::new(
                "addon-pending-shutdown-test",
                Broker::tcp("127.0.0.1", address.port()),
            );
            let (client, event_loop) = AsyncClient::new(options, 32);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publish_acks = publisher.acks.clone();
            let mut bridge = HomeAssistantBridge::new(
                Arc::new(publisher),
                HomeAssistantMqttConfig {
                    clear_discovery_on_connect: false,
                    ..HomeAssistantMqttConfig::default()
                },
            )
            .unwrap();
            bridge.register_device(&device, &[]).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (command_sender, _command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                bridge.clone(),
                (publish_acks, publish_requests),
                vec![device.device_key],
                command_sender,
                shutdown_service,
                || {},
            ));

            tokio::time::timeout(Duration::from_secs(5), online_seen_receiver)
                .await
                .expect("bridge reaches its connected state")
                .expect("fake broker observes retained bridge online");
            let pending_bridge = bridge.clone();
            let pending_publish =
                tokio::spawn(
                    async move { pending_bridge.lock().await.mark_bridge_offline().await },
                );
            tokio::time::timeout(Duration::from_secs(2), pending_seen_receiver)
                .await
                .expect("fake broker receives the confirmed bridge-offline publish")
                .expect("pending publish observation remains available");

            // The bridge mutex is held by `pending_publish` while that task
            // waits for PUBACK. Shutdown must fail its waiter before any
            // teardown path tries to acquire the same bridge mutex.
            let _ = shutdown.send(true);
            let pending_result = tokio::time::timeout(Duration::from_secs(2), pending_publish)
                .await
                .expect("shutdown releases the bridge lock without waiting for PUBACK")
                .expect("pending publisher task joins");
            assert!(
                pending_result.is_err(),
                "shutdown rejects the pending PUBACK"
            );
            let bridge_guard = tokio::time::timeout(Duration::from_secs(1), bridge.lock())
                .await
                .expect("bridge lock is available after the waiter is rejected");
            drop(bridge_guard);

            // Let the broker send its late acknowledgement and read DISCONNECT.
            release_puback_sender.send(()).unwrap();
            let messages = tokio::time::timeout(Duration::from_secs(4), broker)
                .await
                .expect("client sends graceful DISCONNECT after resolving the pending publish")
                .expect("fake broker task joins")
                .expect("fake broker sees graceful disconnect");
            tokio::time::timeout(Duration::from_secs(3), service)
                .await
                .expect("MQTT service shuts down")
                .expect("MQTT service joins");
            assert!(messages.iter().any(|(topic, payload, qos, retained)| {
                topic == "pecron/bridge/availability"
                    && payload == "offline"
                    && *qos == 1
                    && *retained
            }));
        })
        .await
        .expect("pending bridge publish and shutdown interleaving completes within the deadline");
    }

    #[tokio::test]
    async fn mqtt_disconnect_keeps_transport_open_for_late_broker_ack() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let options = MqttOptions::new(
                "addon-disconnect-drain-test",
                Broker::tcp("127.0.0.1", listener.local_addr().unwrap().port()),
            );
            let (client, mut event_loop) = AsyncClient::new(options, 8);
            let (disconnect_seen, broker_observation) = oneshot::channel();
            let (close_broker, close_signal) = oneshot::channel();
            let broker = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                assert_eq!(read_packet(&mut stream).await.unwrap().0, 0x10);
                write_packet(&mut stream, 0x20, &[0, 0]).await.unwrap();
                let (header, body) = read_packet(&mut stream).await.unwrap();
                assert_eq!(header, 0x32);
                let topic_len = usize::from(u16::from_be_bytes([body[0], body[1]]));
                let packet_id = &body[2 + topic_len..4 + topic_len];
                assert_eq!(read_packet(&mut stream).await.unwrap(), (0xe0, vec![]));
                write_packet(&mut stream, 0x40, packet_id).await.unwrap();
                disconnect_seen.send(()).unwrap();
                close_signal.await.unwrap();
            });
            assert!(matches!(
                event_loop.poll().await.unwrap(),
                Event::Incoming(Incoming::ConnAck(_))
            ));
            client
                .try_publish("pecron/test/state", QoS::AtLeastOnce, false, "{}")
                .unwrap();
            assert!(matches!(
                event_loop.poll().await.unwrap(),
                Event::Outgoing(Outgoing::Publish(_))
            ));
            let mut disconnect = tokio::spawn(async move {
                graceful_mqtt_disconnect(&client, &mut event_loop, &RumqttPublishAcks::default())
                    .await;
            });
            broker_observation.await.expect("broker read DISCONNECT");
            assert!(
                tokio::time::timeout(Duration::from_millis(50), &mut disconnect)
                    .await
                    .is_err(),
                "client closes only after the broker or the shutdown deadline"
            );
            close_broker.send(()).unwrap();
            broker.await.unwrap();
            disconnect.await.unwrap();
        })
        .await
        .expect("broker closure completes the graceful disconnect");
    }

    #[tokio::test(start_paused = true)]
    async fn home_assistant_mqtt_reconnect_uses_exact_startup_boundary_and_capped_backoff() {
        let start = tokio::time::Instant::now();
        let mut schedule = HaMqttReconnect::new(Duration::from_secs(3), start);
        tokio::time::advance(Duration::from_secs(1)).await;
        let deadline = schedule.failed(tokio::time::Instant::now());
        assert_eq!(deadline, start + Duration::from_secs(3));
        let wake = tokio::spawn(tokio::time::sleep_until(deadline));
        tokio::time::advance(Duration::from_millis(1_999)).await;
        assert!(!wake.is_finished());
        tokio::time::advance(Duration::from_millis(1)).await;
        wake.await.unwrap();
        assert_eq!(tokio::time::Instant::now(), deadline);

        schedule.attempt_started_at = deadline;
        tokio::time::advance(Duration::from_secs(4)).await;
        let now = tokio::time::Instant::now();
        assert_eq!(schedule.failed(now), now);

        schedule.connected();
        for seconds in [1, 2, 3, 3] {
            let now = tokio::time::Instant::now();
            let next = schedule.failed(now);
            assert_eq!(next - now, Duration::from_secs(seconds));
            tokio::time::advance(next - now).await;
        }
        schedule.connected();
        let now = tokio::time::Instant::now();
        assert_eq!(schedule.failed(now) - now, Duration::from_secs(1));
    }

    #[tokio::test]
    async fn home_assistant_mqtt_reconnect_after_refusal_replays_only_on_accept() {
        tokio::time::timeout(Duration::from_secs(12), async {
            let listener = Arc::new(TcpListener::bind("127.0.0.1:0").await.unwrap());
            let address = listener.local_addr().unwrap();
            let (replay_sender, replay_receiver) = oneshot::channel();
            let (shutdown_sender, shutdown_receiver_broker) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker_rejects_then_accepts(
                listener.clone(),
                replay_sender,
                shutdown_sender,
            ));

            let device = Device {
                device_name: "Rejected connection test station".into(),
                product_key: "PRODUCT-ADDON-REJECT".into(),
                device_key: "ADDON-REJECT".into(),
                product_name: "E1500LFP".into(),
                ..Device::default()
            };
            let property = unofficial_pecron_api_rs::TslProperty {
                datapoint_id: None,
                code: "ac_switch_hm".into(),
                name: "AC switch".into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            };
            let options = MqttOptions::new(
                "addon-rejected-connack-test",
                Broker::tcp("127.0.0.1", address.port()),
            );
            let (client, event_loop) = AsyncClient::new(options, 4096);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publisher = Arc::new(publisher);
            let publish_acks = publisher.acks.clone();
            assert!(
                publisher
                    .publish(HaMqttMessage {
                        topic: "pecron/ADDON-REJECT/state".into(),
                        payload: "{}".into(),
                        qos: 1,
                        retain: true,
                    })
                    .await
                    .is_err(),
                "state messages must not enter rumqttc's queue before a CONNACK"
            );
            let mut bridge = HomeAssistantBridge::new(
                publisher,
                HomeAssistantMqttConfig {
                    retry_interval: Duration::from_secs(1),
                    ..HomeAssistantMqttConfig::default()
                },
            )
            .unwrap();
            bridge.register_device(&device, &[property]).unwrap();
            let (command_sender, _command_receiver) = mpsc::channel(1);
            let (shutdown, shutdown_receiver_service) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                Arc::new(Mutex::new(bridge)),
                (publish_acks, publish_requests),
                vec![device.device_key],
                command_sender,
                shutdown_receiver_service,
                || {},
            ));

            tokio::time::timeout(Duration::from_secs(8), replay_receiver)
                .await
                .expect("accepted reconnect replays discovery and command subscriptions")
                .expect("fake broker observed replay only after successful CONNACK");
            assert!(
                tokio::time::timeout(Duration::from_millis(1_050), listener.accept())
                    .await
                    .is_err(),
                "a successful CONNACK suppresses competing retry attempts"
            );
            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(2), shutdown_receiver_broker)
                .await
                .expect("service sends a graceful MQTT disconnect")
                .expect("fake broker observed graceful disconnect");
            tokio::time::timeout(Duration::from_secs(2), service)
                .await
                .expect("MQTT task shuts down")
                .expect("MQTT task joins");
            broker.await.unwrap().unwrap();
        })
        .await
        .expect("rejected CONNACK lifecycle completes within the test deadline");
    }

    #[tokio::test]
    async fn home_assistant_mqtt_reconnect_shutdown_preserves_established_session_cleanup() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (shutdown_sender, shutdown_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker_during_shutdown_retry(
                listener,
                shutdown_sender,
            ));

            let options = MqttOptions::new(
                "addon-shutdown-retry-test",
                Broker::tcp("127.0.0.1", address.port()),
            );
            let (client, event_loop) = AsyncClient::new(options, 16);
            let (publisher, publish_requests) = RumqttPublisher::new();
            let publisher = Arc::new(publisher);
            let publish_acks = publisher.acks.clone();
            let bridge = HomeAssistantBridge::new(
                publisher,
                HomeAssistantMqttConfig {
                    clear_discovery_on_connect: false,
                    ..HomeAssistantMqttConfig::default()
                },
            )
            .unwrap();
            let (command_sender, _command_receiver) = mpsc::channel(1);
            let (shutdown, shutdown_receiver_service) = watch::channel(false);
            let (retrying_sender, retrying_receiver) = oneshot::channel();
            let mut retrying_sender = Some(retrying_sender);
            let service = tokio::spawn(run_ha_mqtt(
                (client, event_loop),
                Arc::new(Mutex::new(bridge)),
                (publish_acks, publish_requests),
                Vec::new(),
                command_sender,
                shutdown_receiver_service,
                move || {
                    if let Some(sender) = retrying_sender.take() {
                        let _ = sender.send(());
                    }
                },
            ));

            tokio::time::timeout(Duration::from_secs(3), retrying_receiver)
                .await
                .expect("service observed the broker disconnect")
                .expect("retry-path observer stays open");
            let _ = shutdown.send(true);
            tokio::time::timeout(Duration::from_secs(4), shutdown_receiver)
                .await
                .expect("shutdown reconnects and sends MQTT DISCONNECT")
                .expect("fake broker observes graceful DISCONNECT");
            tokio::time::timeout(Duration::from_secs(2), service)
                .await
                .expect("MQTT task shuts down")
                .expect("MQTT task joins");
            broker.await.unwrap().unwrap();
        })
        .await
        .expect("MQTT shutdown during reconnect backoff completes within the test deadline");
    }

    #[tokio::test]
    async fn home_assistant_mqtt_reconnect_shutdown_cancels_initial_retry() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let options = MqttOptions::new(
            "addon-initial-retry-shutdown-test",
            Broker::tcp("127.0.0.1", listener.local_addr().unwrap().port()),
        );
        let client = AsyncClient::new(options, 16);
        let (publisher, requests) = RumqttPublisher::new();
        let publisher = Arc::new(publisher);
        let confirmations = publisher.acks.clone();
        let bridge =
            HomeAssistantBridge::new(publisher, HomeAssistantMqttConfig::default()).unwrap();
        let (commands, _command_receiver) = mpsc::channel(1);
        let (shutdown, stop) = watch::channel(false);
        let (failed, failure) = oneshot::channel();
        let mut failed = Some(failed);
        let service = tokio::spawn(run_ha_mqtt(
            client,
            Arc::new(Mutex::new(bridge)),
            (confirmations, requests),
            Vec::new(),
            commands,
            stop,
            move || {
                if let Some(failed) = failed.take() {
                    let _ = failed.send(());
                }
            },
        ));

        let (mut first, _) = tokio::time::timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let (header, _) = read_packet(&mut first).await.unwrap();
        assert_eq!(header >> 4, 1);
        write_packet(&mut first, 0x20, &[0, 5]).await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), failure)
            .await
            .unwrap()
            .unwrap();
        shutdown.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), service)
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn offline_addon_fallback_authorizes_upstream_default_rule_controls() {
        let state_path = std::env::temp_dir().join(format!(
            "pecron-addon-default-controls-{}.json",
            std::process::id()
        ));
        let mut config = AppConfig {
            transport: TransportMode::LocalOnly,
            rule_state: unofficial_pecron_api_rs::RuleStateConfig {
                path: Some(state_path.clone()),
                ..unofficial_pecron_api_rs::RuleStateConfig::default()
            },
            devices: vec![ConfigDevice {
                product_key: "PRODUCT-DEFAULTS".into(),
                device_key: "ADDON-DEFAULTS".into(),
                name: "Offline station".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        config.rules.push(unofficial_pecron_api_rs::RuleConfig {
            name: "startup AC control".into(),
            condition: serde_json::json!({"init": true, "battery_below": 30}),
            action: serde_json::json!({"set_ac": true}),
            cooldown_minutes: Some(0),
            ..unofficial_pecron_api_rs::RuleConfig::default()
        });
        let selected = prepare_devices(&config, None).await.unwrap();
        assert_eq!(selected[0].tsl.len(), 15);
        assert_eq!(selected[0].tsl[0].datapoint_id, Some(40));

        let calls = Arc::new(AtomicUsize::new(0));
        let routers = HashMap::from([(
            "ADDON-DEFAULTS".into(),
            Arc::new(ControlRouter::new(vec![Arc::new(RecordingControlBackend(
                calls.clone(),
            ))])),
        )]);
        let mut runtime = build_addon_rule_runtime(&config, &selected, &routers, None)
            .unwrap()
            .expect("configured init rule creates an add-on runtime");

        let cache = unofficial_pecron_api_rs::MqttStatusCache::default();
        let packet = serde_json::json!({
            "battery_percentage": 20,
            "host_packet_data_jdb": {"host_packet_voltage": 52.1}
        })
        .as_object()
        .unwrap()
        .clone();
        assert!(
            cache
                .record_event(&unofficial_pecron_api_rs::CloudMqttEvent::Telemetry {
                    device_key: "ADDON-DEFAULTS".into(),
                    delta: packet.clone(),
                    accumulated: packet,
                })
                .await
        );
        let rule_subscriptions = HashMap::from([(
            "ADDON-DEFAULTS".to_owned(),
            Arc::new(cache.subscribe()) as Arc<dyn unofficial_pecron_api_rs::StatusSource>,
        )]);
        let (startup_telemetry, startup_outcomes) =
            runtime.catch_up_startup_mqtt(&rule_subscriptions).await;
        assert!(startup_outcomes.is_empty());
        let outcomes = runtime
            .initialize_with_telemetry(&startup_telemetry, 100.0, "00:00")
            .await;

        assert_eq!(outcomes.len(), 1);
        assert_eq!(outcomes[0].actions_completed, ["set_ac"]);
        assert!(outcomes[0].error.is_none());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let _ = fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn addon_does_not_replace_nonempty_malformed_cache_with_default_controls() {
        let config = AppConfig {
            transport: TransportMode::LocalOnly,
            devices: vec![ConfigDevice {
                product_key: "PRODUCT-MALFORMED".into(),
                device_key: "ADDON-MALFORMED".into(),
                tsl_cache: Some(vec![serde_json::json!({
                    "code": "ac_switch_hm",
                    "id": 40,
                    "name": "Malformed AC metadata",
                    "data_type": {"unexpected": "object"},
                    "sub_type": "RW",
                    "writable": true
                })]),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };

        let selected = prepare_devices(&config, None).await.unwrap();

        assert_eq!(selected.len(), 1);
        assert!(selected[0].tsl.is_empty());
    }

    #[tokio::test]
    async fn addon_default_control_catalog_fallback_for_an_explicitly_empty_tsl_cache() {
        let config = AppConfig {
            transport: TransportMode::LocalOnly,
            devices: vec![ConfigDevice {
                product_key: "PRODUCT-EMPTY-CACHE".into(),
                device_key: "ADDON-EMPTY-CACHE".into(),
                tsl_cache: Some(Vec::new()),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };

        let selected = prepare_devices(&config, None).await.unwrap();

        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].tsl.len(), 15);
        assert_eq!(selected[0].tsl[0].code, "ac_switch_hm");
    }

    #[tokio::test]
    async fn addon_malformed_live_tsl_authoritative_empty_catalog_stays_closed_after_restart() {
        let config = AppConfig {
            transport: TransportMode::LocalOnly,
            devices: vec![ConfigDevice {
                product_key: "PRODUCT-MALFORMED-LIVE".into(),
                device_key: "ADDON-MALFORMED-LIVE".into(),
                tsl_cache: Some(Vec::new()),
                tsl_cache_authoritative: true,
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };

        let selected = prepare_devices(&config, None).await.unwrap();

        assert_eq!(selected.len(), 1);
        assert!(selected[0].tsl.is_empty());
    }

    struct RecoveryWifiStatus {
        respond: AtomicBool,
        reads: AtomicUsize,
    }

    #[unofficial_pecron_api_rs::async_trait]
    impl unofficial_pecron_api_rs::StatusSource for RecoveryWifiStatus {
        fn kind(&self) -> unofficial_pecron_api_rs::TransportKind {
            unofficial_pecron_api_rs::TransportKind::Wifi
        }

        async fn read_status(
            &self,
            _key: &str,
        ) -> Result<Option<unofficial_pecron_api_rs::SourceObservation>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self.respond.load(Ordering::SeqCst).then(|| {
                unofficial_pecron_api_rs::SourceObservation::now(
                    json!({"battery_percentage": 71, "host_packet_data_jdb": {"host_packet_voltage": 52.1}})
                        .as_object()
                        .unwrap()
                        .clone(),
                )
            }))
        }
    }

    struct RecoveryMqttConnector {
        sessions: Mutex<VecDeque<RecoveryMqttConnection>>,
    }

    struct RecoveryMqttConnection {
        announced: bool,
        subscriptions: mpsc::UnboundedSender<String>,
        writes: mpsc::UnboundedSender<(String, Vec<u8>)>,
        events: mpsc::UnboundedReceiver<unofficial_pecron_api_rs::MqttConnectionEvent>,
    }

    #[unofficial_pecron_api_rs::async_trait]
    impl unofficial_pecron_api_rs::MqttConnector for RecoveryMqttConnector {
        async fn connect(
            &self,
            _config: &CloudMqttConfig,
        ) -> Result<Box<dyn unofficial_pecron_api_rs::MqttConnection>> {
            Ok(Box::new(self.sessions.lock().await.pop_front().unwrap()))
        }
    }

    #[unofficial_pecron_api_rs::async_trait]
    impl unofficial_pecron_api_rs::MqttConnection for RecoveryMqttConnection {
        async fn next_event(&mut self) -> Result<unofficial_pecron_api_rs::MqttConnectionEvent> {
            if !self.announced {
                self.announced = true;
                return Ok(unofficial_pecron_api_rs::MqttConnectionEvent::Connected);
            }
            self.events
                .recv()
                .await
                .ok_or_else(|| PecronError::Transport("fixture stopped".into()))
        }

        async fn subscribe(&mut self, topic: &str, qos: u8) -> Result<()> {
            assert_eq!(qos, 1);
            self.subscriptions.send(topic.to_owned()).unwrap();
            Ok(())
        }

        async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
            assert_eq!(qos, 1);
            self.writes.send((topic.to_owned(), payload)).unwrap();
            Ok(())
        }

        async fn disconnect(&mut self) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn cloud_token_renewal_rebinds_corrected_product_in_supervisor_commands() {
        tokio::time::timeout(Duration::from_secs(5), async {
            let cloud_server = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = Url::parse(&format!("http://{}", cloud_server.local_addr().unwrap())).unwrap();
            let server = tokio::spawn(async move {
                let mut requests = Vec::new();
                for body in [
                    r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjF9.fixture"}}}"#,
                    r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjQxMDI0NDQ4MDB9.fixture"}}}"#,
                    r#"{"code":4007}"#,
                    r#"{"code":200,"data":[{"deviceName":"Cabin","productKey":"new-pk","deviceKey":"DK"}]}"#,
                    r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":47,"dataType":"BOOL","subType":"RW"}]}}"#,
                ] {
                    let (mut stream, _) = cloud_server.accept().await.unwrap();
                    requests.push(read_http_request(&mut stream).await.unwrap());
                    let response = format!("HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}", body.len());
                    stream.write_all(response.as_bytes()).await.unwrap();
                    stream.shutdown().await.unwrap();
                }
                requests
            });
            let config = AppConfig {
                transport: TransportMode::MqttOnly,
                email: Some("fixture@example.invalid".into()),
                password: Some(unofficial_pecron_api_rs::SecretString::new("synthetic-pass")),
                ..AppConfig::default()
            };
            let mut client = CloudClient::with_http_client_and_base_url(unofficial_pecron_api_rs::Region::US, endpoint, reqwest::Client::new()).unwrap();
            client.login("fixture@example.invalid", "synthetic-pass").await.unwrap();
            let cloud = Arc::new(Mutex::new(client));
            let configured = ConfigDevice { product_key: "old-pk".into(), device_key: "dk".into(), ..ConfigDevice::default() };
            let stable = config_device_as_device(&configured);
            let mut selected = vec![SelectedDevice {
                device: stable.clone(), configured, account_bound: true,
                tsl: vec![unofficial_pecron_api_rs::TslProperty::from_api(&json!({
                    "code":"ac_switch_hm", "id":40, "dataType":"BOOL", "subType":"RW"
                })).unwrap()],
            }];
            let (subscriptions, mut subscribed) = mpsc::unbounded_channel();
            let (writes, mut written) = mpsc::unbounded_channel();
            let mut event_senders = Vec::new();
            let sessions = (0..2).map(|_| {
                let (events, incoming) = mpsc::unbounded_channel();
                event_senders.push(events);
                RecoveryMqttConnection { announced: false, subscriptions: subscriptions.clone(), writes: writes.clone(), events: incoming }
            }).collect();
            let connector = Arc::new(RecoveryMqttConnector { sessions: Mutex::new(sessions) });
            let cache = Arc::new(unofficial_pecron_api_rs::MqttStatusCache::default());
            let mqtt = start_cloud_mqtt(&cloud, &selected, None, cache.clone(), Some(connector), Duration::from_secs(60)).await.unwrap();
            for suffix in ["bus_", "ack_", "onl_"] {
                assert_eq!(subscribed.recv().await.unwrap(), format!("q/2/d/qdold-pkdk/{suffix}"));
            }
            let sources: Vec<Arc<dyn unofficial_pecron_api_rs::StatusSource>> = vec![Arc::new(
                unofficial_pecron_api_rs::CloudMqttStatusSource::new(&cache, mqtt.handle.clone()),
            )];
            let interval = Duration::from_secs(70);
            let coordinator = TransportCoordinator::new(TransportPolicy::new(config.transport, interval).unwrap(), "E300LFP", sources).unwrap();
            let monitor = Monitor::new(MonitorPolicy::new(interval, config.transport).unwrap(), vec![MonitorDevice::new(stable.clone(), Arc::new(coordinator))]).unwrap();
            let mut local = AddonLocalSessions::default();
            let mut routers = build_control_routers(&config, &selected, &local, Some(&cloud), Some(mqtt.handle.clone())).await.unwrap();
            let (publisher, _requests) = RumqttPublisher::new();
            let mut bridge = HomeAssistantBridge::new(Arc::new(publisher), HomeAssistantMqttConfig::default()).unwrap();
            bridge.register_device(&stable, &selected[0].tsl).unwrap();
            assert!(bridge.seed_retained_state("dk", true, br#"{"soc_percent":88,"voltage":52}"#));
            let bridge = Arc::new(Mutex::new(bridge));
            let (ha_client, _unused_event_loop) = AsyncClient::new(MqttOptions::new("renewal-ha-fixture", Broker::tcp("127.0.0.1", 1883)), 8);
            execute_ha_command(&bridge, &routers, &selected, "pecron/dk/ac/set", "ON").await;
            let packet_id = |payload: Vec<u8>| {
                let packet = unofficial_pecron_api_rs::protocol::parse_unstuffed_packet(&payload).unwrap();
                assert_eq!(packet.command, 0x0013);
                unofficial_pecron_api_rs::protocol::parse_fields(&packet.payload).unwrap()[0].id
            };
            assert_eq!(packet_id(written.recv().await.unwrap().1), 40);
            let (renewal, mut handoffs) = start_addon_token_renewal(&config, &cloud, &selected, None, Some(&mqtt), None).unwrap();
            let handoff = handoffs.recv().await.unwrap();
            assert!(cloud.lock().await.tokens().is_none());
            let discovery = apply_addon_renewal_handoff(&handoff, &cloud, Some(&mqtt.handle), AddonRecoveryTargets {
                mode: config.transport, monitor: &monitor, mqtt_cache: &cache, local_sessions: &mut local,
                selected: &mut selected, control_routers: &mut routers, rule_runtime: &mut None,
                restore_runtime: None, bridge: &bridge, ha_client: &ha_client,
            }).await.unwrap();
            handoff.routes_installed();
            for suffix in ["bus_", "ack_", "onl_"] {
                assert_eq!(subscribed.recv().await.unwrap(), format!("q/2/d/qdnew-pkDK/{suffix}"));
            }
            assert_eq!(selected[0].device.device_key, "dk");
            {
                let mut bridge = bridge.lock().await;
                assert!(bridge.cached_state("dk").unwrap().is_empty());
                assert!(!bridge.seed_retained_state("dk", true, br#"{"soc_percent":88,"voltage":52}"#));
            }
            execute_ha_command(&bridge, &routers, &selected, "pecron/dk/ac/set", "OFF").await;
            let (topic, payload) = written.recv().await.unwrap();
            assert_eq!(topic, "q/1/d/qdnew-pkDK/bus");
            assert_eq!(packet_id(payload), 47);
            cancel_addon_task(Some(discovery)).await;
            renewal.stop().await;
            mqtt.stop().await;
            drop(event_senders);
            assert_eq!(server.await.unwrap().len(), 5);
        }).await.expect("the renewed add-on routes the same Home Assistant control to the corrected channel");
    }

    #[tokio::test]
    async fn addon_automatic_cloud_recovery_keeps_local_and_ha_live() {
        tokio::time::timeout(Duration::from_secs(10), async {
            use unofficial_pecron_api_rs::{TransportKind, TslProperty};

            let cloud_server = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = cloud_server.local_addr().unwrap();
            let base_url = Url::parse(&format!("http://{address}")).unwrap();
            let (stalled, stall_seen) = oneshot::channel();
            let (resume, gate) = oneshot::channel();
            let cloud_server = tokio::spawn(async move {
                let responses = [
                    r#"{"code":5001}"#,
                    r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
                    r#"{"code":200,"data":{}}"#,
                    r#"{"code":200,"data":{"list":[{"deviceName":"Cabin","productKey":"PK-NOW","deviceKey":"DK","onlineStatus":"1"}]}}"#,
                    r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":47,"name":"AC switch","dataType":"BOOL","subType":"RW"}]}}"#,
                    r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"86","dataType":"INT"},{"resourceCode":"total_output_power","resourceValce":"18","dataType":"INT"}]}}"#,
                    r#"{"code":200,"data":{"successList":[{"data":{"productKey":"PK-NOW","deviceKey":"dk"},"ticket":"verified"}],"failureList":[]}}"#,
                ];
                let mut requests = Vec::new();
                let mut hold = Some((stalled, gate));
                for (index, body) in responses.into_iter().enumerate() {
                    let (mut connection, _) = cloud_server.accept().await.unwrap();
                    requests.push(read_http_request(&mut connection).await.unwrap());
                    if index == 1 {
                        let (stalled, resume) = hold.take().unwrap();
                        stalled.send(()).unwrap();
                        resume.await.unwrap();
                    }
                    let response = format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    connection.write_all(response.as_bytes()).await.unwrap();
                    connection.shutdown().await.unwrap();
                }
                requests
            });
            let new_client = move || CloudClient::with_http_client_and_base_url(
                unofficial_pecron_api_rs::Region::US, base_url.clone(), reqwest::Client::new()
            ).unwrap();
            let mut startup = new_client();
            let error = startup.login("fixture@example.invalid", "fixture-password").await.unwrap_err();
            assert!(matches!(error, PecronError::Authentication { code: Some(5001), .. }));

            let configured = ConfigDevice {
                product_key: "old-pk".into(),
                device_key: "dk".into(),
                ..ConfigDevice::default()
            };
            let old_ac = TslProperty::from_api(&json!({"code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"})).unwrap();
            let entry = SelectedDevice {
                device: config_device_as_device(&configured),
                configured,
                account_bound: false,
                tsl: vec![old_ac],
            };
            let local = vec![entry.clone()];
            let catalog_path = std::env::temp_dir().join(format!("pecron-addon-recovery-{}-{}.json", std::process::id(), CONTROL_CATALOG_TEMP_ID.fetch_add(1, Ordering::Relaxed)));
            let mut catalog_state = ControlCatalogStateStore::load(&catalog_path, std::slice::from_ref(&entry.configured));
            catalog_state.observe_live_catalog(&entry.configured, true, &entry.tsl, None);
            catalog_state.save().unwrap();
            let catalog_state = Mutex::new(catalog_state);
            let interval = Duration::from_secs(70);
            let cache = Arc::new(unofficial_pecron_api_rs::MqttStatusCache::default());
            let source = Arc::new(RecoveryWifiStatus {
                respond: AtomicBool::new(true),
                reads: AtomicUsize::new(0),
            });
            let status_tsl = unofficial_pecron_api_rs::transport::selection::StatusTsl::new(entry.tsl.clone());
            let mut transport_policy = TransportPolicy::new(TransportMode::Automatic, interval).unwrap();
            transport_policy.stale_after = Duration::from_millis(100);
            let coordinator = Arc::new(TransportCoordinator::new(
                transport_policy.clone(),
                "E300LFP",
                vec![source.clone()],
            ).unwrap().with_status_tsl(status_tsl));
            let monitor = Monitor::new(
                MonitorPolicy::new(interval, TransportMode::Automatic).unwrap(),
                vec![MonitorDevice::new(entry.device.clone(), coordinator.clone())],
            ).unwrap();

            let ha_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let ha_port = ha_listener.local_addr().unwrap().port();
            let (will, _will_seen) = oneshot::channel();
            let (online, online_seen) = oneshot::channel();
            let (disconnected, disconnect_seen) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_availability_broker(ha_listener, will, online, disconnected));
            let mqtt_options = home_assistant_mqtt_options(
                &unofficial_pecron_api_rs::HomeAssistantConfig {
                    mqtt_host: Some("127.0.0.1".into()),
                    mqtt_port: Some(ha_port),
                    ..unofficial_pecron_api_rs::HomeAssistantConfig::default()
                },
                "recovery-ha",
            ).unwrap();
            let (client, event_loop) = AsyncClient::new(mqtt_options, 16);
            let (publisher, requests) = RumqttPublisher::new();
            let acks = publisher.acks.clone();
            let stop_replay = acks.stop_replay.clone();
            let mut bridge = HomeAssistantBridge::new(
                Arc::new(publisher),
                HomeAssistantMqttConfig { clear_discovery_on_connect: false, ..HomeAssistantMqttConfig::default() },
            ).unwrap();
            bridge.register_device(&entry.device, &entry.tsl).unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (commands, _receiver) = mpsc::channel(1);
            let (ha_shutdown, ha_shutdown_rx) = watch::channel(false);
            let ha_service = tokio::spawn(run_ha_mqtt(
                (client.clone(), event_loop), bridge.clone(), (acks, requests),
                vec!["dk".into()], commands, ha_shutdown_rx, || {},
            ));

            let recovery = tokio::spawn(async move {
                retry_addon_cloud(Duration::from_millis(5), || async {
                    let mut client = new_client();
                    client.login("fixture@example.invalid", "fixture-password").await?;
                    resolve_addon_cloud_recovery(client, &local, &catalog_state).await
                }).await
            });
            stall_seen.await.unwrap();
            assert!(!recovery.is_finished());
            online_seen.await.expect("HA connects while the cloud probe is stalled");
            let local_snapshot = monitor.poll_once().await.unwrap();
            assert_eq!(local_snapshot.devices[0].source, Some(TransportKind::Wifi));
            assert_eq!(local_snapshot.devices[0].telemetry.as_ref().unwrap().battery_percentage, Some(71));
            assert_eq!(source.reads.load(Ordering::SeqCst), 1);
            bridge.lock().await.publish_snapshot(&local_snapshot, std::slice::from_ref(&entry.device)).await.unwrap();
            let rule_config: AppConfig = serde_norway::from_str(r#"
rules:
  - name: Shut down AC when low
    device_key: dk
    condition: { battery_below: 75 }
    action: { set_ac: false }
    cooldown_minutes: 30
"#).unwrap();
            let calls = Arc::new(AtomicUsize::new(0));
            let mut routers = HashMap::from([(
                "dk".into(),
                Arc::new(ControlRouter::new(vec![Arc::new(RecordingControlBackend(calls.clone()))])),
            )]);
            let mut rules = build_addon_rule_runtime(&rule_config, std::slice::from_ref(&entry), &routers, None).unwrap();
            let (now, local_time) = unofficial_pecron_api_rs::rules::managed_rule_clock();
            let outcomes = evaluate_addon_rule_snapshot(&mut rules, &local_snapshot, now, &local_time).await;
            assert_eq!(outcomes.len(), 1);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
            resume.send(()).unwrap();

            let recovered = recovery.await.unwrap();
            assert!(recovered.selected[0].account_bound);
            assert_eq!(recovered.selected[0].tsl[0].datapoint_id, Some(47));
            let cloud = recovered.client.clone();
            let wire = recovered.canonical["dk"].clone();
            assert_eq!(wire.device_key, "DK");
            let (subscriptions, mut subscribed) = mpsc::unbounded_channel();
            let (writes, mut written) = mpsc::unbounded_channel();
            let (events, incoming) = mpsc::unbounded_channel();
            let connector = Arc::new(RecoveryMqttConnector {
                sessions: Mutex::new(VecDeque::from([RecoveryMqttConnection {
                    announced: false, subscriptions, writes, events: incoming,
                }])),
            });
            let mut selected = vec![entry.clone()];
            let (cloud_mqtt, discovery) = restore_addon_cloud(
                recovered, AddonRecoveryTargets {
                    mode: TransportMode::Automatic,
                    monitor: &monitor,
                    mqtt_cache: &cache,
                    local_sessions: &mut AddonLocalSessions::default(),
                    selected: &mut selected,
                    control_routers: &mut routers,
                    rule_runtime: &mut rules,
                    restore_runtime: None,
                    bridge: &bridge,
                    ha_client: &client,
                },
                Some(connector),
                Duration::from_secs(60),
            ).await;
            assert!(cloud_mqtt.is_some());
            discovery.unwrap().await.unwrap();
            assert_eq!(selected[0].device.device_key, "dk");
            for suffix in ["bus_", "ack_", "onl_"] {
                assert_eq!(subscribed.recv().await.unwrap(), format!("q/2/d/qdPK-NOWDK/{suffix}"));
            }

            source.respond.store(false, Ordering::SeqCst);
            tokio::time::sleep(transport_policy.stale_after).await;
            let updated = monitor.poll_once().await.unwrap();
            assert_eq!(updated.devices[0].source, Some(TransportKind::CloudRest));
            assert_eq!(updated.devices[0].telemetry.as_ref().unwrap().battery_percentage, Some(86));

            let mqtt_snapshots = cache.subscribe();
            events.send(unofficial_pecron_api_rs::MqttConnectionEvent::Message {
                topic: "q/2/d/qdPK-NOWDK/bus_".into(),
                payload: br#"{"data":{"kv":{"battery_percentage":72,"total_output_power":17,"host_packet_data_jdb":{"host_packet_voltage":52.1}}}}"#.to_vec(),
            }).unwrap();
            loop {
                if let Some(read) = mqtt_snapshots.read("dk").await.observation {
                    assert_eq!(read.values["battery_percentage"], 72);
                    break;
                }
                tokio::task::yield_now().await;
            }
            let mqtt_snapshot = monitor.poll_once().await.unwrap();
            assert_eq!(mqtt_snapshot.devices[0].source, Some(TransportKind::CloudMqtt));
            assert_eq!(mqtt_snapshot.devices[0].telemetry.as_ref().unwrap().battery_percentage, Some(72));
            let (now, local_time) = unofficial_pecron_api_rs::rules::managed_rule_clock();
            let outcomes = evaluate_addon_rule_snapshot(&mut rules, &mqtt_snapshot, now, &local_time).await;
            assert!(outcomes.is_empty(), "recovery retains the existing rule cooldown");

            execute_ha_command(&bridge, &routers, &selected, "pecron/dk/ac/set", "ON").await;
            loop {
                let (topic, bytes) = written.recv().await.unwrap();
                let packet = unofficial_pecron_api_rs::protocol::parse_unstuffed_packet(&bytes).unwrap();
                if packet.command == 0x0013 {
                    assert_eq!(topic, "q/1/d/qdPK-NOWDK/bus");
                    assert_eq!(unofficial_pecron_api_rs::protocol::parse_fields(&packet.payload).unwrap()[0].id, 47);
                    break;
                }
            }
            let bound = &selected[0];
            let rest = unofficial_pecron_api_rs::CloudRestControlSession::new(Some(cloud), vec![wire]);
            let router = build_device_control_router(TransportMode::RestOnly, bound, &AddonLocalSessions::default(), &rest, None).await.unwrap();
            let result = router.set(
                &bound.device, &bound.tsl[0], unofficial_pecron_api_rs::PropertyValue::Bool(true), false,
            ).await.unwrap();
            assert_eq!(result.transport, TransportKind::CloudRest);

            finish_addon_runtime(Ok(Ok(())), &bridge, stop_replay, ha_shutdown, ha_service, cloud_mqtt).await.unwrap();
            disconnect_seen.await.unwrap();
            broker.await.unwrap().unwrap();
            let requests = cloud_server.await.unwrap();
            let control = String::from_utf8_lossy(requests.last().unwrap());
            assert!(control.contains("batchControlDevice"));
            assert!(control.contains(r#""productKey":"PK-NOW""#));
            assert!(control.contains(r#""deviceKey":"DK""#));
            let mut restarted = ControlCatalogStateStore::load(&catalog_path, std::slice::from_ref(&entry.configured));
            let offline_tsl = restarted.cached_catalog(&entry.configured, None).unwrap();
            assert_eq!(offline_tsl[0].datapoint_id, Some(40), "corrected ID 47 must not become the old product's offline catalog");
            fs::remove_file(catalog_path).unwrap();
        }).await.expect("the add-on recovers while the monitor and HA broker remain responsive");
    }

    #[test]
    fn addon_automatic_cloud_recovery_keeps_local_and_ha_live_only_on_unplanned_fallback() {
        assert!(addon_cloud_recovery_eligible(
            TransportMode::Automatic,
            true,
            false
        ));
        assert!(!addon_cloud_recovery_eligible(
            TransportMode::Automatic,
            false,
            false
        ));
        assert!(!addon_cloud_recovery_eligible(
            TransportMode::Automatic,
            true,
            true
        ));
        for mode in [
            TransportMode::WifiOnly,
            TransportMode::BleOnly,
            TransportMode::LocalOnly,
            TransportMode::RestOnly,
        ] {
            assert!(!addon_cloud_recovery_eligible(mode, true, false));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn addon_automatic_cloud_recovery_keeps_local_and_ha_live_when_probe_is_cancelled() {
        let (first_attempt, mut first_seen) = mpsc::unbounded_channel();
        let (held, released) = oneshot::channel::<()>();
        let mut held = Some(held);
        let task = tokio::spawn(async move {
            retry_addon_cloud(Duration::from_secs(1), || {
                let first_attempt = first_attempt.clone();
                let held = held.take().unwrap();
                async move {
                    first_attempt.send(()).unwrap();
                    let _held = held;
                    std::future::pending::<Result<()>>().await
                }
            })
            .await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(999)).await;
        assert!(first_seen.try_recv().is_err());
        tokio::time::advance(Duration::from_millis(1)).await;
        first_seen.recv().await.unwrap();
        cancel_addon_task(Some(task)).await;
        assert!(
            released.await.is_err(),
            "cancellation dropped the pending probe"
        );
    }

    #[tokio::test]
    async fn recovered_cloud_hydrates_missing_readonly_local_routes_in_addon() {
        struct ExistingBle(RecoveryWifiStatus);
        #[unofficial_pecron_api_rs::async_trait]
        impl StatusSource for ExistingBle {
            fn kind(&self) -> unofficial_pecron_api_rs::TransportKind {
                unofficial_pecron_api_rs::TransportKind::Ble
            }

            async fn read_status(
                &self,
                device_key: &str,
            ) -> Result<Option<unofficial_pecron_api_rs::SourceObservation>> {
                self.0.read_status(device_key).await
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for body in [
                r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
                r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#,
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                requests.push(read_http_request(&mut stream).await.unwrap());
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            requests
        });
        let mut cloud = CloudClient::with_http_client_and_base_url(
            unofficial_pecron_api_rs::Region::US,
            Url::parse(&format!("http://{address}")).unwrap(),
            reqwest::Client::new(),
        )
        .unwrap();
        cloud
            .login("synthetic@example.invalid", "synthetic-password")
            .await
            .unwrap();
        let configured = ConfigDevice {
            product_key: "OLD-PK".into(),
            device_key: "station".into(),
            lan_ip: Some("192.0.2.9".parse().unwrap()),
            ble_enabled: Some(false),
            ble_address: Some("AA:BB:CC:DD:EE:FF".into()),
            ..Default::default()
        };
        let device = config_device_as_device(&configured);
        let interval = Duration::from_secs(70);
        let coordinator = Arc::new(
            TransportCoordinator::new(
                TransportPolicy::new(TransportMode::Automatic, interval).unwrap(),
                "E300LFP",
                vec![Arc::new(ExistingBle(RecoveryWifiStatus {
                    respond: AtomicBool::new(true),
                    reads: AtomicUsize::new(0),
                }))],
            )
            .unwrap(),
        );
        let monitor = Monitor::new(
            MonitorPolicy::new(interval, TransportMode::Automatic).unwrap(),
            vec![MonitorDevice::new(device.clone(), coordinator.clone())],
        )
        .unwrap();
        assert_eq!(
            monitor.poll_once().await.unwrap().devices[0].source,
            Some(unofficial_pecron_api_rs::TransportKind::Ble)
        );
        let wire = Device {
            product_key: "NEW-PK".into(),
            device_key: "STATION".into(),
            ..device.clone()
        };
        let mut recovery = AddonCloudRecovery {
            client: Arc::new(Mutex::new(cloud)),
            selected: vec![SelectedDevice {
                device: Device {
                    product_key: wire.product_key.clone(),
                    ..device
                },
                configured: configured.clone(),
                account_bound: true,
                tsl: unofficial_pecron_api_rs::default_control_tsl(),
            }],
            canonical: HashMap::from([("station".into(), wire)]),
            account_status: AccountDeviceSnapshot::default(),
            local_routes: HashMap::new(),
        };
        prepare_addon_local_recovery(&mut recovery, &monitor, TransportMode::Automatic).await;
        assert!(configured.auth_key.is_none());
        assert!(recovery.selected[0].configured.local_auth_key().is_some());
        assert!(recovery.local_routes["station"].wifi.is_some());
        #[cfg(feature = "ble")]
        assert!(recovery.local_routes["station"].ble.is_none());
        let mut sessions = AddonLocalSessions::default();
        recovery
            .local_routes
            .remove("station")
            .unwrap()
            .attach(&monitor.devices()[0], &mut sessions)
            .await;
        assert_eq!(sessions.wifi["station"].address(), configured.lan_ip);
        assert!(
            coordinator
                .has_status_source(unofficial_pecron_api_rs::TransportKind::Wifi)
                .await
        );
        assert!(
            coordinator
                .has_status_source(unofficial_pecron_api_rs::TransportKind::Ble)
                .await
        );
        prepare_addon_local_recovery(&mut recovery, &monitor, TransportMode::Automatic).await;
        assert!(recovery.local_routes.is_empty());
        assert_eq!(sessions.wifi.len(), 1);
        let requests = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        let auth_read = String::from_utf8_lossy(&requests[1]);
        assert!(auth_read.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(auth_read.ends_with("pk=NEW-PK&dk=STATION"));
    }

    #[tokio::test]
    async fn managed_local_init_fetches_missing_readonly_auth_key_for_corrected_addon_binding() {
        let responses = [
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":{"list":[{"deviceName":"Cabin E300","productKey":"PK-CURRENT","deviceKey":"DK-ONE","onlineStatus":"1"}]}}"#,
            r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#,
            r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":42,"name":"AC switch","dataType":"BOOL","subType":"RW"}]}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":{"list":[{"deviceName":"Cabin E300","productKey":"PK-CURRENT","deviceKey":"DK-ONE","onlineStatus":"1"}]}}"#,
            r#"{"code":200,"data":{"productName":"Verified station"}}"#,
            r#"{"code":200,"data":[]}"#,
            r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":43,"name":"AC switch","dataType":"BOOL","subType":"RW"}]}}"#,
        ];
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for body in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                requests.push(read_http_request(&mut stream).await.unwrap());
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            requests
        });
        let mut cloud = CloudClient::with_http_client_and_base_url(
            unofficial_pecron_api_rs::Region::US,
            Url::parse(&format!("http://{address}")).unwrap(),
            reqwest::Client::new(),
        )
        .unwrap();
        cloud
            .login("synthetic@example.invalid", "synthetic-password")
            .await
            .unwrap();
        let cloud = Arc::new(Mutex::new(cloud));

        let config = AppConfig {
            transport: TransportMode::Automatic,
            devices: vec![ConfigDevice {
                product_key: "pk-stale".into(),
                device_key: "dk-one".into(),
                name: "Old config name".into(),
                lan_ip: Some("192.0.2.10".parse().unwrap()),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        let selected = prepare_devices(&config, Some(&cloud)).await.unwrap();
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].device.product_key, "PK-CURRENT");
        assert_eq!(selected[0].device.device_key, "DK-ONE");
        assert_eq!(selected[0].device.device_name, "Cabin E300");
        assert!(selected[0].account_bound);
        assert_eq!(selected[0].tsl[0].datapoint_id, Some(42));
        assert!(config.devices[0].auth_key.is_none());
        assert_eq!(
            selected[0]
                .configured
                .auth_key
                .as_ref()
                .unwrap()
                .expose_secret(),
            "MDEyMzQ1Njc4OWFiY2RlZg=="
        );
        let local_config = AppConfig {
            transport: TransportMode::WifiOnly,
            ..config.clone()
        };
        let mut sessions = AddonLocalSessions::default();
        assert!(
            build_monitor(
                &local_config,
                &selected,
                &mut sessions,
                None,
                &Arc::new(unofficial_pecron_api_rs::MqttStatusCache::default()),
                None,
            )
            .await
            .is_ok()
        );

        let unbound_config = AppConfig {
            transport: TransportMode::CloudOnly,
            devices: vec![ConfigDevice {
                product_key: "pk-stale".into(),
                device_key: "not-bound".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        assert!(matches!(
            prepare_devices(&unbound_config, Some(&cloud)).await,
            Err(PecronError::DeviceNotFound(_))
        ));

        let verified_config = AppConfig {
            transport: TransportMode::CloudOnly,
            devices: vec![ConfigDevice {
                product_key: "binding-pk".into(),
                device_key: "verified-only".into(),
                name: "Configured station".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        let selected = prepare_devices(&verified_config, Some(&cloud))
            .await
            .unwrap();
        assert!(selected[0].account_bound);
        assert_eq!(selected[0].device.product_name, "Verified station");
        assert_eq!(selected[0].tsl[0].datapoint_id, Some(43));

        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 10);
        assert!(String::from_utf8_lossy(&requests[1]).contains("getDeviceBindingInfo"));
        assert!(String::from_utf8_lossy(&requests[2]).contains("userDeviceList"));
        let read_key = String::from_utf8_lossy(&requests[3]);
        assert!(read_key.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(read_key.ends_with("pk=PK-CURRENT&dk=DK-ONE"));
        let tsl_request = String::from_utf8_lossy(&requests[4]);
        assert!(tsl_request.contains("productTSL"));
        assert!(tsl_request.contains("pk=PK-CURRENT"));
        assert!(String::from_utf8_lossy(&requests[6]).contains("userDeviceList"));
        assert!(String::from_utf8_lossy(&requests[7]).contains("getDeviceBindingInfo"));
        assert!(String::from_utf8_lossy(&requests[8]).contains("userDeviceList"));
        let verified_tsl = String::from_utf8_lossy(&requests[9]);
        assert!(verified_tsl.contains("productTSL") && verified_tsl.contains("pk=binding-pk"));
    }
}

#[cfg(test)]
mod healthcheck_tests {
    use std::{fs, time::Duration};

    use super::{
        RumqttPublishAcks, RumqttPublishRequest, RumqttPublisher, clear_previous_health,
        graceful_mqtt_disconnect, healthcheck_is_fresh, parse_health_age_override,
    };
    use rumqttc_ha::{AsyncClient, Broker, MqttOptions, QoS};
    use tokio::sync::oneshot;
    use unofficial_pecron_api_rs::{AddonHealth, HaMqttMessage, HaMqttPublisher};

    fn temporary_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "pecron-addon-healthcheck-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    fn heartbeat(poll_interval_seconds: u64, unavailable_count: usize) -> AddonHealth {
        AddonHealth {
            healthy: true,
            updated_at_unix_ms: 10_000,
            poll_interval_seconds,
            device_count: 1,
            unavailable_count,
            error_class: None,
        }
    }

    #[test]
    fn healthcheck_default_age_tracks_poll_cadence_and_unavailable_stations() {
        let root = temporary_path("cadence");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("health.json");

        for (poll_interval_seconds, max_age_seconds) in [(70, 300), (3_600, 3_660)] {
            let snapshot = heartbeat(poll_interval_seconds, 1);
            snapshot.write_private(&path).unwrap();
            assert_eq!(
                snapshot.default_health_max_age(),
                Duration::from_secs(max_age_seconds)
            );
            assert!(healthcheck_is_fresh(
                &path,
                snapshot.updated_at_unix_ms + max_age_seconds * 1_000,
                None
            ));
            assert!(!healthcheck_is_fresh(
                &path,
                snapshot.updated_at_unix_ms + (max_age_seconds + 1) * 1_000,
                None
            ));
        }

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn healthcheck_override_and_invalid_snapshots_use_the_executable_decision() {
        assert_eq!(parse_health_age_override(None), None);
        assert_eq!(parse_health_age_override(Some("")), None);
        assert_eq!(parse_health_age_override(Some("0")), None);
        assert_eq!(parse_health_age_override(Some("bad")), None);
        let max_age_override = parse_health_age_override(Some("10"));
        assert_eq!(max_age_override, Some(Duration::from_secs(10)));

        let root = temporary_path("override");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("health.json");
        assert!(!healthcheck_is_fresh(&path, 20_000, None));

        let snapshot = heartbeat(3_600, 0);
        snapshot.write_private(&path).unwrap();
        assert!(healthcheck_is_fresh(&path, 20_000, max_age_override));
        assert!(!healthcheck_is_fresh(&path, 20_001, max_age_override));
        assert!(!healthcheck_is_fresh(
            &path,
            snapshot.updated_at_unix_ms - 1,
            max_age_override
        ));

        fs::write(&path, b"not json").unwrap();
        assert!(!healthcheck_is_fresh(&path, 20_000, None));
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn healthcheck_preserves_legacy_snapshots_and_rejects_unhealthy_cycles() {
        let root = temporary_path("legacy");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("health.json");
        let legacy_snapshot = serde_json::json!({
            "healthy": true,
            "updated_at_unix_ms": 10_000,
            "device_count": 1,
            "unavailable_count": 1,
            "error_class": null
        });
        fs::write(&path, serde_json::to_vec(&legacy_snapshot).unwrap()).unwrap();
        assert!(healthcheck_is_fresh(&path, 310_000, None));
        assert!(!healthcheck_is_fresh(&path, 310_001, None));

        let mut unhealthy = heartbeat(70, 0);
        unhealthy.healthy = false;
        unhealthy.write_private(&path).unwrap();
        assert!(!healthcheck_is_fresh(&path, 11_000, None));

        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn startup_removes_heartbeat_from_a_previous_monitor_instance() {
        let root = temporary_path("restart");
        fs::create_dir_all(&root).unwrap();
        let path = root.join("health.json");
        let snapshot = heartbeat(3_600, 0);
        snapshot.write_private(&path).unwrap();
        assert!(healthcheck_is_fresh(
            &path,
            snapshot.updated_at_unix_ms + 1_000,
            None
        ));

        clear_previous_health(&path).unwrap();
        assert!(!healthcheck_is_fresh(
            &path,
            snapshot.updated_at_unix_ms + 1_000,
            None
        ));
        clear_previous_health(&path).unwrap();
        fs::remove_dir_all(root).unwrap();
    }

    #[tokio::test]
    async fn mqtt_publish_returns_without_waiting_when_dispatch_queue_is_full() {
        let (publisher, _requests) = RumqttPublisher::new();
        publisher.acks.set_connected(true);
        let message = HaMqttMessage {
            topic: "pecron/test/state".into(),
            payload: "{}".into(),
            qos: 1,
            retain: true,
        };

        for _ in 0..256 {
            let (dispatched, _receiver) = oneshot::channel();
            publisher
                .requests
                .try_send(RumqttPublishRequest {
                    message: message.clone(),
                    acknowledgement: None,
                    dispatched,
                })
                .unwrap();
        }
        let second = tokio::time::timeout(Duration::from_millis(100), publisher.publish(message))
            .await
            .expect("a full dispatch queue must not block monitor-cycle consumption");
        assert!(second.is_err());
    }

    #[tokio::test]
    async fn mqtt_retransmission_keeps_its_ack_association_ahead_of_new_publishes() {
        let publish_acks = RumqttPublishAcks::default();
        let (old_waiter, old_result) = oneshot::channel();
        publish_acks.queued.lock().await.push_back(Some(old_waiter));
        publish_acks.outgoing_publish(7).await;
        publish_acks.queued.lock().await.push_back(None);
        publish_acks.fail_waiters_preserving_packets().await;
        assert_eq!(old_result.await, Ok(false));

        let (new_waiter, mut new_result) = oneshot::channel();
        publish_acks.queued.lock().await.push_back(Some(new_waiter));

        // The resumed session retransmits packet 7, then sends the older
        // queued request as 8, before the new confirmed publish as 9.
        publish_acks.outgoing_publish(7).await;
        publish_acks.acknowledge(7).await;
        publish_acks.outgoing_publish(8).await;
        publish_acks.acknowledge(8).await;
        assert!(matches!(
            new_result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));

        publish_acks.outgoing_publish(9).await;
        publish_acks.acknowledge(9).await;
        assert_eq!(new_result.await, Ok(true));
    }

    #[tokio::test]
    async fn clean_reconnect_ignores_buffered_old_publish_event_for_reused_packet_id() {
        let publish_acks = RumqttPublishAcks::default();
        let (old_waiter, old_result) = oneshot::channel();
        publish_acks.queued.lock().await.push_back(Some(old_waiter));
        publish_acks.outgoing_publish(7).await;
        publish_acks.fail_pending().await;
        assert_eq!(old_result.await, Ok(false));

        // A clean CONNACK clears rumqttc's old pending packets. Its already
        // buffered Outgoing event can still arrive, so don't let that event
        // claim a new request queued for a reused packet ID.
        publish_acks.begin_clean_session_drain();
        let (new_waiter, mut new_result) = oneshot::channel();
        publish_acks.queued.lock().await.push_back(Some(new_waiter));
        publish_acks.outgoing_publish(7).await;
        publish_acks.acknowledge(7).await;
        assert!(matches!(
            new_result.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(publish_acks.in_flight.lock().await.is_empty());
        assert_eq!(publish_acks.queued.lock().await.len(), 1);

        // After the event queue has been quiet and new requests are admitted,
        // the new publish owns ID 7 and only its PUBACK resolves the waiter.
        publish_acks.finish_clean_session_drain();
        publish_acks.outgoing_publish(7).await;
        publish_acks.acknowledge(7).await;
        assert_eq!(new_result.await, Ok(true));
    }

    #[tokio::test]
    async fn mqtt_shutdown_remains_bounded_when_outbound_queue_is_full() {
        let options = MqttOptions::new("pecron-bounded-shutdown-test", Broker::tcp("127.0.0.1", 1));
        let (client, mut event_loop) = AsyncClient::new(options, 1);
        client
            .try_publish("pecron/test/state", QoS::AtLeastOnce, true, "{}")
            .unwrap();
        let publish_acks = RumqttPublishAcks::default();

        tokio::time::timeout(
            Duration::from_secs(4),
            graceful_mqtt_disconnect(&client, &mut event_loop, &publish_acks),
        )
        .await
        .expect("shutdown bounds disconnect enqueue and event-loop draining");
    }
}
