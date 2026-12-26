//! Baseline cloud API command-line interface. The binary owns its Tokio
//! runtime; library users continue to own their runtime.

use std::{
    collections::HashMap,
    fmt,
    future::Future,
    io::{self, IsTerminal, Write},
    path::PathBuf,
    str::FromStr,
    sync::Arc,
    time::{Duration, Instant},
};

use clap::{ArgAction, CommandFactory, Parser, Subcommand, ValueEnum};
use serde_json::{Map, Value, json};
use zeroize::Zeroize;

use crate::{
    AlertManager, AppConfig, CloudClient, CloudDiagnosticApi, CloudRecoveryCooldown,
    CloudRecoveryState, ControlAlias, ControlBackend, ControlProbePolicy, ControlRouter, Device,
    DeviceProperties, ManagedRuleRuntime, Monitor, MonitorDevice, MonitorPolicy, MonitorSnapshot,
    PecronError, ProcessRuleCommandExecutor, PropertyValue, Region, Result, RoutedRuleExecutor,
    RuleDevice, RuleExecution, TransportCoordinator, TransportMode, TransportPolicy, TslEnumValue,
    TslProperty,
    config::{
        AuthenticatedWifiAddressDiscovery, ConfigDevice, ConfigRegion, ConfigStore, Ipv4Subnet,
        build_lan_discovery_adapters, detect_default_lan_subnet, discover_lan_devices,
    },
    controls::{
        CloudRestControlBackend, CloudRestControlSession, WifiControlBackend,
        control_datapoints_for_tsl, is_default_control_tsl, resolve_switch_alias,
        select_control_tsl_catalog,
    },
    diagnostics::DiagnosticReport,
    rules::ManagedControlCatalog,
    transport::selection::{
        CloudRestStatusSource, LanAddressPersister, MqttStatusCache, PollIntervalGuidanceTarget,
        RecoveringWifiStatusSource, StatusSource, StatusTsl, TcpWifiStatusSourceFactory,
        WifiAddressDiscovery, WifiSessionCoordinator,
    },
    transport::tcp::LocalTcpTransport,
    warmup::{HighFrequencyWarmupSession, HighFrequencyWarmupTarget},
};

#[cfg(feature = "cloud-mqtt")]
use crate::warmup::{CloudHighFrequencyReportingControl, HighFrequencyWarmupPolicy};

#[cfg(feature = "cloud-mqtt")]
use crate::CloudTokens;

#[cfg(feature = "cloud-mqtt")]
use crate::cloud::mqtt::{CloudMqttConfig, CloudMqttHandle, CloudMqttSession};

#[cfg(target_os = "linux")]
mod systemd;

#[path = "ha_mqtt_runtime.rs"]
mod ha_mqtt_runtime;
#[path = "cli/home_assistant.rs"]
mod home_assistant;

fn log_safe(context: &str, _error: &PecronError) {
    eprintln!("pecron: {context}");
}

#[derive(Parser)]
#[command(
    name = "pecron",
    version,
    about = "Read, monitor, and explicitly control Pecron devices over cloud and local transports"
)]
struct Cli {
    /// Cloud region (us, eu, or cn). Defaults to PECRON_REGION, config, or us.
    #[arg(short, long, global = true, value_enum, env = "PECRON_REGION")]
    region: Option<CliRegion>,
    /// Account email. Defaults to PECRON_EMAIL or an interactive prompt.
    #[arg(short, long, global = true, env = "PECRON_EMAIL")]
    email: Option<String>,
    /// Password. Defaults to PECRON_PASSWORD or a no-echo prompt.
    #[arg(
        short,
        long,
        global = true,
        env = "PECRON_PASSWORD",
        hide_env_values = true
    )]
    password: Option<SecretArg>,
    /// Select by exact device key, exact name, or case-insensitive substring.
    #[arg(short, long, global = true, value_name = "NAME_OR_KEY")]
    device: Option<String>,
    /// YAML configuration path. Defaults to the platform Pecron config path.
    #[arg(long, global = true, env = "PECRON_CONFIG")]
    config: Option<PathBuf>,
    /// Select the transport policy for monitoring and controls.
    #[arg(long, global = true, value_enum)]
    mode: Option<CliMode>,
    /// Disable BLE even when a BLE device is configured.
    #[arg(long, global = true)]
    no_ble: bool,
    /// Enable Home Assistant MQTT discovery and controls while monitoring.
    #[arg(long, global = true)]
    homeassistant: bool,
    /// Confirm the exact displayed control write for noninteractive scripts.
    #[arg(long, global = true)]
    yes: bool,
    /// Emit machine-readable JSON.
    #[arg(long, global = true)]
    json: bool,
    /// Inject a local cloud API endpoint in CLI unit tests only.
    #[cfg(test)]
    #[arg(skip)]
    test_endpoint: Option<url::Url>,
    #[cfg(test)]
    #[arg(skip)]
    test_monitor_shutdown: Option<tokio::sync::watch::Receiver<bool>>,
    /// Bound one-shot collection latency in CLI unit tests only.
    #[cfg(test)]
    #[arg(skip)]
    test_collection_window: Option<Duration>,
    #[cfg(all(test, feature = "cloud-mqtt"))]
    #[arg(skip)]
    test_startup_mqtt_connector: Option<Arc<dyn crate::MqttConnector>>,
    /// Inject local polling, shutdown, and recovered control sessions in CLI lifecycle tests.
    #[cfg(test)]
    #[arg(skip)]
    test_monitor_hooks: Option<MonitorTestHooks>,
    /// Increase operation summaries written to stderr.
    #[arg(short, long, global = true, action = ArgAction::Count)]
    verbose: u8,
    #[command(subcommand)]
    command: Option<Command>,
}

#[cfg(test)]
struct MonitorTestHooks {
    poll_interval: Duration,
    recovery_elapsed: Arc<std::sync::atomic::AtomicU64>,
    shutdown: tokio::sync::watch::Receiver<bool>,
    local_status_source: Arc<dyn StatusSource>,
    rest_control_session: CloudRestControlSession,
    #[cfg(feature = "cloud-mqtt")]
    mqtt_control_session: crate::CloudMqttControlSession,
    #[cfg(feature = "cloud-mqtt")]
    mqtt_connector: Arc<dyn crate::MqttConnector>,
    #[cfg(feature = "cloud-mqtt")]
    mqtt_cache_observer: Arc<tokio::sync::Mutex<Option<Arc<MqttStatusCache>>>>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliRegion {
    #[value(alias = "na")]
    Us,
    Eu,
    Cn,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliMode {
    Auto,
    Cloud,
    Rest,
    Local,
    Wifi,
    Ble,
    Mqtt,
}

impl From<CliMode> for TransportMode {
    fn from(value: CliMode) -> Self {
        match value {
            CliMode::Auto => Self::Automatic,
            CliMode::Cloud => Self::CloudOnly,
            CliMode::Rest => Self::RestOnly,
            CliMode::Local => Self::LocalOnly,
            CliMode::Wifi => Self::WifiOnly,
            CliMode::Ble => Self::BleOnly,
            CliMode::Mqtt => Self::MqttOnly,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliShell {
    Bash,
    Zsh,
    Fish,
}

impl From<CliRegion> for Region {
    fn from(value: CliRegion) -> Self {
        match value {
            CliRegion::Us => Self::US,
            CliRegion::Eu => Self::EU,
            CliRegion::Cn => Self::CN,
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum SwitchValue {
    On,
    Off,
}

impl From<SwitchValue> for bool {
    fn from(value: SwitchValue) -> Self {
        matches!(value, SwitchValue::On)
    }
}

#[derive(Subcommand)]
enum Command {
    /// List devices bound to the account.
    Devices,
    /// Read status for one or all bound devices.
    Status {
        /// Continue printing snapshots until interrupted.
        #[arg(long)]
        watch: bool,
    },
    /// Poll and display status continuously until interrupted.
    Monitor,
    /// Open the optional interactive live dashboard.
    #[cfg(feature = "tui")]
    Tui {
        /// Override the configured monitor refresh cadence in seconds.
        #[arg(long, value_name = "SECONDS")]
        refresh_seconds: Option<u64>,
        /// Open the setup wizard before the live dashboard.
        #[arg(long)]
        setup: bool,
    },
    /// Run the interactive cloud setup wizard and save a secure config.
    Setup {
        /// Select every account-bound device and use conservative defaults.
        #[arg(long)]
        auto: bool,
        /// Allow the cloud fallback to replace a device-local auth key when
        /// the read-only getAuthKey endpoint fails. This may invalidate keys
        /// cached by other local clients.
        #[arg(long)]
        regenerate_auth_key: bool,
    },
    /// Inspect or validate the saved configuration without connecting.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Check the account, configured devices, TSL, and transport readiness.
    Diagnose,
    /// List TSL-backed device controls without writing to the device.
    Controls,
    /// Probe a bounded numeric TSL range and restore its original value.
    Probe {
        #[arg(long, value_name = "CODE")]
        property: String,
        #[arg(long, default_value_t = 0)]
        min: i64,
        #[arg(long, default_value_t = 255)]
        max: i64,
        #[arg(long, default_value_t = 256)]
        max_candidates: usize,
    },
    /// Print shell completion definitions.
    Completion {
        #[arg(value_enum)]
        shell: CliShell,
    },
    /// Explicitly set AC/DC output, charge speed, or one writable TSL property.
    Set {
        #[arg(long, value_enum, conflicts_with_all = ["charge_speed", "property"])]
        ac: Option<SwitchValue>,
        #[arg(long, value_enum, conflicts_with_all = ["charge_speed", "property"])]
        dc: Option<SwitchValue>,
        #[arg(long, value_name = "LEVEL", conflicts_with_all = ["ac", "dc", "property"])]
        charge_speed: Option<String>,
        #[arg(long, value_name = "CODE", requires = "value", conflicts_with_all = ["ac", "dc", "charge_speed"])]
        property: Option<String>,
        #[arg(long, requires = "property")]
        value: Option<String>,
    },
    /// List TSL properties, optionally filtering to writable properties.
    Tsl {
        #[arg(long)]
        writable: bool,
    },
    /// Collect read-only raw telemetry over the selected transports.
    Raw {
        /// Dump the Pecron REST business-attributes envelope instead.
        #[arg(long)]
        rest_envelope: bool,
    },
}

#[derive(Subcommand)]
enum ConfigCommand {
    /// Print configuration with all credential fields redacted.
    Show,
    /// Validate the configuration without network access.
    Validate,
    /// Print the resolved configuration path.
    Path,
}

struct SecretArg(String);

impl Clone for SecretArg {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl FromStr for SecretArg {
    type Err = std::convert::Infallible;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        Ok(Self(value.to_owned()))
    }
}

impl fmt::Debug for SecretArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

impl Drop for SecretArg {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

/// Parse a JSON scalar for a TSL write; unquoted non-JSON input is text.
pub fn parse_property_value(input: &str) -> Result<PropertyValue> {
    match serde_json::from_str::<Value>(input) {
        Ok(Value::Bool(value)) => Ok(PropertyValue::Bool(value)),
        Ok(Value::Number(value)) => value
            .as_i64()
            .map(PropertyValue::Integer)
            .or_else(|| Some(PropertyValue::Float(value.to_string())))
            .ok_or_else(|| PecronError::InvalidInput("unsupported numeric property value".into())),
        Ok(Value::String(value)) => Ok(PropertyValue::Text(value)),
        Ok(Value::Null | Value::Array(_) | Value::Object(_)) => Err(PecronError::InvalidInput(
            "property values must be JSON string, number, or boolean scalars".into(),
        )),
        Err(_) => Ok(PropertyValue::Text(input.to_owned())),
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DeviceMatch {
    Substring,
    ExactName,
    ExactKey,
}

fn device_match(
    device: Option<&Device>,
    configured: Option<&ConfigDevice>,
    needle: &str,
) -> Option<DeviceMatch> {
    let keys = [
        device.map(|device| device.device_key.to_lowercase()),
        configured.map(|device| device.device_key.to_lowercase()),
    ];
    let names = [
        device.map(|device| device.device_name.to_lowercase()),
        configured.map(|device| device.name.to_lowercase()),
    ];
    if keys.iter().flatten().any(|key| key == needle) {
        Some(DeviceMatch::ExactKey)
    } else if names.iter().flatten().any(|name| name == needle) {
        Some(DeviceMatch::ExactName)
    } else if keys
        .iter()
        .chain(&names)
        .flatten()
        .any(|value| value.contains(needle))
    {
        Some(DeviceMatch::Substring)
    } else {
        None
    }
}

fn device_matches<T>(
    devices: Vec<T>,
    filter: Option<&str>,
    rank: impl Fn(&T, &str) -> Option<DeviceMatch>,
) -> Result<Vec<T>> {
    let Some(filter) = filter.map(str::trim).filter(|filter| !filter.is_empty()) else {
        return Ok(devices);
    };
    let needle = filter.to_lowercase();
    let mut best = None;
    let mut matches = Vec::new();
    for device in devices {
        let Some(tier) = rank(&device, &needle) else {
            continue;
        };
        if best.is_none_or(|current| tier > current) {
            best = Some(tier);
            matches.clear();
        }
        if Some(tier) == best {
            matches.push(device);
        }
    }
    if matches.len() > 1 && best != Some(DeviceMatch::Substring) {
        return Err(PecronError::InvalidInput(format!(
            "--device {filter:?} matches more than one exact device identity"
        )));
    }
    Ok(matches)
}

/// Filter bound devices, preferring exact keys, then exact names and finally
/// case-insensitive substring matches.
pub fn filter_devices(devices: Vec<Device>, filter: Option<&str>) -> Result<Vec<Device>> {
    let matches = device_matches(devices, filter, |device, needle| {
        device_match(Some(device), None, needle)
    })?;
    if let Some(filter) = filter
        .map(str::trim)
        .filter(|filter| !filter.is_empty() && matches.is_empty())
    {
        return Err(PecronError::DeviceNotFound(format!(
            "no bound Pecron device matches {filter:?}"
        )));
    }
    Ok(matches)
}

fn select_one_device(devices: Vec<Device>, filter: Option<&str>) -> Result<Device> {
    if filter.is_none_or(|filter| filter.trim().is_empty()) {
        return Err(PecronError::InvalidInput(
            "set requires an explicit --device selection".into(),
        ));
    }
    let mut matches = filter_devices(devices, filter)?;
    if matches.len() != 1 {
        let names = matches
            .iter()
            .map(|device| format!("{} ({})", device.device_name, device.device_key))
            .collect::<Vec<_>>()
            .join(", ");
        return Err(PecronError::InvalidInput(format!(
            "--device must select one device; matches: {names}"
        )));
    }
    Ok(matches.remove(0))
}

fn validate_set(command: &Command) -> Result<()> {
    let Command::Set {
        ac,
        dc,
        charge_speed,
        property,
        ..
    } = command
    else {
        return Ok(());
    };
    if ac.is_none() && dc.is_none() && charge_speed.is_none() && property.is_none() {
        return Err(PecronError::InvalidInput(
            "set requires --ac, --dc, --charge-speed, or --property".into(),
        ));
    }
    Ok(())
}

/// Run the CLI and return its process exit code.
pub async fn run() -> i32 {
    let cli = Cli::parse();
    crate::diagnostics::set_verbose_local_reads(cli.verbose > 0);
    if cli.command.is_none() {
        let _ = Cli::command().print_help();
        return 0;
    }
    if let Some(command) = &cli.command {
        if let Err(error) = validate_set(command) {
            eprintln!("Error: {error}");
            return 2;
        }
    }
    if let Some(command) = &cli.command {
        if matches!(command, Command::Set { .. } | Command::Probe { .. })
            && !cli.yes
            && !io::stdin().is_terminal()
        {
            eprintln!(
                "Error: noninteractive writes require --yes after reviewing the target and value"
            );
            return 2;
        }
    }
    match dispatch(cli).await {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("Error: {error}");
            1
        }
    }
}

async fn dispatch(cli: Cli) -> Result<()> {
    let command = cli.command.as_ref().expect("command checked in run");
    match command {
        Command::Config { command } => return run_config_command(&cli, command),
        Command::Completion { shell } => {
            print_completions(*shell);
            return Ok(());
        }
        Command::Setup {
            auto,
            regenerate_auth_key,
        } => return run_setup(&cli, *auto, *regenerate_auth_key).await,
        Command::Status { watch } => return run_monitor(&cli, *watch).await,
        Command::Monitor => return run_monitor(&cli, true).await,
        Command::Raw { rest_envelope } => {
            if let Some(output) = run_raw_collection(&cli, *rest_envelope).await? {
                print_json(&output)?;
            }
            return Ok(());
        }
        #[cfg(feature = "tui")]
        Command::Tui {
            refresh_seconds,
            setup,
        } => {
            if cli.json {
                return Err(PecronError::InvalidInput(
                    "the interactive dashboard cannot be combined with --json".into(),
                ));
            }
            if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
                return Err(PecronError::InvalidInput(
                    "the live dashboard requires an interactive terminal".into(),
                ));
            }
            return run_tui_command(&cli, *setup, *refresh_seconds).await;
        }
        Command::Set { .. } => return run_set(&cli).await,
        Command::Tsl { writable } => return run_tsl(&cli, *writable).await,
        Command::Diagnose => return run_diagnostics(&cli).await,
        Command::Controls => return run_controls(&cli).await,
        Command::Probe {
            property,
            min,
            max,
            max_candidates,
        } => return run_probe(&cli, property, *min, *max, *max_candidates).await,
        _ => {}
    }
    let client = connect(&cli).await?;
    if cli.verbose > 0 {
        eprintln!(
            "Connected to the {:?} Pecron cloud region",
            resolved_region(&cli, None)
        );
    }
    match command {
        Command::Devices => {
            let (devices, availability) = client.get_devices_with_status().await?;
            if cli.json {
                print_json(
                    &devices
                        .iter()
                        .map(|device| device_summary(device, availability.online(device)))
                        .collect::<Vec<_>>(),
                )?;
            } else if devices.is_empty() {
                println!("No devices found.");
            } else {
                println!("Found {} device(s):\n", devices.len());
                for device in devices {
                    println!(
                        "  {} ({}) [{}]  PK/DK: {}/{}",
                        device.device_name,
                        device.product_name,
                        match availability.online(&device) {
                            Some(true) => "Online",
                            Some(false) => "Offline",
                            None => "Unknown",
                        },
                        device.product_key,
                        device.device_key
                    );
                }
            }
        }
        Command::Status { watch } => {
            let _ = watch;
            let devices = filter_devices(client.get_devices().await?, cli.device.as_deref())?;
            let mut output = Vec::with_capacity(devices.len());
            for mut device in devices {
                let properties = client.get_device_properties(&mut device).await?;
                let record = status_summary(&device, &properties);
                if cli.json {
                    output.push(record);
                } else {
                    print_status(&record);
                }
            }
            if cli.json {
                print_json(&output)?;
            }
        }
        Command::Set {
            ac,
            dc,
            charge_speed,
            property,
            value,
        } => {
            let device = select_one_device(client.get_devices().await?, cli.device.as_deref())?;
            let mut results = Vec::new();
            if let Some(ac) = ac {
                results.push((
                    "ac_switch_hm",
                    client.set_ac_output(&device, (*ac).into()).await?,
                ));
            }
            if let Some(dc) = dc {
                results.push((
                    "dc_switch_hm",
                    client.set_dc_output(&device, (*dc).into()).await?,
                ));
            }
            if let Some(speed) = charge_speed {
                results.push((
                    "ac_charging_power_ios",
                    client
                        .set_ac_charge_speed(&device, parse_property_value(speed)?)
                        .await?,
                ));
            }
            if let Some(code) = property {
                let value = parse_property_value(value.as_deref().unwrap_or_default())?;
                let catalog = client.get_product_tsl_catalog(&device).await?;
                if !catalog.is_complete() {
                    return Err(PecronError::InvalidResponse(
                        "product TSL is malformed; refusing property write".into(),
                    ));
                }
                let definition = catalog
                    .properties()
                    .iter()
                    .find(|definition| definition.code == *code)
                    .ok_or_else(|| {
                        PecronError::InvalidInput(format!(
                            "property {code:?} is not present in product TSL"
                        ))
                    })?;
                results.push((
                    code.as_str(),
                    client.set_tsl_property(&device, definition, value).await?,
                ));
            }
            let output = results
                .iter()
                .map(|(code, result)| {
                    json!({
                        "device": device.device_name,
                        "property": code,
                        "success": result.success,
                        "ticket": result.ticket,
                        "error": result.error_message,
                    })
                })
                .collect::<Vec<_>>();
            if cli.json {
                print_json(&output)?;
            } else {
                for record in &output {
                    println!(
                        "{}: {} ({})",
                        record["device"].as_str().unwrap_or_default(),
                        if record["success"] == true {
                            "OK"
                        } else {
                            "FAILED"
                        },
                        record["property"].as_str().unwrap_or_default()
                    );
                }
            }
            if output.iter().any(|record| record["success"] != true) {
                return Err(PecronError::Command {
                    message: "one or more requested properties were rejected".into(),
                    code: None,
                });
            }
        }
        Command::Tsl { writable } => {
            let devices = filter_devices(client.get_devices().await?, cli.device.as_deref())?;
            let mut output = Vec::with_capacity(devices.len());
            for device in devices {
                let mut properties = client.get_product_tsl(&device).await?;
                if *writable {
                    properties.retain(|property| property.writable);
                }
                output.push(tsl_summary(&device, &properties));
                if !cli.json {
                    print_tsl(&device, &properties);
                }
            }
            if cli.json {
                print_json(&output)?;
            }
        }
        Command::Setup { .. }
        | Command::Config { .. }
        | Command::Diagnose
        | Command::Controls
        | Command::Probe { .. }
        | Command::Completion { .. }
        | Command::Raw { .. }
        | Command::Monitor => unreachable!("operator commands are handled before connect"),
        #[cfg(feature = "tui")]
        Command::Tui { .. } => unreachable!("TUI command is handled before connect"),
    }
    Ok(())
}

fn config_store(cli: &Cli) -> Result<ConfigStore> {
    match &cli.config {
        Some(path) => Ok(ConfigStore::new(path)),
        None => Ok(ConfigStore::new(ConfigStore::default_path()?)),
    }
}

fn load_config_optional(cli: &Cli) -> Result<Option<AppConfig>> {
    let protect_file = !matches!(cli.command, Some(Command::Raw { .. }));
    load_config_optional_with_permissions(cli, protect_file)
}

fn load_config_optional_with_permissions(
    cli: &Cli,
    protect_file: bool,
) -> Result<Option<AppConfig>> {
    let store = config_store(cli)?;
    let transport_override = cli.mode.map(Into::into);
    // Use a valid cadence only while loading TUI configuration so the setup
    // screen can repair any saved numeric interval. The actual saved cadence
    // or explicit refresh override is validated by run_monitor_mode before
    // credentials or transports are used.
    let poll_interval_override = match cli.command.as_ref() {
        #[cfg(feature = "tui")]
        Some(Command::Tui { .. }) => Some(crate::DEFAULT_CLOUD_POLL_INTERVAL.as_secs()),
        _ => None,
    };
    let monitoring = matches!(
        cli.command.as_ref(),
        // The 63-second restriction applies to continuous cloud polling.
        // One-shot status performs a single collection and must still accept
        // a generally valid saved cadence below that floor.
        Some(Command::Monitor | Command::Status { .. })
    ) || {
        #[cfg(feature = "tui")]
        {
            matches!(cli.command.as_ref(), Some(Command::Tui { .. }))
        }
        #[cfg(not(feature = "tui"))]
        {
            false
        }
    };
    match std::fs::symlink_metadata(store.path()) {
        Ok(_) => store
            .load_with_runtime_overrides(
                transport_override,
                poll_interval_override,
                monitoring,
                protect_file,
            )
            .map(Some),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(_) => Err(PecronError::InvalidInput(
            "configuration file cannot be accessed".into(),
        )),
    }
}

fn load_config_required(cli: &Cli) -> Result<(ConfigStore, AppConfig)> {
    let store = config_store(cli)?;
    let config = store.load()?;
    Ok((store, config))
}

fn resolved_region(cli: &Cli, config: Option<&AppConfig>) -> Region {
    if let Some(region) = cli.region {
        return region.into();
    }
    match config.map(|config| config.region).unwrap_or_default() {
        ConfigRegion::Na => Region::US,
        ConfigRegion::Eu => Region::EU,
        ConfigRegion::Cn => Region::CN,
    }
}

fn resolved_mode(cli: &Cli, config: Option<&AppConfig>) -> TransportMode {
    cli.mode
        .map(Into::into)
        .or_else(|| config.map(|config| config.transport))
        .unwrap_or(TransportMode::Automatic)
}

fn report_monitor_poll_advisory(
    mode: TransportMode,
    poll_seconds: u64,
    mut report_warning: impl FnMut(&str),
) -> Result<()> {
    let poll_mode = if matches!(
        mode,
        TransportMode::Automatic | TransportMode::CloudOnly | TransportMode::RestOnly
    ) {
        crate::CloudPollMode::Cloud
    } else {
        crate::CloudPollMode::LocalOnly
    };
    let policy = crate::CloudPollPolicy::new(Duration::from_secs(poll_seconds), poll_mode)?;
    if policy.is_below_recommended() {
        report_warning(&format!(
            "cloud poll interval is {poll_seconds} seconds; Pecron recommends at least 70 seconds"
        ));
    }
    Ok(())
}

fn validate_monitor_poll_interval(
    mode: TransportMode,
    poll_seconds: u64,
    report_warning: impl FnMut(&str),
) -> Result<()> {
    if !(1..=86_400).contains(&poll_seconds) {
        return Err(PecronError::InvalidInput(
            "poll_interval must be between 1 and 86400 seconds".into(),
        ));
    }
    report_monitor_poll_advisory(mode, poll_seconds, report_warning)
}

fn run_config_command(cli: &Cli, command: &ConfigCommand) -> Result<()> {
    match command {
        ConfigCommand::Path => println!("{}", config_store(cli)?.path().display()),
        ConfigCommand::Validate => {
            let (store, config) = load_config_required(cli)?;
            config.validate()?;
            let result = json!({"valid": true, "path": store.path()});
            if cli.json {
                print_json(&result)?;
            } else {
                println!("Configuration is valid: {}", store.path().display());
            }
        }
        ConfigCommand::Show => {
            let (store, config) = load_config_required(cli)?;
            let value = serde_json::to_value(config)?;
            let value = safe_raw_output(&value);
            if cli.json {
                print_json(&value)?;
            } else {
                println!("# Redacted configuration: {}", store.path().display());
                print!(
                    "{}",
                    serde_norway::to_string(&value).map_err(|_| {
                        PecronError::InvalidResponse("configuration could not be rendered".into())
                    })?
                );
            }
        }
    }
    Ok(())
}

async fn run_setup(cli: &Cli, auto: bool, regenerate_auth_key: bool) -> Result<()> {
    if !auto && !io::stdin().is_terminal() {
        return Err(PecronError::InvalidInput(
            "setup prompts require a terminal; pass --auto with credentials in arguments, environment, or config"
                .into(),
        ));
    }
    run_setup_with_prompt(cli, auto, regenerate_auth_key, prompt_line).await
}

async fn run_setup_with_prompt(
    cli: &Cli,
    auto: bool,
    regenerate_auth_key: bool,
    mut prompt: impl FnMut(&str) -> Result<String>,
) -> Result<()> {
    let selected_region = if !auto && cli.region.is_none() {
        let saved_region = load_config_optional_with_permissions(cli, false)?
            .map(|config| config.region)
            .unwrap_or_default();
        let default = match saved_region {
            ConfigRegion::Na => "na",
            ConfigRegion::Eu => "eu",
            ConfigRegion::Cn => "cn",
        };
        let answer = prompt(&format!(
            "Cloud region (na = North America, eu = Europe, cn = China) [{default}]: "
        ))?;
        Some(match answer.trim().to_ascii_lowercase().as_str() {
            "" => saved_region.into(),
            "na" | "us" => Region::US,
            "eu" => Region::EU,
            "cn" => Region::CN,
            _ => {
                return Err(PecronError::InvalidInput(
                    "choose na (North America), eu (Europe), or cn (China) for the cloud region"
                        .into(),
                ));
            }
        })
    } else {
        None
    };
    let mut existing = load_config_optional(cli)?.unwrap_or_default();
    let region = selected_region.unwrap_or_else(|| resolved_region(cli, Some(&existing)));
    let (email, password) = credentials_for_cli(cli, Some(&existing), !auto)?;
    let client = login_for_cli(cli, region, &email, &password).await?;
    let mut account_devices = setup_account_devices(&client, !auto).await?;
    let (mut keys, manual) = if auto {
        (
            account_devices
                .iter()
                .map(crate::config::device_selection_id)
                .collect::<Vec<_>>(),
            false,
        )
    } else if account_devices.is_empty() {
        (Vec::new(), true)
    } else {
        println!("Bound Pecron devices:");
        for device in &account_devices {
            println!(
                "  {} — {} (device key: {}; product/device selector: {})",
                device.device_name,
                device.product_name,
                device.device_key,
                crate::config::device_selection_id(device)
            );
        }
        let answer = prompt(
            "Device keys or product_key::device_key selectors (comma-separated, add 'manual' to enter a key, Enter for all): ",
        )?;
        let mut keys = setup_device_selection(&account_devices, &answer);
        let mut manual = false;
        keys.retain(|key| {
            let is_manual = key.eq_ignore_ascii_case("manual");
            manual |= is_manual;
            !is_manual
        });
        (keys, manual)
    };
    if manual {
        let Some(enrolled) =
            enroll_manual_devices(&client, &mut CliManualDeviceSetup(&mut prompt)).await?
        else {
            return Ok(());
        };
        add_verified_setup_devices(&mut account_devices, &mut keys, enrolled);
    }
    if keys.is_empty() {
        return Err(PecronError::DeviceNotFound(
            "setup did not select a verified Pecron device".into(),
        ));
    }
    let mut poll_interval = None;
    if !auto {
        let poll = prompt(&format!(
            "Poll interval in seconds [{}]: ",
            existing.poll_interval
        ))?;
        if !poll.trim().is_empty() {
            poll_interval = Some(poll.trim().parse().map_err(|_| {
                PecronError::InvalidInput("poll interval must be a whole number of seconds".into())
            })?);
        }
        if !configure_setup_integrations(&mut existing, &mut CliIntegrationSetup(&mut prompt))
            .await?
        {
            return Ok(());
        }
    }
    let setup_options = SetupConfigOptions {
        email,
        password,
        region,
        account_devices: &account_devices,
        selected_device_keys: &keys,
        poll_interval,
        low_battery_threshold: None,
        transport: resolved_mode(cli, Some(&existing)),
        allow_auth_key_regeneration: regenerate_auth_key,
    };
    let mut config = prepare_setup_config(&client, existing, setup_options).await?;
    if !regenerate_auth_key
        && !auto
        && config
            .devices
            .iter()
            .any(|device| device.local_auth_key().is_none())
    {
        let answer = prompt(
            "Local access keys are unavailable for some devices. Try regeneration? This may invalidate keys cached by other local clients [y/N]: ",
        )?;
        if matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
            retry_missing_setup_keys(&client, &mut config, &account_devices).await;
        }
    }
    let missing = check_setup_local_keys(&config)?;
    configure_setup_local_transports(cli, &mut config, auto || cli.json).await?;
    let store = save_setup_config(cli, &config)?;
    if missing > 0 {
        eprintln!(
            "Local access is unavailable for {missing} device(s) without a key. Cloud access is configured."
        );
    }
    if cli.json {
        print_json(&json!({
            "saved": true,
            "path": store.path(),
            "device_count": config.devices.len(),
            "devices_without_local_key": missing
        }))?;
    } else {
        println!(
            "Saved {} configured device(s) to {}",
            config.devices.len(),
            store.path().display()
        );
        println!("Local auth keys and credentials are stored with owner-only permissions.");
    }
    #[cfg(target_os = "linux")]
    if let Err(error) = systemd::offer(store.path(), auto || cli.json, &mut prompt) {
        eprintln!("Configuration saved. Optional systemd setup could not finish: {error}");
    }
    Ok(())
}

async fn prepare_setup_config(
    client: &CloudClient,
    mut config: AppConfig,
    options: SetupConfigOptions<'_>,
) -> Result<AppConfig> {
    let selected = crate::config::select_bound_devices(
        options.account_devices,
        options.selected_device_keys,
        &config.devices,
    )?;
    let mut configured = Vec::with_capacity(selected.len());
    for selected_device in selected {
        let device = crate::cloud_api::match_account_device(
            &selected_device.product_key,
            &selected_device.device_key,
            options.account_devices,
        )
        .ok_or_else(|| {
            PecronError::DeviceNotFound(
                "selected device identity is no longer uniquely bound to this account".into(),
            )
        })?;
        let live_tsl = match client.get_product_tsl_catalog(device).await {
            Ok(catalog) => Some(catalog),
            Err(_) => {
                eprintln!("Warning: product TSL unavailable; using cached or default controls");
                None
            }
        };
        let live_tsl_complete = live_tsl
            .as_ref()
            .is_some_and(|catalog| catalog.is_complete());
        let live_tsl_malformed = live_tsl.is_some() && !live_tsl_complete;
        let cache_has_rows = selected_device
            .tsl_cache
            .as_ref()
            .is_some_and(|properties| !properties.is_empty());
        let cached_tsl = cached_tsl_catalog(Some(&selected_device));
        let default_selected = !live_tsl_malformed
            && live_tsl
                .as_ref()
                .is_none_or(|catalog| !catalog.is_complete() || catalog.properties().is_empty())
            && cached_tsl
                .as_ref()
                .is_none_or(|properties| properties.is_empty());
        let preserve_cache =
            cache_has_rows && (live_tsl.is_none() || (live_tsl_malformed && cached_tsl.is_some()));
        let tsl = select_control_tsl_catalog(live_tsl, cached_tsl);
        let mut prepared = ConfigDevice::from_cloud(device)?;
        prepared.tsl_cache_authoritative = if live_tsl_malformed {
            true
        } else if live_tsl_complete {
            false
        } else {
            selected_device.tsl_cache_authoritative
        };
        prepared.tsl_cache_is_default = if preserve_cache {
            selected_device.tsl_cache_is_default
        } else {
            Some(default_selected)
        };
        prepared.tsl_cache = if preserve_cache {
            // Preserve cache provenance for an unavailable request, and keep
            // only a previously present cache when malformed live rows cannot
            // be trusted. Synthesized defaults never become fallback cache.
            selected_device.tsl_cache.clone()
        } else {
            Some(
                tsl.into_iter()
                    .map(serde_json::to_value)
                    .collect::<std::result::Result<Vec<_>, _>>()
                    .map_err(PecronError::from)?,
            )
        };
        if let Some(auth_key) = selected_device
            .auth_key
            .clone()
            .filter(|auth_key| !auth_key.is_empty())
        {
            // Keep a cached local key. Re-fetching through the cloud can rotate
            // it and disconnect already configured clients.
            prepared.auth_key = Some(auth_key);
        } else {
            prepared.auth_key = client
                .get_device_auth_key_with_optional_regeneration(
                    device,
                    options.allow_auth_key_regeneration,
                )
                .await
                .ok();
        }
        prepared.lan_ip = selected_device.lan_ip;
        prepared.auto_discover = selected_device.auto_discover;
        prepared.ble_address = selected_device.ble_address;
        prepared.ble_enabled = selected_device.ble_enabled;
        prepared.controls = selected_device.controls;
        configured.push(prepared);
    }
    config.email = Some(options.email);
    config.password = Some(options.password);
    config.region = match options.region {
        Region::US => ConfigRegion::Na,
        Region::EU => ConfigRegion::Eu,
        Region::CN => ConfigRegion::Cn,
    };
    config.transport = options.transport;
    config.devices = configured;
    if let Some(poll_interval) = options.poll_interval {
        config.poll_interval = poll_interval;
    }
    if let Some(threshold) = options.low_battery_threshold {
        config.alerts.low_battery_percent = Some(threshold);
    } else if config.alerts.low_battery_percent.is_none() {
        config.alerts.low_battery_percent = Some(20);
    }
    Ok(config)
}

struct SetupConfigOptions<'a> {
    email: String,
    password: crate::SecretString,
    region: Region,
    account_devices: &'a [Device],
    selected_device_keys: &'a [String],
    poll_interval: Option<u64>,
    low_battery_threshold: Option<u8>,
    transport: TransportMode,
    allow_auth_key_regeneration: bool,
}

async fn retry_missing_setup_keys(
    client: &CloudClient,
    config: &mut AppConfig,
    account_devices: &[Device],
) {
    for device in &mut config.devices {
        if device.local_auth_key().is_some() {
            continue;
        }
        if let Some(bound) = crate::cloud_api::match_account_device(
            &device.product_key,
            &device.device_key,
            account_devices,
        ) {
            device.auth_key = client
                .get_device_auth_key_with_optional_regeneration(bound, true)
                .await
                .ok();
        }
    }
}

fn check_setup_local_keys(config: &AppConfig) -> Result<usize> {
    let missing = config
        .devices
        .iter()
        .filter(|device| device.local_auth_key().is_none())
        .count();
    if missing > 0 && !mode_uses_cloud(config.transport) {
        return Err(PecronError::InvalidInput(format!(
            "Could not retrieve a local auth key for {missing} device(s). Use an existing local auth key, explicitly approve regeneration, or select --mode cloud."
        )));
    }
    Ok(missing)
}

async fn configure_setup_local_transports(
    cli: &Cli,
    config: &mut AppConfig,
    automatic: bool,
) -> Result<()> {
    if !config
        .devices
        .iter()
        .any(|device| device.local_auth_key().is_some())
    {
        return Ok(());
    }
    if mode_uses_wifi(config.transport) {
        let scan = if automatic {
            true
        } else {
            !matches!(
                prompt_line("Scan the local Wi-Fi network for Pecron devices? [Y/n]: ")?
                    .to_ascii_lowercase()
                    .as_str(),
                "n" | "no"
            )
        };
        if scan {
            let subnet = match detect_default_lan_subnet() {
                Some(subnet) => Some(subnet),
                None if !automatic => {
                    let answer = prompt_line(
                        "LAN subnet in CIDR form (for example 192.168.1.0/24; Enter to skip): ",
                    )?;
                    if answer.trim().is_empty() {
                        None
                    } else {
                        Some(parse_ipv4_subnet(&answer)?)
                    }
                }
                None => None,
            };
            let adapters = match subnet {
                Some(subnet) => Some(build_lan_discovery_adapters(
                    Some(subnet),
                    Duration::from_secs(1),
                    Duration::from_secs(3),
                )),
                None if automatic => Some(build_lan_discovery_adapters(
                    None,
                    Duration::from_secs(1),
                    Duration::from_secs(3),
                )),
                None => None,
            };
            if let Some((subnet, scanner, authenticator)) = adapters {
                eprintln!("Scanning {subnet} for Pecron TCP/6607 endpoints...");
                match discover_lan_devices(
                    &config.devices,
                    scanner.as_ref(),
                    authenticator.as_ref(),
                )
                .await
                {
                    Ok(found) => {
                        apply_lan_discoveries(config, found);
                    }
                    Err(error) => {
                        eprintln!("Wi-Fi discovery was unavailable: {error}")
                    }
                }
            } else {
                eprintln!("No LAN subnet detected; skipping automatic Wi-Fi discovery.");
            }
        }

        if !automatic {
            for device in &mut config.devices {
                if device.lan_ip.is_some() || device.local_auth_key().is_none() {
                    continue;
                }
                let name = if device.name.is_empty() {
                    &device.device_key
                } else {
                    &device.name
                };
                let answer = prompt_line(&format!("LAN IP for {name} (Enter to skip): "))?;
                if answer.trim().is_empty() {
                    continue;
                }
                device.lan_ip = Some(answer.parse().map_err(|_| {
                    PecronError::InvalidInput("LAN address must be a valid IP address".into())
                })?);
            }
        }
    }

    #[cfg(feature = "ble")]
    if mode_uses_ble(config.transport)
        && !cli.no_ble
        && config
            .devices
            .iter()
            .any(|device| device.ble_enabled != Some(false) && device.local_auth_key().is_some())
    {
        let scan = if automatic {
            config.transport == TransportMode::BleOnly
        } else {
            !matches!(
                prompt_line("Scan for Pecron devices via Bluetooth? [Y/n]: ")?
                    .to_ascii_lowercase()
                    .as_str(),
                "n" | "no"
            )
        };
        if scan {
            match crate::transport::ble::scan_ble_devices(Duration::from_secs(10)).await {
                Ok(advertisements) => apply_ble_discoveries(config, advertisements, !automatic)?,
                Err(error) => {
                    eprintln!("Bluetooth discovery was unavailable: {error}")
                }
            }
        }
        if config.transport == TransportMode::BleOnly {
            for device in &mut config.devices {
                if device.ble_enabled.is_none() {
                    device.ble_enabled = Some(true);
                }
            }
        }
    }

    #[cfg(not(feature = "ble"))]
    if config.transport == TransportMode::BleOnly && !cli.no_ble {
        return Err(PecronError::InvalidInput(
            "BLE setup is unavailable; rebuild with the ble feature".into(),
        ));
    }

    let _ = cli;
    Ok(())
}

fn parse_ipv4_subnet(input: &str) -> Result<Ipv4Subnet> {
    let (address, prefix) = input.trim().split_once('/').ok_or_else(|| {
        PecronError::InvalidInput("LAN subnet must use CIDR form, such as 192.168.1.0/24".into())
    })?;
    let address = address
        .parse::<std::net::Ipv4Addr>()
        .map_err(|_| PecronError::InvalidInput("LAN subnet address must be IPv4".into()))?;
    let prefix = prefix.parse::<u8>().map_err(|_| {
        PecronError::InvalidInput("LAN subnet prefix must be from /24 to /32".into())
    })?;
    Ipv4Subnet::new(address, prefix)
}

fn apply_lan_discoveries(config: &mut AppConfig, found: Vec<(String, std::net::IpAddr)>) -> usize {
    let mut matched = 0;
    for (device_key, address) in found {
        if let Some(device) = config.devices.iter_mut().find(|device| {
            device.lan_ip.is_none() && device.device_key.eq_ignore_ascii_case(&device_key)
        }) {
            device.lan_ip = Some(address);
            device.auto_discover = true;
            matched += 1;
        }
    }
    matched
}

#[cfg(feature = "ble")]
fn apply_ble_discoveries(
    config: &mut AppConfig,
    advertisements: Vec<crate::transport::ble::BleAdvertisement>,
    allow_manual_address: bool,
) -> Result<()> {
    for device in &mut config.devices {
        if device.ble_enabled == Some(false) {
            continue;
        }
        match crate::config::match_ble_advertisement(&device.device_key, advertisements.clone()) {
            Ok(Some(advertisement)) => {
                device.ble_address = Some(advertisement.address);
                device.ble_enabled = Some(true);
            }
            Ok(None) => {}
            Err(_) if allow_manual_address => {
                let answer = prompt_line(&format!(
                    "BLE address for {} (multiple matches found; Enter to skip): ",
                    device.device_key
                ))?;
                if !answer.trim().is_empty() {
                    device.ble_address = Some(answer.trim().to_owned());
                    device.ble_enabled = Some(true);
                }
            }
            Err(error) => eprintln!("BLE match for {} is ambiguous: {error}", device.device_key),
        }
    }
    Ok(())
}

fn save_setup_config(cli: &Cli, config: &AppConfig) -> Result<ConfigStore> {
    let store = config_store(cli)?;
    store.save(config)?;
    Ok(store)
}

trait SetupIntegrationInput {
    async fn configure(&mut self, name: &str, description: &str) -> Result<Option<bool>>;
    async fn field(&mut self, label: &str, secret: bool) -> Result<Option<crate::SecretString>>;
}

struct CliIntegrationSetup<'a, F>(&'a mut F);

impl<F: FnMut(&str) -> Result<String>> SetupIntegrationInput for CliIntegrationSetup<'_, F> {
    async fn configure(&mut self, name: &str, description: &str) -> Result<Option<bool>> {
        let answer = (self.0)(&format!("{description}\nConfigure {name}? [y/N]: "))?;
        Ok(Some(matches!(
            answer.trim().to_ascii_lowercase().as_str(),
            "y" | "yes"
        )))
    }

    async fn field(&mut self, label: &str, secret: bool) -> Result<Option<crate::SecretString>> {
        let prompt = format!("{label}: ");
        let value = if secret {
            rpassword::prompt_password(prompt).map_err(|_| {
                PecronError::InvalidInput("could not read the private setup field".into())
            })?
        } else {
            (self.0)(&prompt)?
        };
        Ok(Some(crate::SecretString::new(value)))
    }
}

#[cfg(feature = "tui")]
struct TerminalIntegrationSetup;

#[cfg(feature = "tui")]
impl SetupIntegrationInput for TerminalIntegrationSetup {
    async fn configure(&mut self, name: &str, description: &str) -> Result<Option<bool>> {
        crate::tui::choose_setup_integration(name, description).await
    }

    async fn field(&mut self, label: &str, secret: bool) -> Result<Option<crate::SecretString>> {
        crate::tui::run_setup_text_field(label, secret).await
    }
}

async fn configure_setup_integrations(
    config: &mut AppConfig,
    input: &mut impl SetupIntegrationInput,
) -> Result<bool> {
    let mut candidate = config.clone();
    let current_threshold = candidate.alerts.low_battery_percent.unwrap_or(20);
    let Some(threshold) = input
        .field(
            &format!("Low-battery warning percent [{current_threshold}]"),
            false,
        )
        .await?
    else {
        return Ok(false);
    };
    if !threshold.expose_secret().trim().is_empty() {
        candidate.alerts.low_battery_percent = Some(
            threshold
                .expose_secret()
                .trim()
                .parse::<u8>()
                .ok()
                .filter(|value| *value <= 100)
                .ok_or_else(|| {
                    PecronError::InvalidInput("battery threshold must be from 0 to 100".into())
                })?,
        );
    }
    let Some(telegram) = input
        .configure(
            "Telegram alerts",
            "Send configured battery and device alerts to Telegram.",
        )
        .await?
    else {
        return Ok(false);
    };
    if telegram {
        let Some(token) = input
            .field("Telegram bot token (blank keeps saved token)", true)
            .await?
        else {
            return Ok(false);
        };
        let Some(chat) = input
            .field("Telegram chat ID (blank keeps saved ID)", false)
            .await?
        else {
            return Ok(false);
        };
        candidate.alerts.telegram.enabled = true;
        if !token.expose_secret().trim().is_empty() {
            candidate.alerts.telegram.bot_token =
                Some(crate::SecretString::new(token.expose_secret().trim()));
        }
        if !chat.expose_secret().trim().is_empty() {
            candidate.alerts.telegram.chat_id = Some(chat.expose_secret().trim().to_owned());
        }
    }
    let Some(home_assistant) = input
        .configure(
            "Home Assistant MQTT",
            "Configure the broker the Pecron Supervisor add-on will use for discovery and state.",
        )
        .await?
    else {
        return Ok(false);
    };
    if home_assistant {
        let ha = &mut candidate.home_assistant;
        let existing_host = ha
            .mqtt_host
            .as_deref()
            .map(str::trim)
            .filter(|host| !host.is_empty());
        let host_label = if existing_host.is_some() {
            "Home Assistant MQTT host (blank keeps saved host)"
        } else {
            "Home Assistant MQTT host [localhost]"
        };
        let Some(host) = input.field(host_label, false).await? else {
            return Ok(false);
        };
        let host = host.expose_secret().trim();
        let host = if host.is_empty() {
            existing_host.unwrap_or("localhost")
        } else {
            host
        };
        if host.parse::<std::net::IpAddr>().is_err()
            && host.contains(|c: char| {
                c.is_control()
                    || c.is_whitespace()
                    || matches!(c, '/' | '\\' | '@' | ':' | '#' | '?' | '[' | ']')
            })
        {
            return Err(PecronError::InvalidInput(
                "enter the Home Assistant MQTT hostname or IP address without a URL or port".into(),
            ));
        }
        let same_broker = existing_host.is_some_and(|saved| saved.eq_ignore_ascii_case(host));
        let Some(username) = input
            .field("Home Assistant MQTT username (optional)", false)
            .await?
        else {
            return Ok(false);
        };
        let username = username.expose_secret().trim();
        let username = if username.is_empty() {
            ha.mqtt_username.clone().filter(|_| same_broker)
        } else {
            Some(username.to_owned())
        };
        let Some(password) = input
            .field("Home Assistant MQTT password (optional)", true)
            .await?
        else {
            return Ok(false);
        };
        if !password.is_empty() && username.is_none() {
            return Err(PecronError::InvalidInput(
                "a Home Assistant MQTT password requires a username".into(),
            ));
        }
        let password = if password.is_empty() {
            ha.mqtt_password
                .clone()
                .filter(|_| same_broker && username == ha.mqtt_username)
        } else {
            Some(password)
        };
        ha.enabled = true;
        ha.mqtt_host = Some(host.to_owned());
        ha.mqtt_username = username;
        ha.mqtt_password = password;
    }
    candidate.alerts.validate()?;
    candidate.home_assistant.validate()?;
    *config = candidate;
    Ok(true)
}

#[cfg(feature = "tui")]
trait TuiLocalSetup {
    async fn scan_choice(&mut self, transport: &str) -> Result<Option<bool>>;
    async fn manual_address(&mut self, name: &str) -> Result<Option<Option<std::net::IpAddr>>>;
    async fn scan_lan(
        &mut self,
        devices: &[ConfigDevice],
    ) -> Result<Vec<(String, std::net::IpAddr)>>;
    #[cfg(feature = "ble")]
    async fn scan_ble(&mut self) -> Result<Vec<crate::transport::ble::BleAdvertisement>>;
    async fn show_scan_result(&mut self, transport: &str, message: &str) -> Result<bool>;
}

#[cfg(feature = "tui")]
struct TerminalLocalSetup;

#[cfg(feature = "tui")]
impl TuiLocalSetup for TerminalLocalSetup {
    async fn scan_choice(&mut self, transport: &str) -> Result<Option<bool>> {
        crate::tui::choose_setup_discovery(transport).await
    }

    async fn manual_address(&mut self, name: &str) -> Result<Option<Option<std::net::IpAddr>>> {
        crate::tui::run_setup_lan_address(name).await
    }

    async fn scan_lan(
        &mut self,
        devices: &[ConfigDevice],
    ) -> Result<Vec<(String, std::net::IpAddr)>> {
        let (_, scanner, authenticator) =
            build_lan_discovery_adapters(None, Duration::from_secs(1), Duration::from_secs(3));
        crate::tui::with_setup_progress(
            "Scanning Wi-Fi LAN for Pecron devices",
            discover_lan_devices(devices, scanner.as_ref(), authenticator.as_ref()),
        )
        .await
    }

    #[cfg(feature = "ble")]
    async fn scan_ble(&mut self) -> Result<Vec<crate::transport::ble::BleAdvertisement>> {
        crate::tui::with_setup_progress(
            "Scanning for nearby Pecron Bluetooth devices",
            crate::transport::ble::scan_ble_devices(Duration::from_secs(10)),
        )
        .await
    }

    async fn show_scan_result(&mut self, transport: &str, message: &str) -> Result<bool> {
        crate::tui::show_setup_message(&format!("{transport} discovery"), message, "continue").await
    }
}

#[cfg(feature = "tui")]
async fn configure_tui_local_transports(
    config: &mut AppConfig,
    no_ble: bool,
    ui: &mut impl TuiLocalSetup,
) -> Result<bool> {
    if mode_uses_wifi(config.transport) {
        let unmatched = config
            .devices
            .iter()
            .filter(|device| device.local_auth_key().is_some() && device.lan_ip.is_none())
            .cloned()
            .collect::<Vec<_>>();
        if !unmatched.is_empty() {
            let Some(scan) = ui.scan_choice("Wi-Fi LAN").await? else {
                return Ok(false);
            };
            if scan {
                let message = match ui.scan_lan(&unmatched).await {
                    Ok(found) => {
                        let matched = apply_lan_discoveries(config, found);
                        format!(
                            "Matched {matched} of {} devices without a LAN address.",
                            unmatched.len()
                        )
                    }
                    Err(_) => {
                        "Wi-Fi discovery was unavailable. You can enter addresses manually.".into()
                    }
                };
                if !ui.show_scan_result("Wi-Fi LAN", &message).await? {
                    return Ok(false);
                }
            }
        }
        for device in &mut config.devices {
            if device.lan_ip.is_some() {
                continue;
            }
            let name = if device.name.is_empty() {
                &device.device_key
            } else {
                &device.name
            };
            let Some(address) = ui.manual_address(name).await? else {
                return Ok(false);
            };
            device.lan_ip = address;
        }
    }

    #[cfg(feature = "ble")]
    if mode_uses_ble(config.transport)
        && !no_ble
        && config.devices.iter().any(|device| {
            device.local_auth_key().is_some()
                && device.ble_enabled != Some(false)
                && device.ble_address.is_none()
        })
    {
        let Some(scan) = ui.scan_choice("Bluetooth").await? else {
            return Ok(false);
        };
        if scan {
            let message = match ui.scan_ble().await {
                Ok(found) => {
                    let matched = apply_tui_ble_discoveries(config, &found);
                    format!(
                        "Found {} nearby Pecron advertisement(s) and matched {matched} configured device(s).",
                        found.len()
                    )
                }
                Err(_) => "Bluetooth discovery was unavailable.".into(),
            };
            if !ui.show_scan_result("Bluetooth", &message).await? {
                return Ok(false);
            }
        }
        if config.transport == TransportMode::BleOnly {
            for device in &mut config.devices {
                if device.local_auth_key().is_some() && device.ble_enabled.is_none() {
                    device.ble_enabled = Some(true);
                }
            }
        }
    }
    #[cfg(not(feature = "ble"))]
    if config.transport == TransportMode::BleOnly && !no_ble {
        return Err(PecronError::InvalidInput(
            "BLE setup is unavailable; rebuild with the ble feature".into(),
        ));
    }
    Ok(true)
}

#[cfg(all(feature = "tui", feature = "ble"))]
fn apply_tui_ble_discoveries(
    config: &mut AppConfig,
    advertisements: &[crate::transport::ble::BleAdvertisement],
) -> usize {
    use crate::transport::ble::normalize_address;

    let mut addresses = HashMap::new();
    let candidates = config
        .devices
        .iter()
        .enumerate()
        .filter_map(|(index, device)| {
            if device.ble_enabled == Some(false)
                || device.ble_address.is_some()
                || device.local_auth_key().is_none()
            {
                return None;
            }
            let advertisement =
                crate::config::match_ble_advertisement(&device.device_key, advertisements.to_vec())
                    .ok()??;
            *addresses
                .entry(normalize_address(&advertisement.address))
                .or_insert(0_usize) += 1;
            Some((index, advertisement.address))
        })
        .collect::<Vec<_>>();
    let mut matched = 0;
    for (index, address) in candidates {
        let normalized = normalize_address(&address);
        if addresses[&normalized] != 1
            || config.devices.iter().any(|device| {
                device
                    .ble_address
                    .as_deref()
                    .is_some_and(|saved| normalize_address(saved) == normalized)
            })
        {
            continue;
        }
        config.devices[index].ble_address = Some(address);
        config.devices[index].ble_enabled = Some(true);
        matched += 1;
    }
    matched
}

fn setup_device_selection(account_devices: &[Device], answer: &str) -> Vec<String> {
    let selected = answer
        .split(',')
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_owned)
        .collect::<Vec<_>>();
    if selected.is_empty() {
        account_devices
            .iter()
            .map(crate::config::device_selection_id)
            .collect()
    } else {
        selected
    }
}

trait ManualDeviceSetup {
    async fn device_key(&mut self) -> Result<Option<String>>;
    async fn product_choice(&mut self, title: &str, choices: &[String]) -> Result<Option<usize>>;
    async fn no_match(&mut self) -> Result<bool>;

    async fn verify(
        &mut self,
        client: &CloudClient,
        candidates: &[Device],
    ) -> Result<Option<Vec<Device>>> {
        verify_setup_devices(client, candidates).await.map(Some)
    }
}

struct CliManualDeviceSetup<'a, F>(&'a mut F);

impl<F: FnMut(&str) -> Result<String>> ManualDeviceSetup for CliManualDeviceSetup<'_, F> {
    async fn device_key(&mut self) -> Result<Option<String>> {
        (self.0)("Pecron device key from Device Info (Enter to finish): ").map(Some)
    }

    async fn product_choice(&mut self, title: &str, choices: &[String]) -> Result<Option<usize>> {
        println!("{title}");
        for (index, label) in choices.iter().enumerate() {
            println!("  {}. {label}", index + 1);
        }
        loop {
            let answer = (self.0)("Choose a product [1]: ")?;
            if answer.trim().is_empty() {
                return Ok(Some(0));
            }
            if let Some(index) = answer
                .trim()
                .parse::<usize>()
                .ok()
                .filter(|index| (1..=choices.len()).contains(index))
            {
                return Ok(Some(index - 1));
            }
            eprintln!("Choose a product from 1 to {}.", choices.len());
        }
    }

    async fn no_match(&mut self) -> Result<bool> {
        eprintln!("No product verified this device key. Check Device Info and try again.");
        Ok(true)
    }
}

#[cfg(feature = "tui")]
struct TerminalManualDeviceSetup;

#[cfg(feature = "tui")]
impl ManualDeviceSetup for TerminalManualDeviceSetup {
    async fn device_key(&mut self) -> Result<Option<String>> {
        Ok(crate::tui::run_setup_text_field(
            "Pecron device key from Device Info (blank finishes)",
            false,
        )
        .await?
        .map(|value| value.expose_secret().to_owned()))
    }

    async fn product_choice(&mut self, title: &str, choices: &[String]) -> Result<Option<usize>> {
        crate::tui::run_setup_product_choice(title, choices).await
    }

    async fn no_match(&mut self) -> Result<bool> {
        crate::tui::show_setup_message(
            "Device key not verified",
            "No product verified this device key. Check Device Info and try again.",
            "enter another key",
        )
        .await
    }

    async fn verify(
        &mut self,
        client: &CloudClient,
        candidates: &[Device],
    ) -> Result<Option<Vec<Device>>> {
        crate::tui::with_cancellable_setup_progress(
            "Verifying the Pecron device key",
            verify_setup_devices(client, candidates),
        )
        .await
    }
}

async fn verify_setup_devices(client: &CloudClient, candidates: &[Device]) -> Result<Vec<Device>> {
    let mut verified = Vec::new();
    for candidate in candidates {
        if let Some(device) = client.verify_manual_device(candidate).await? {
            verified.push(device);
        }
    }
    Ok(verified)
}

async fn enroll_manual_devices(
    client: &CloudClient,
    input: &mut impl ManualDeviceSetup,
) -> Result<Option<Vec<Device>>> {
    let mut enrolled = Vec::new();
    let mut catalog = None;
    loop {
        let Some(device_key) = input.device_key().await? else {
            return Ok(None);
        };
        let device_key = device_key.trim().to_ascii_uppercase();
        if device_key.is_empty() {
            return Ok(Some(enrolled));
        }
        let products = match &catalog {
            Some(products) => products,
            None => {
                let mut products = client
                    .get_product_catalog()
                    .await?
                    .into_iter()
                    .filter_map(|(key, name)| {
                        let name = name.as_str()?.trim().to_owned();
                        (!key.trim().is_empty() && !name.is_empty()).then_some((key, name))
                    })
                    .collect::<Vec<_>>();
                products.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
                if products.is_empty() {
                    return Err(PecronError::DeviceNotFound(
                        "the Pecron product catalog has no usable entries".into(),
                    ));
                }
                catalog.insert(products)
            }
        };
        let choices = std::iter::once("Auto-detect by checking the catalog".to_owned())
            .chain(products.iter().map(|(key, name)| format!("{name} ({key})")))
            .collect::<Vec<_>>();
        let Some(choice) = input
            .product_choice("Identify the Pecron product", &choices)
            .await?
        else {
            return Ok(None);
        };
        let products = if choice == 0 {
            products.as_slice()
        } else {
            std::slice::from_ref(products.get(choice - 1).ok_or_else(|| {
                PecronError::InvalidInput("select a product from the catalog".into())
            })?)
        };
        let candidates = products
            .iter()
            .map(|(product_key, name)| Device {
                product_key: product_key.clone(),
                device_key: device_key.clone(),
                device_name: name.clone(),
                product_name: name.clone(),
                ..Device::default()
            })
            .collect::<Vec<_>>();
        let Some(mut verified) = input.verify(client, &candidates).await? else {
            return Ok(None);
        };
        match verified.len() {
            0 => {
                if !input.no_match().await? {
                    return Ok(None);
                }
            }
            1 => enrolled.push(verified.remove(0)),
            _ => {
                let choices = verified
                    .iter()
                    .map(|device| format!("{} ({})", device.product_name, device.product_key))
                    .collect::<Vec<_>>();
                let Some(choice) = input
                    .product_choice("Choose one of the verified products", &choices)
                    .await?
                else {
                    return Ok(None);
                };
                if choice >= verified.len() {
                    return Err(PecronError::InvalidInput(
                        "select a verified product".into(),
                    ));
                }
                enrolled.push(verified.swap_remove(choice));
            }
        }
    }
}

fn add_verified_setup_devices(
    account_devices: &mut Vec<Device>,
    selected_keys: &mut Vec<String>,
    enrolled: Vec<Device>,
) {
    for device in enrolled {
        let selector = crate::config::device_selection_id(&device);
        let same_device = |key: &str| {
            key.split_once("::")
                .map_or(key, |(_, device_key)| device_key)
                .eq_ignore_ascii_case(&device.device_key)
        };
        let position = selected_keys
            .iter()
            .position(|key| same_device(key))
            .unwrap_or(selected_keys.len());
        // The last explicitly verified product wins for this device key.
        // Replace bare selectors before adding another account row, so that
        // the final setup never has to resolve an ambiguous bare key.
        selected_keys.retain(|key| !same_device(key));
        selected_keys.insert(position, selector);
        if !account_devices.iter().any(|bound| {
            bound.product_key == device.product_key
                && bound.device_key.eq_ignore_ascii_case(&device.device_key)
        }) {
            account_devices.push(device);
        }
    }
}

#[derive(Clone)]
struct CliDevice {
    device: Device,
    configured: Option<ConfigDevice>,
    account_bound: bool,
}

async fn cloud_for_cli(cli: &Cli, config: Option<&AppConfig>) -> Result<Option<Arc<CloudClient>>> {
    let mode = resolved_mode(cli, config);
    if mode_uses_cloud(mode)
        && (mode != TransportMode::Automatic || has_cloud_credentials(cli, config))
    {
        Ok(Some(Arc::new(connect(cli).await?)))
    } else {
        Ok(None)
    }
}

async fn cli_devices(
    cli: &Cli,
    config: Option<&AppConfig>,
    cloud: Option<&Arc<CloudClient>>,
) -> Result<Vec<CliDevice>> {
    let bound = if let Some(cloud) = cloud {
        Some(cloud.get_devices().await?)
    } else {
        None
    };
    let mut devices = Vec::new();
    if let Some(config) = config.filter(|config| !config.devices.is_empty()) {
        for configured in &config.devices {
            let account_device = bound.as_ref().and_then(|bound| {
                crate::cloud_api::match_account_device(
                    &configured.product_key,
                    &configured.device_key,
                    bound,
                )
            });
            devices.push(CliDevice {
                device: account_device
                    .cloned()
                    .unwrap_or_else(|| config_device_as_device(configured)),
                configured: Some(configured.clone()),
                account_bound: account_device.is_some(),
            });
        }
    } else if let Some(bound) = bound {
        for device in bound {
            let configured = ConfigDevice::from_cloud(&device).ok();
            devices.push(CliDevice {
                device,
                configured,
                account_bound: true,
            });
        }
    }

    if let Some(filter) = cli
        .device
        .as_deref()
        .map(str::trim)
        .filter(|filter| !filter.is_empty())
    {
        devices = device_matches(devices, Some(filter), |selected, needle| {
            device_match(Some(&selected.device), selected.configured.as_ref(), needle)
        })?;
        if devices.is_empty() {
            return Err(PecronError::DeviceNotFound(format!(
                "no configured or bound device matches {filter:?}"
            )));
        }
    }
    if devices.is_empty() {
        return Err(PecronError::InvalidInput(
            "no devices are available; run `pecron setup` or select an account device".into(),
        ));
    }
    Ok(devices)
}

fn select_cli_device(mut devices: Vec<CliDevice>, filter: Option<&str>) -> Result<CliDevice> {
    if filter.is_none_or(|filter| filter.trim().is_empty()) {
        return Err(PecronError::InvalidInput(
            "a control write requires an explicit --device selection".into(),
        ));
    }
    if devices.len() != 1 {
        let names = devices
            .iter()
            .map(|selected| {
                format!(
                    "{} ({})",
                    selected.device.device_name, selected.device.device_key
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        return Err(PecronError::InvalidInput(format!(
            "--device must select one device; matches: {names}"
        )));
    }
    Ok(devices.remove(0))
}

async fn device_tsl(
    cloud: Option<&Arc<CloudClient>>,
    selected: &CliDevice,
) -> Result<Vec<TslProperty>> {
    let live = if selected.account_bound {
        if let Some(cloud) = cloud {
            cloud.get_product_tsl_catalog(&selected.device).await.ok()
        } else {
            None
        }
    } else {
        None
    };
    Ok(select_control_tsl_catalog(
        live,
        cached_tsl_catalog(selected.configured.as_ref()),
    ))
}

#[cfg(test)]
fn cached_tsl_properties(configured: Option<&ConfigDevice>) -> Vec<TslProperty> {
    cached_tsl_catalog(configured).unwrap_or_default()
}

fn cached_tsl_catalog(configured: Option<&ConfigDevice>) -> Option<Vec<TslProperty>> {
    let configured = configured?;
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
                .filter_map(|value| serde_json::from_value::<TslProperty>(value.clone()).ok())
                .collect(),
        );
    }
    let cached = configured.tsl_cache.as_ref()?;
    // An explicitly empty cache is unavailable metadata and permits the
    // normal fallback. Preserve `Some(empty)` only for nonempty caches whose
    // rows are all invalid, so malformed explicit write metadata fails closed.
    if cached.is_empty() {
        return None;
    }
    let properties = cached
        .iter()
        .filter_map(|value| serde_json::from_value::<TslProperty>(value.clone()).ok())
        .collect::<Vec<_>>();
    if configured.tsl_cache_is_default.is_none() && is_default_control_tsl(&properties) {
        return None;
    }
    Some(properties)
}

async fn monitor_tsl_by_device(
    selected: &[(Device, Option<ConfigDevice>, bool)],
    cloud: Option<&Arc<tokio::sync::Mutex<CloudClient>>>,
) -> HashMap<String, Vec<TslProperty>> {
    let mut properties_by_device = HashMap::new();
    for (device, configured, account_bound) in selected {
        let live = if *account_bound {
            if let Some(client) = cloud {
                client
                    .lock()
                    .await
                    .get_product_tsl_catalog(device)
                    .await
                    .ok()
            } else {
                None
            }
        } else {
            // Offline-configured devices cannot query the account service, but
            // their cached TSL is still needed for local integer-coded BOOLs.
            None
        };
        properties_by_device.insert(
            device.device_key.clone(),
            select_control_tsl_catalog(
                live,
                cached_tsl_catalog(
                    configured
                        .as_ref()
                        .filter(|config| config.product_key == device.product_key),
                ),
            ),
        );
    }
    properties_by_device
}

async fn run_tsl(cli: &Cli, writable: bool) -> Result<()> {
    let config = load_config_optional(cli)?;
    let cloud = cloud_for_cli(cli, config.as_ref()).await?;
    let selected = cli_devices(cli, config.as_ref(), cloud.as_ref()).await?;
    let mut output = Vec::with_capacity(selected.len());
    for selected in selected {
        let mut properties = device_tsl(cloud.as_ref(), &selected).await?;
        if writable {
            properties.retain(|property| property.writable);
        }
        output.push(tsl_summary(&selected.device, &properties));
        if !cli.json {
            print_tsl(&selected.device, &properties);
        }
    }
    if cli.json {
        print_json(&output)?;
    }
    Ok(())
}

async fn run_controls(cli: &Cli) -> Result<()> {
    let config = load_config_optional(cli)?;
    let cloud = cloud_for_cli(cli, config.as_ref()).await?;
    let selected = cli_devices(cli, config.as_ref(), cloud.as_ref()).await?;
    let mut output = Vec::with_capacity(selected.len());
    let mut text_output = String::new();
    for selected in selected {
        let properties = device_tsl(cloud.as_ref(), &selected).await?;
        let catalog = crate::ControlCatalog::from_tsl(&properties);
        if !cli.json {
            text_output.push_str(&controls_catalog_text(
                &selected.device.device_name,
                &selected.device.device_key,
                &catalog,
            ));
        }
        output.push(json!({
            "device": selected.device.device_name,
            "device_key": selected.device.device_key,
            "product": selected.device.product_name,
            "writable_count": catalog.writable_count,
            "read_only_count": catalog.read_only_count,
            "properties": catalog.properties,
        }));
    }
    if cli.json {
        print_json(&output)
    } else {
        print!("{text_output}");
        Ok(())
    }
}

fn controls_catalog_text(
    device_name: &str,
    device_key: &str,
    catalog: &crate::ControlCatalog,
) -> String {
    let mut output = format!(
        "{} ({}) — {} writable controls, {} read-only properties\n",
        device_name, device_key, catalog.writable_count, catalog.read_only_count
    );
    for property in &catalog.properties {
        output.push_str(&format!(
            "  {:30} {:16} {}\n",
            property.code,
            property.data_type,
            if property.writable {
                "writable"
            } else {
                "read-only"
            }
        ));
        let options = controls_enum_options(property);
        if !options.is_empty() {
            output.push_str("  ");
            output.push_str(&" ".repeat(29));
            for (index, option) in options.iter().enumerate() {
                if index > 0 {
                    output.push_str("  ");
                }
                output.push_str(&format!("{}={}", option.value, option.name));
            }
            output.push('\n');
        }
    }
    output
}

fn controls_enum_options(property: &TslProperty) -> Vec<TslEnumValue> {
    if !property.data_type.eq_ignore_ascii_case("ENUM") {
        return Vec::new();
    }

    let dynamic = property
        .enum_values
        .iter()
        .filter(|option| !option.name.trim().is_empty())
        .cloned()
        .collect::<Vec<_>>();
    if !dynamic.is_empty() {
        return dynamic;
    }

    upstream_enum_labels(&property.code)
        .unwrap_or_default()
        .iter()
        .map(|(value, name)| TslEnumValue {
            value: value.to_string(),
            name: (*name).to_owned(),
        })
        .collect()
}

/// Value labels mirrored from pecron-monitor/constants.py::ENUM_LABELS.
/// Upstream has no focused test for this `--controls` presentation branch.
fn upstream_enum_labels(code: &str) -> Option<&'static [(i64, &'static str)]> {
    match code {
        "charging_limit_voltage_iaos" => Some(&[
            (0, "12.8V"),
            (1, "13.2V"),
            (2, "13.6V"),
            (3, "14.0V"),
            (4, "14.4V"),
            (5, "14.6V"),
        ]),
        "discharge_limiting_voltage_iaos" => Some(&[
            (0, "10.4V"),
            (1, "10.8V"),
            (2, "11.2V"),
            (3, "11.6V"),
            (4, "12.0V"),
        ]),
        "charging_current_limit_iaos" => Some(&[
            (0, "50A"),
            (1, "60A"),
            (2, "70A"),
            (3, "80A"),
            (4, "90A"),
            (5, "100A"),
            (6, "110A"),
            (7, "120A"),
        ]),
        "discharge_limiting_current_iaos" => Some(&[
            (0, "80A"),
            (1, "100A"),
            (2, "120A"),
            (3, "140A"),
            (4, "160A"),
            (5, "180A"),
            (6, "200A"),
            (7, "220A"),
        ]),
        "battery_heating_mode_us" => Some(&[(0, "Charging Heating"), (1, "Keep Warm")]),
        "device_status_hm" => Some(&[
            (0, "Shut Down"),
            (1, "Charging"),
            (2, "DC Discharge"),
            (3, "AC Discharge"),
            (4, "Standby"),
            (5, "Conservation"),
        ]),
        "device_standy_times_as" => Some(&[
            (0, "24 Hours"),
            (1, "48 Hours"),
            (2, "7 Days"),
            (3, "14 Days"),
            (4, "Always On"),
        ]),
        "battery_coding_us" => Some(&[
            (1, "1"),
            (2, "2"),
            (3, "3"),
            (4, "4"),
            (5, "5"),
            (6, "6"),
            (7, "7"),
            (8, "8"),
            (9, "9"),
            (10, "Host"),
        ]),
        "FAULT_ALARM_ENUM" => Some(&[
            (0, "Normal"),
            (1, "Battery Over-Temperature"),
            (2, "Battery Overvoltage"),
            (3, "Battery Undervoltage"),
            (4, "Battery Short Circuit"),
            (5, "Charge Overcurrent"),
            (6, "Discharge Overcurrent"),
            (7, "Charger Input Overvoltage"),
            (8, "Charger Input Overcurrent"),
            (9, "Charger Output Overvoltage"),
            (10, "Charger Output Overcurrent"),
            (11, "Charger Output Short Circuit"),
            (12, "Charger Input Undervoltage"),
            (13, "Charger Overheating"),
            (14, "DC Output Short Circuit"),
            (15, "DC Output Overvoltage"),
            (16, "DC Output Overcurrent"),
            (17, "DC Output Over-Temperature"),
        ]),
        "high_frequency_reporting" => Some(&[
            (0, "Infrequent"),
            (1, "LAN High-Freq"),
            (2, "WiFi High-Freq"),
            (3, "LAN+WiFi High-Freq"),
        ]),
        "machine_screen_light_as" => {
            Some(&[(0, "5%"), (1, "20%"), (2, "50%"), (3, "80%"), (4, "100%")])
        }
        "noastime_io" => Some(&[
            (0, "Off"),
            (1, "1 Hour"),
            (2, "2 Hours"),
            (3, "3 Hours"),
            (4, "4 Hours"),
        ]),
        "ac_output_voltage_io" => Some(&[
            (0, "100V"),
            (1, "110V"),
            (2, "120V"),
            (3, "220V"),
            (4, "230V"),
            (5, "240V"),
        ]),
        "ac_output_frequency_io" => Some(&[(0, "50Hz"), (1, "60Hz")]),
        "ac_charging_power_ios" => Some(&[
            (0, "0%"),
            (1, "10%"),
            (2, "20%"),
            (3, "30%"),
            (4, "40%"),
            (5, "50%"),
            (6, "60%"),
            (7, "70%"),
            (8, "80%"),
            (9, "90%"),
            (10, "100%"),
        ]),
        _ => None,
    }
}

async fn run_diagnostics(cli: &Cli) -> Result<()> {
    let config = load_config_optional(cli)?.unwrap_or_default();
    let (cloud, cloud_error) = match cloud_for_cli(cli, Some(&config)).await {
        Ok(cloud) => (cloud, None),
        Err(error) => (None, Some(error)),
    };
    let snapshot = if cloud_error.is_none() {
        run_monitor_mode(cli, false, false, false, None, false, false)
            .await
            .ok()
            .and_then(|outcome| match outcome {
                MonitorRunOutcome::Complete(snapshot) => snapshot,
                MonitorRunOutcome::Raw(_) => None,
                #[cfg(feature = "tui")]
                MonitorRunOutcome::Reconfigure => None,
            })
    } else {
        None
    };
    let statuses = snapshot
        .as_ref()
        .map(|snapshot| snapshot.devices.as_slice())
        .unwrap_or_default();
    let mut report = DiagnosticReport::collect(
        &config,
        cloud
            .as_deref()
            .map(|client| client as &dyn CloudDiagnosticApi),
        statuses,
    )
    .await;
    if cloud_error.is_some() {
        report.cloud_account = crate::DiagnosticCheck {
            state: crate::DiagnosticState::Failed,
            summary: "Cloud authentication or account requests failed".into(),
        };
        report.cloud_catalog = crate::DiagnosticCheck {
            state: crate::DiagnosticState::NotChecked,
            summary: "Product catalog was skipped after cloud access failed".into(),
        };
    }
    print_json(&report)
}

struct CliControlRuntime {
    router: ControlRouter,
    #[cfg(feature = "cloud-mqtt")]
    mqtt: Option<CliMqttRuntime>,
}

impl CliControlRuntime {
    async fn stop(self) {
        #[cfg(feature = "cloud-mqtt")]
        if let Some(mqtt) = self.mqtt {
            mqtt.stop().await;
        }
    }
}

async fn control_runtime(
    cli: &Cli,
    config: Option<&AppConfig>,
    selected: &CliDevice,
    properties: &[TslProperty],
    cloud: Option<&Arc<CloudClient>>,
) -> Result<CliControlRuntime> {
    let mode = resolved_mode(cli, config);
    let configured = selected.configured.as_ref();
    let datapoints = control_datapoints_for_tsl(
        properties,
        configured
            .and_then(|configured| configured.controls_for_product(&selected.device.product_key)),
    )?;
    let mut backends: Vec<Arc<dyn ControlBackend>> = Vec::new();
    if mode_uses_wifi(mode) {
        if let Some(configured) = configured {
            if let (Some(ip), Some(auth_key)) = (configured.lan_ip, configured.local_auth_key()) {
                let transport = LocalTcpTransport::new(ip.to_string(), auth_key.expose_secret())?;
                backends.push(Arc::new(WifiControlBackend::new(
                    &selected.device,
                    transport,
                    datapoints.clone(),
                )?));
            }
        }
    }
    #[cfg(feature = "ble")]
    if mode_uses_ble(mode) && !cli.no_ble {
        if let Some(configured) = configured {
            if configured.uses_ble() {
                if let Some(auth_key) = configured.local_auth_key() {
                    match crate::transport::ble::BleTransport::new(
                        auth_key.expose_secret(),
                        configured.ble_address.clone(),
                        Some(selected.device.device_key.clone()),
                    )
                    .await
                    {
                        Ok(transport) => backends.push(Arc::new(crate::BleControlBackend::new(
                            &selected.device,
                            transport,
                            datapoints.clone(),
                        )?)),
                        Err(error) if mode == TransportMode::BleOnly => return Err(error),
                        Err(error) if cli.verbose > 0 => {
                            eprintln!("BLE control unavailable: {error}")
                        }
                        Err(_) => {}
                    }
                }
            }
        }
    }
    #[cfg(not(feature = "ble"))]
    if mode == TransportMode::BleOnly && !cli.no_ble {
        return Err(PecronError::InvalidInput(
            "BLE mode is unavailable; rebuild with the ble feature".into(),
        ));
    }

    #[cfg(feature = "cloud-mqtt")]
    let mqtt = if mode_uses_mqtt(mode) && selected.account_bound {
        if let Some(cloud) = cloud {
            let tokens = cloud
                .tokens()
                .cloned()
                .ok_or_else(|| PecronError::Authentication {
                    message: "cloud MQTT requires an authenticated account".into(),
                    code: None,
                })?;
            let cache = Arc::new(MqttStatusCache::default());
            let cloud_availability = cache.cloud_availability();
            if let Some(config) = config {
                cloud_availability
                    .set_poll_interval(config.poll_interval)
                    .await;
                cloud_availability
                    .set_poll_interval_guidance_target(PollIntervalGuidanceTarget::ConfigFile)
                    .await;
            }
            let tsl_by_device =
                HashMap::from([(selected.device.device_key.clone(), properties.to_vec())]);
            let mut mqtt = start_mqtt_runtime_for_account(
                cloud.region(),
                tokens,
                std::slice::from_ref(&selected.device),
                &tsl_by_device,
                cache.clone(),
                None,
                mqtt_broker_rejection_delay(config),
            )
            .await?;
            mqtt.log_guidance();
            backends.push(Arc::new(
                crate::CloudMqttControlBackend::new_for_device(
                    mqtt.handle.clone(),
                    &selected.device,
                    datapoints.clone(),
                )?
                .with_status_cache(cache),
            ));
            Some(mqtt)
        } else {
            None
        }
    } else {
        None
    };
    #[cfg(not(feature = "cloud-mqtt"))]
    let mqtt: Option<()> = None;

    if mode_uses_rest(mode) && selected.account_bound {
        if let Some(cloud) = cloud {
            backends.push(Arc::new(CloudRestControlBackend::new(cloud.clone())));
        }
    }
    if mode == TransportMode::MqttOnly && mqtt.is_none() {
        return Err(PecronError::InvalidInput(
            "MQTT control mode is unavailable; rebuild with cloud-mqtt and configure an account"
                .into(),
        ));
    }
    if backends.is_empty() {
        return Err(PecronError::InvalidInput(
            "no control transport is configured; use `pecron setup` and select a usable mode"
                .into(),
        ));
    }
    Ok(CliControlRuntime {
        router: ControlRouter::new(backends),
        #[cfg(feature = "cloud-mqtt")]
        mqtt,
    })
}

fn confirm_write(cli: &Cli, description: &str) -> Result<()> {
    eprintln!("Requested write: {description}");
    if cli.yes {
        return Ok(());
    }
    if !io::stdin().is_terminal() {
        return Err(PecronError::InvalidInput(
            "noninteractive writes require --yes after reviewing the target and value".into(),
        ));
    }
    let answer = prompt_line("Type yes to send this write: ")?;
    if answer.eq_ignore_ascii_case("yes") {
        Ok(())
    } else {
        Err(PecronError::InvalidInput("write cancelled".into()))
    }
}

enum SetRequest {
    Alias(ControlAlias, bool),
    Property(String, PropertyValue),
}

fn requested_writes(command: &Command) -> Result<Vec<SetRequest>> {
    let Command::Set {
        ac,
        dc,
        charge_speed,
        property,
        value,
    } = command
    else {
        return Err(PecronError::InvalidInput("missing set request".into()));
    };
    let mut writes = Vec::new();
    if let Some(enabled) = ac {
        writes.push(SetRequest::Alias(ControlAlias::Ac, (*enabled).into()));
    }
    if let Some(enabled) = dc {
        writes.push(SetRequest::Alias(ControlAlias::Dc, (*enabled).into()));
    }
    if let Some(speed) = charge_speed {
        writes.push(SetRequest::Property(
            "ac_charging_power_ios".into(),
            parse_property_value(speed)?,
        ));
    }
    if let Some(code) = property {
        writes.push(SetRequest::Property(
            code.clone(),
            parse_property_value(value.as_deref().unwrap_or_default())?,
        ));
    }
    Ok(writes)
}

async fn run_set(cli: &Cli) -> Result<()> {
    let config = load_config_optional(cli)?;
    let cloud = cloud_for_cli(cli, config.as_ref()).await?;
    let selected = select_cli_device(
        cli_devices(cli, config.as_ref(), cloud.as_ref()).await?,
        cli.device.as_deref(),
    )?;
    let properties = device_tsl(cloud.as_ref(), &selected).await?;
    let writes = requested_writes(cli.command.as_ref().expect("command checked"))?;
    let mut validated = Vec::with_capacity(writes.len());
    let mut rendered = Vec::with_capacity(writes.len());
    for request in writes {
        let (property, value) = match &request {
            SetRequest::Alias(alias, enabled) => {
                resolve_switch_alias(&properties, *alias, *enabled)?
            }
            SetRequest::Property(code, value) => {
                let property = properties
                    .iter()
                    .find(|property| property.code == *code)
                    .ok_or_else(|| {
                        PecronError::InvalidInput(format!(
                            "property {code:?} is not present in the selected product TSL"
                        ))
                    })?;
                if !property.writable {
                    return Err(PecronError::InvalidInput(format!(
                        "property {code:?} is read-only in the selected product TSL"
                    )));
                }
                crate::validate_control_value(property, value)?;
                (property, value.clone())
            }
        };
        rendered.push(format!("{}={value:?}", property.code));
        validated.push((request, property));
    }
    confirm_write(
        cli,
        &format!(
            "{} ({}) {}",
            selected.device.device_name,
            selected.device.device_key,
            rendered.join(", ")
        ),
    )?;
    let runtime =
        control_runtime(cli, config.as_ref(), &selected, &properties, cloud.as_ref()).await?;
    let write_result = async {
        let mut results = Vec::with_capacity(validated.len());
        for (request, property) in validated {
            let result = match request {
                SetRequest::Alias(alias, enabled) => {
                    runtime
                        .router
                        .set_alias(&selected.device, &properties, alias, enabled, true)
                        .await?
                }
                SetRequest::Property(_, value) => {
                    runtime
                        .router
                        .set(&selected.device, property, value, true)
                        .await?
                }
            };
            results.push(result);
        }
        Ok::<_, PecronError>(results)
    }
    .await;
    let show_switches = !cli.json
        && matches!(
            cli.command.as_ref(),
            Some(Command::Set { ac: Some(_), .. } | Command::Set { dc: Some(_), .. })
        );
    let switches = if show_switches && write_result.is_ok() {
        Some(runtime.router.read_output_switches(&selected.device).await)
    } else {
        None
    };
    runtime.stop().await;
    let results = write_result?;
    if cli.json {
        print_json(&results)
    } else {
        for result in results {
            println!(
                "{} {} via {:?} ({:?})",
                result.device_key, result.property_code, result.transport, result.verification
            );
        }
        if let Some((ac, dc)) = switches {
            println!(
                "{}",
                observed_switches_line(&selected.device.device_key, ac, dc)
            );
        }
        Ok(())
    }
}

fn observed_switches_line(device_key: &str, ac: Option<bool>, dc: Option<bool>) -> String {
    let display = |state| match state {
        Some(true) => "ON",
        Some(false) => "OFF",
        None => "unavailable",
    };
    format!(
        "{device_key} observed after write AC={} DC={}",
        display(ac),
        display(dc)
    )
}

async fn run_probe(
    cli: &Cli,
    property_code: &str,
    min: i64,
    max: i64,
    max_candidates: usize,
) -> Result<()> {
    let config = load_config_optional(cli)?;
    let cloud = cloud_for_cli(cli, config.as_ref()).await?;
    let selected = select_cli_device(
        cli_devices(cli, config.as_ref(), cloud.as_ref()).await?,
        cli.device.as_deref(),
    )?;
    let properties = device_tsl(cloud.as_ref(), &selected).await?;
    let property = properties
        .iter()
        .find(|property| property.code == property_code)
        .ok_or_else(|| {
            PecronError::InvalidInput(format!(
                "property {property_code:?} is not present in the selected product TSL"
            ))
        })?;
    let policy = ControlProbePolicy {
        min_value: min,
        max_value: max,
        max_candidates,
        settle_delay: Duration::from_secs(1),
        operation_timeout: Duration::from_secs(10),
    };
    let runtime =
        control_runtime(cli, config.as_ref(), &selected, &properties, cloud.as_ref()).await?;
    let original = runtime
        .router
        .read_value(&selected.device, property)
        .await?;
    confirm_write(
        cli,
        &format!(
            "probe {} ({}) property {} from {min} through {max} (up to {max_candidates} candidate writes); original value {} will be restored",
            selected.device.device_name,
            selected.device.device_key,
            property.code,
            original.unwrap_or(Value::Null)
        ),
    )?;
    let (cancellation, mut receiver) = tokio::sync::watch::channel(false);
    let report = await_probe_with_interrupt(
        cancellation,
        wait_for_cli_interrupt(),
        runtime
            .router
            .probe_values(&selected.device, property, &policy, &mut receiver),
    )
    .await;
    runtime.stop().await;
    let report = report?;
    print_json(&report)
}

async fn wait_for_cli_interrupt() {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(terminate) = terminate.as_mut() {
                    terminate.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

async fn wait_for_monitor_stop(receiver: &mut tokio::sync::watch::Receiver<bool>) {
    let _ = receiver.wait_for(|stop| *stop).await;
}

async fn while_monitor_running<T>(
    stop: &mut tokio::sync::watch::Receiver<bool>,
    work: impl Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = wait_for_monitor_stop(stop) => None,
        result = work => Some(result),
    }
}

struct MonitorInterrupt {
    receiver: tokio::sync::watch::Receiver<bool>,
    task: tokio::task::JoinHandle<()>,
}

impl MonitorInterrupt {
    fn start(injected: Option<tokio::sync::watch::Receiver<bool>>) -> Self {
        let (sender, receiver) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(async move {
            if let Some(mut injected) = injected {
                wait_for_monitor_stop(&mut injected).await;
            } else {
                wait_for_cli_interrupt().await;
            }
            let _ = sender.send(true);
        });
        Self { receiver, task }
    }
}

impl Drop for MonitorInterrupt {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Run one probe while forwarding a real or injected CLI interrupt into the
/// library cancellation token. The probe future owns restoration, so this
/// helper does not return until that restoration path has completed.
async fn await_probe_with_interrupt<Interrupt, Probe>(
    cancellation: tokio::sync::watch::Sender<bool>,
    interrupt: Interrupt,
    probe: Probe,
) -> Probe::Output
where
    Interrupt: Future<Output = ()>,
    Probe: Future,
{
    tokio::pin!(interrupt);
    tokio::pin!(probe);
    tokio::select! {
        // Poll the interrupt future before starting the probe. In the real
        // CLI, Tokio installs its OS signal handler on this first poll.
        biased;
        _ = &mut interrupt => {
            let _ = cancellation.send(true);
            probe.await
        }
        result = &mut probe => result,
    }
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

fn build_cli_wifi_control_backend(
    device: &Device,
    configured: &ConfigDevice,
    mappings: &HashMap<String, u16>,
    session: WifiSessionCoordinator,
) -> Result<Option<Arc<dyn ControlBackend>>> {
    let Some(key) = configured.local_auth_key() else {
        return Ok(None);
    };
    let host = configured
        .lan_ip
        .map(|ip| ip.to_string())
        .unwrap_or_else(|| "127.0.0.1".to_owned());
    let transport = LocalTcpTransport::new(host, key.expose_secret())?;
    Ok(Some(Arc::new(
        WifiControlBackend::new_with_session_and_tsl_catalog(
            device,
            transport,
            mappings.clone(),
            session,
        )?,
    )))
}

fn build_cli_wifi_status_source(
    configured: &ConfigDevice,
    model: &str,
    product_key: &str,
    status_tsl: StatusTsl,
    session: WifiSessionCoordinator,
    persister: Option<Arc<dyn LanAddressPersister>>,
) -> Result<Option<Arc<dyn StatusSource>>> {
    let Some(key) = configured.local_auth_key() else {
        return Ok(None);
    };
    let discovery = (configured.auto_discover || configured.lan_ip.is_none()).then(|| {
        let (_, scanner, authenticator) =
            build_lan_discovery_adapters(None, Duration::from_millis(350), Duration::from_secs(3));
        Arc::new(AuthenticatedWifiAddressDiscovery::new(
            configured.clone(),
            scanner,
            authenticator,
        )) as Arc<dyn WifiAddressDiscovery>
    });
    let factory = Arc::new(
        TcpWifiStatusSourceFactory::new(key.expose_secret(), model)
            .with_product_key(product_key)
            .with_status_tsl(status_tsl)
            .with_session_coordinator(session)
            .with_initial_address(configured.lan_ip),
    );
    Ok(Some(Arc::new(RecoveringWifiStatusSource::new(
        configured.device_key.clone(),
        configured.lan_ip,
        configured.auto_discover,
        discovery,
        factory,
        persister,
    )?)))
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

fn monitor_policy_poll_seconds(
    configured_seconds: u64,
    mode: TransportMode,
    watch_mode: bool,
    tui_mode: bool,
) -> u64 {
    if !watch_mode && !tui_mode && mode_uses_cloud(mode) {
        // The transport and monitor policy types enforce the recurring cloud
        // cadence floor. One-shot status still validates the saved value's
        // general bounds, then uses the minimum admissible policy interval;
        // it runs a single bounded collection and does not start a poll loop.
        configured_seconds.max(crate::MIN_CLOUD_POLL_INTERVAL.as_secs())
    } else {
        configured_seconds
    }
}

fn has_cloud_credentials(cli: &Cli, config: Option<&AppConfig>) -> bool {
    (cli.email
        .as_deref()
        .is_some_and(|email| !email.trim().is_empty())
        || config
            .and_then(|config| config.email.as_deref())
            .is_some_and(|email| !email.trim().is_empty()))
        && (cli
            .password
            .as_ref()
            .is_some_and(|password| !password.0.is_empty())
            || config
                .and_then(|config| config.password.as_ref())
                .is_some_and(|password| !password.is_empty()))
}

fn config_can_run_offline(config: Option<&AppConfig>, filter: Option<&str>, no_ble: bool) -> bool {
    let Some(config) = config else {
        return false;
    };
    let Ok(selected) = device_matches(config.devices.iter().collect(), filter, |device, needle| {
        device_match(None, Some(device), needle)
    }) else {
        return false;
    };
    let mut count = 0;
    for device in selected {
        count += 1;
        let has_wifi = device.lan_ip.is_some();
        let has_ble = !no_ble && cfg!(feature = "ble") && device.uses_ble();
        if device.product_key.trim().is_empty()
            || device.device_key.trim().is_empty()
            || device
                .auth_key
                .as_ref()
                .is_none_or(crate::SecretString::is_empty)
            || !(has_wifi || has_ble)
        {
            return false;
        }
    }
    count > 0
}

fn resolve_configured_account_device(
    configured: &ConfigDevice,
    account_devices: &[Device],
) -> Option<Device> {
    resolve_account_device_by_identity(
        &configured.product_key,
        &configured.device_key,
        account_devices,
    )
}

fn resolve_account_device_by_identity(
    product_key: &str,
    device_key: &str,
    account_devices: &[Device],
) -> Option<Device> {
    let account_device =
        crate::cloud_api::match_account_device(product_key, device_key, account_devices)?;
    let mut resolved = account_device.clone();
    // Upstream keeps the configured device-key spelling after correcting a
    // stale product key. Monitor source attachment uses exact keys, so retain
    // that same identity across resolution and runtime attachment.
    resolved.device_key = device_key.to_owned();
    Some(resolved)
}

#[cfg(test)]
fn resolve_selected_account_devices(
    configured: &[ConfigDevice],
    account_devices: &[Device],
    filter: Option<&str>,
) -> Vec<Device> {
    let devices = configured
        .iter()
        .filter_map(|configured| {
            let resolved = resolve_configured_account_device(configured, account_devices)?;
            Some((resolved, configured))
        })
        .collect();
    device_matches(devices, filter, |(device, configured), needle| {
        device_match(Some(device), Some(configured), needle)
    })
    .unwrap_or_default()
    .into_iter()
    .map(|(device, _)| device)
    .collect()
}

fn monitor_device_selection(
    config: Option<&AppConfig>,
    account_devices: Option<&[Device]>,
) -> Vec<(Device, Option<ConfigDevice>, bool)> {
    match (config, account_devices) {
        (Some(config), Some(account_devices)) if !config.devices.is_empty() => config
            .devices
            .iter()
            .map(|configured| {
                let resolved = resolve_configured_account_device(configured, account_devices);
                let device = resolved
                    .clone()
                    .unwrap_or_else(|| config_device_as_device(configured));
                (device, Some(configured.clone()), resolved.is_some())
            })
            .collect(),
        (_, Some(account_devices)) => account_devices
            .iter()
            .cloned()
            .map(|device| {
                let configured = ConfigDevice::from_cloud(&device).ok();
                (device, configured, true)
            })
            .collect(),
        (Some(config), None) => config
            .devices
            .iter()
            .map(|configured| {
                (
                    config_device_as_device(configured),
                    Some(configured.clone()),
                    false,
                )
            })
            .collect(),
        (None, None) => Vec::new(),
    }
}

/// When cloud account resolution succeeded for at least one configured
/// device, unrelated unmatched entries without any selected local transport
/// must not abort monitoring of the usable cloud devices. Keep configured
/// local-only candidates when their mode and credentials can actually create
/// a local source.
fn remove_unrunnable_unbound_devices(
    selected: &mut Vec<(Device, Option<ConfigDevice>, bool)>,
    mode: TransportMode,
    no_ble: bool,
) -> Vec<String> {
    if !selected.iter().any(|(_, _, account_bound)| *account_bound) {
        return Vec::new();
    }

    let mut skipped = Vec::new();
    selected.retain(|(device, configured, account_bound)| {
        if *account_bound {
            return true;
        }
        let has_auth_key = configured
            .as_ref()
            .and_then(|configured| configured.auth_key.as_ref())
            .is_some_and(|auth_key| !auth_key.is_empty());
        let has_wifi_source = has_auth_key && mode_uses_wifi(mode);
        let has_ble_source = has_auth_key
            && mode_uses_ble(mode)
            && !no_ble
            && cfg!(feature = "ble")
            && configured.as_ref().is_some_and(ConfigDevice::uses_ble);
        if has_wifi_source || has_ble_source {
            true
        } else {
            skipped.push(device.device_key.clone());
            false
        }
    });
    skipped
}

/// Finalize the selected set after successful cloud authentication. Startup
/// must have at least one configured device bound to this account; once it
/// does, unrelated unbound rows are retained only when a local source can
/// actually be built for them.
fn finalize_cloud_startup_devices(
    selected: &mut Vec<(Device, Option<ConfigDevice>, bool)>,
    mode: TransportMode,
    no_ble: bool,
) -> Result<Vec<String>> {
    if !selected.iter().any(|(_, _, account_bound)| *account_bound) {
        return Err(PecronError::DeviceNotFound(
            "no selected configured devices are bound to this Pecron account".into(),
        ));
    }
    let skipped = remove_unrunnable_unbound_devices(selected, mode, no_ble);
    if selected.is_empty() {
        return Err(PecronError::InvalidInput(
            "no devices are available; run `pecron setup` or select an account device".into(),
        ));
    }
    Ok(skipped)
}

async fn fetch_monitor_local_auth_keys(
    selected: &mut [(Device, Option<ConfigDevice>, bool)],
    mode: TransportMode,
    no_ble: bool,
    cloud: Option<&tokio::sync::Mutex<CloudClient>>,
) {
    let Some(cloud) = cloud.filter(|_| mode == TransportMode::Automatic) else {
        return;
    };
    let cloud = cloud.lock().await;
    for (device, configured, account_bound) in selected {
        let Some(configured) = configured.as_mut().filter(|_| *account_bound) else {
            continue;
        };
        let wifi = configured.lan_ip.is_some() || configured.auto_discover;
        let ble = !no_ble && cfg!(feature = "ble") && configured.uses_ble();
        if (wifi || ble)
            && configured
                .fetch_missing_local_auth_key(&cloud, device)
                .await
                .is_err()
        {
            eprintln!(
                "Could not read the local auth key for {}; continuing with configured cloud sources",
                device.device_key
            );
        }
    }
}

/// Build the managed-rule TSL view with the effective datapoint IDs used by
/// transport control adapters. Explicit per-device overrides are applied to
/// writable properties; ambiguous or otherwise unmappable writable entries
/// lose their packet ID and therefore cannot fall back to a stale startup ID.
fn managed_rule_control_tsl(
    selected: &[(Device, Option<ConfigDevice>, bool)],
    tsl_by_device: &HashMap<String, Vec<TslProperty>>,
) -> HashMap<String, Vec<TslProperty>> {
    selected
        .iter()
        .filter_map(|(device, configured, _)| {
            let mut properties = tsl_by_device
                .get(&device.device_key)
                .or_else(|| {
                    tsl_by_device
                        .iter()
                        .find(|(key, _)| key.eq_ignore_ascii_case(&device.device_key))
                        .map(|(_, properties)| properties)
                })?
                .clone();
            let mappings = match control_datapoints_for_tsl(
                &properties,
                configured
                    .as_ref()
                    .and_then(|configured| configured.controls_for_product(&device.product_key)),
            ) {
                Ok(mappings) => mappings,
                Err(error) => {
                    eprintln!(
                        "Managed rule controls for {} are unavailable: {error}",
                        device.device_key
                    );
                    HashMap::new()
                }
            };
            for property in &mut properties {
                if property.writable {
                    property.datapoint_id = mappings.get(&property.code).copied();
                }
            }
            Some((device.device_key.clone(), properties))
        })
        .collect()
}

#[cfg(feature = "cloud-mqtt")]
type ManagedRuleMqttHandle = CloudMqttHandle;
#[cfg(not(feature = "cloud-mqtt"))]
type ManagedRuleMqttHandle = ();
#[cfg(feature = "cloud-mqtt")]
type ManagedRuleMqttSession = crate::CloudMqttControlSession;
#[cfg(not(feature = "cloud-mqtt"))]
type ManagedRuleMqttSession = ();

fn managed_rule_mqtt_session(handle: Option<ManagedRuleMqttHandle>) -> ManagedRuleMqttSession {
    #[cfg(feature = "cloud-mqtt")]
    {
        crate::CloudMqttControlSession::new(handle)
    }
    #[cfg(not(feature = "cloud-mqtt"))]
    {
        let _ = handle;
    }
}

#[cfg(feature = "cloud-mqtt")]
struct CliMqttRuntime {
    shutdown: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
    event_task: tokio::task::JoinHandle<()>,
    guidance: Option<tokio::sync::mpsc::UnboundedReceiver<String>>,
    guidance_logger: Option<tokio::task::JoinHandle<()>>,
    handle: CloudMqttHandle,
}

#[cfg(feature = "cloud-mqtt")]
impl CliMqttRuntime {
    async fn stop(self) {
        let _ = self.shutdown.send(true);
        let _ = self.task.await;
        let _ = self.event_task.await;
        if let Some(logger) = self.guidance_logger {
            let _ = logger.await;
        }
    }

    #[cfg(feature = "tui")]
    fn take_guidance_receiver(&mut self) -> Option<tokio::sync::mpsc::UnboundedReceiver<String>> {
        self.guidance.take()
    }

    fn log_guidance(&mut self) {
        let Some(mut guidance) = self.guidance.take() else {
            return;
        };
        self.guidance_logger = Some(tokio::spawn(async move {
            while let Some(message) = guidance.recv().await {
                eprintln!("Cloud MQTT: {message}");
            }
        }));
    }
}

/// State machine for an automatic run that temporarily lost cloud access.
///
/// The controller deliberately keeps credentials only for the lifetime of the
/// running CLI invocation. A recovery attempt authenticates and resolves the
/// configured devices that remain account-bound; only then are cloud status
/// sources attached to the already-running local monitor.
struct CloudRecoveryController {
    region: Region,
    email: String,
    password: crate::SecretString,
    mode: TransportMode,
    selected: Vec<(Device, Option<ConfigDevice>, bool)>,
    tsl_by_device: HashMap<String, Vec<TslProperty>>,
    control_catalog: ManagedControlCatalog,
    rest_control_session: CloudRestControlSession,
    mqtt_control_session: ManagedRuleMqttSession,
    cache: Arc<MqttStatusCache>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
    recovery_state: CloudRecoveryState,
    recovery_cooldown: CloudRecoveryCooldown,
    recovery_started_at: Instant,
    login_preference: crate::CloudLoginPreference,
    token_renewal: Option<CliCloudRenewal>,
    recovered_client: Option<Arc<tokio::sync::Mutex<CloudClient>>>,
    local_recovery: Option<CliLocalRecovery>,
    #[cfg(test)]
    test_endpoint: Option<url::Url>,
    #[cfg(test)]
    test_recovery_elapsed: Option<Arc<std::sync::atomic::AtomicU64>>,
    #[cfg(all(test, feature = "cloud-mqtt"))]
    test_mqtt_connector: Option<Arc<dyn crate::MqttConnector>>,
    #[cfg(feature = "cloud-mqtt")]
    mqtt_runtime: Option<CliMqttRuntime>,
    #[cfg(feature = "cloud-mqtt")]
    broker_rejection_delay: Duration,
}

struct CliLocalRecovery {
    #[cfg(feature = "ble")]
    no_ble: bool,
    lan_address_persister: Option<Arc<dyn LanAddressPersister>>,
    executor: Option<Arc<RoutedRuleExecutor>>,
}

struct CloudRecoveryInputs {
    region: Region,
    email: String,
    password: crate::SecretString,
    mode: TransportMode,
    selected: Vec<(Device, Option<ConfigDevice>, bool)>,
    tsl_by_device: HashMap<String, Vec<TslProperty>>,
    rest_control_session: CloudRestControlSession,
    mqtt_control_session: ManagedRuleMqttSession,
    cache: Arc<MqttStatusCache>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
    recovery_cooldown: CloudRecoveryCooldown,
}

struct CliCloudRenewal {
    renewal: crate::CloudSessionRenewal,
    route_task: tokio::task::JoinHandle<()>,
}

struct CliRenewalTargets {
    mode: TransportMode,
    monitor: Monitor,
    control_catalog: ManagedControlCatalog,
    rest_session: CloudRestControlSession,
    availability: Arc<crate::CloudAvailabilityCache>,
    mqtt_cache: Arc<MqttStatusCache>,
    #[cfg(feature = "cloud-mqtt")]
    mqtt_handle: Option<crate::CloudMqttHandle>,
    #[cfg(feature = "cloud-mqtt")]
    mqtt_session: ManagedRuleMqttSession,
}

impl CliCloudRenewal {
    fn start(
        client: Arc<tokio::sync::Mutex<CloudClient>>,
        email: String,
        password: crate::SecretString,
        devices: Vec<crate::CloudRenewalDevice>,
        targets: CliRenewalTargets,
        warmup: Option<crate::warmup::WarmupRenewal>,
    ) -> Self {
        let (renewal, mut handoffs) = crate::CloudSessionRenewal::start_managed_with_warmup(
            client.clone(),
            email,
            password,
            devices,
            warmup,
            #[cfg(feature = "cloud-mqtt")]
            targets.mqtt_handle.clone(),
        );
        let route_task = tokio::spawn(async move {
            while let Some(handoff) = handoffs.recv().await {
                match targets.replace_routes(&client, &handoff).await {
                    Ok(()) => handoff.routes_installed(),
                    Err(error) => {
                        eprintln!("Pecron cloud renewal could not install verified routes: {error}")
                    }
                }
            }
        });
        Self {
            renewal,
            route_task,
        }
    }

    async fn stop(self) {
        self.route_task.abort();
        self.renewal.stop().await;
        let _ = self.route_task.await;
    }
}

impl CliRenewalTargets {
    async fn replace_routes(
        &self,
        client: &Arc<tokio::sync::Mutex<CloudClient>>,
        handoff: &crate::CloudRenewalHandoff,
    ) -> Result<()> {
        for key in &handoff.changed_keys {
            self.control_catalog.remove_device(key).await;
        }
        self.rest_session
            .replace(
                Some(client.clone()),
                handoff
                    .devices
                    .iter()
                    .filter_map(|entry| entry.binding.clone())
                    .collect(),
            )
            .await;
        for entry in &handoff.devices {
            let key = &entry.device.device_key;
            if !handoff.changed_keys.contains(key) {
                self.availability
                    .record_rest_status(key, handoff.account_online(entry))
                    .await;
                continue;
            }
            let floor = self.mqtt_cache.invalidate_device_route(key).await;
            let mut sources: Vec<Arc<dyn StatusSource>> = Vec::new();
            if let Some(binding) = entry.binding.as_ref() {
                if mode_uses_rest(self.mode) {
                    sources.push(Arc::new(CloudRestStatusSource::new(
                        client.clone(),
                        binding.clone(),
                        crate::CloudRetryPolicy::default(),
                    )));
                }
                #[cfg(feature = "cloud-mqtt")]
                if let Some(handle) = self
                    .mqtt_handle
                    .as_ref()
                    .filter(|_| mode_uses_mqtt(self.mode))
                {
                    sources.push(Arc::new(crate::CloudMqttStatusSource::new(
                        &self.mqtt_cache,
                        handle.clone(),
                    )));
                }
            }
            self.monitor
                .replace_cloud_sources(key, entry.properties.clone(), sources)
                .await?;
            self.availability
                .record_rest_status(key, handoff.account_online(entry))
                .await;

            let mappings = control_datapoints_for_tsl(&entry.properties, None)?;
            #[cfg(feature = "cloud-mqtt")]
            self.mqtt_session
                .replace_device_datapoints(key, mappings.clone())
                .await;
            let mut properties = entry.properties.clone();
            for property in properties.iter_mut().filter(|property| property.writable) {
                property.datapoint_id = mappings.get(&property.code).copied();
            }
            self.control_catalog
                .replace_cloud_device(key, properties, floor)
                .await;
        }
        Ok(())
    }
}

fn cli_renewal_devices(
    selected: &[(Device, Option<ConfigDevice>, bool)],
    bound: &[Device],
    tsl_by_device: &HashMap<String, Vec<TslProperty>>,
) -> Vec<crate::CloudRenewalDevice> {
    selected
        .iter()
        .map(|(device, _, _)| crate::CloudRenewalDevice {
            device: device.clone(),
            binding: bound
                .iter()
                .find(|binding| binding.device_key.eq_ignore_ascii_case(&device.device_key))
                .cloned(),
            properties: tsl_by_device
                .get(&device.device_key)
                .cloned()
                .unwrap_or_default(),
        })
        .collect()
}

impl CloudRecoveryController {
    fn new(inputs: CloudRecoveryInputs) -> Self {
        let CloudRecoveryInputs {
            region,
            email,
            password,
            mode,
            selected,
            tsl_by_device,
            rest_control_session,
            mqtt_control_session,
            cache,
            cloud_availability,
            recovery_cooldown,
        } = inputs;
        Self {
            region,
            email,
            password,
            mode,
            selected,
            control_catalog: ManagedControlCatalog::new(tsl_by_device.clone()),
            tsl_by_device,
            rest_control_session,
            mqtt_control_session,
            cache,
            cloud_availability,
            recovery_state: CloudRecoveryState::fallback_at(Duration::ZERO),
            recovery_cooldown,
            recovery_started_at: Instant::now(),
            token_renewal: None,
            recovered_client: None,
            login_preference: crate::CloudLoginPreference::default(),
            local_recovery: None,
            #[cfg(test)]
            test_endpoint: None,
            #[cfg(test)]
            test_recovery_elapsed: None,
            #[cfg(all(test, feature = "cloud-mqtt"))]
            test_mqtt_connector: None,
            #[cfg(feature = "cloud-mqtt")]
            mqtt_runtime: None,
            #[cfg(feature = "cloud-mqtt")]
            broker_rejection_delay: mqtt_broker_rejection_delay(None),
        }
    }

    fn with_control_catalog(mut self, catalog: ManagedControlCatalog) -> Self {
        self.control_catalog = catalog;
        self
    }

    async fn recover_local_sources(
        &self,
        monitor_device: &MonitorDevice,
        configured: &ConfigDevice,
        canonical: &Device,
        properties: &[TslProperty],
    ) -> Result<()> {
        let Some(recovery) = self.local_recovery.as_ref() else {
            return Ok(());
        };
        let device = &monitor_device.device;
        let coordinator = &monitor_device.coordinator;
        let model = configured.recovered_local_model(canonical, &monitor_device.model);
        coordinator.update_local_model(model);
        let mappings = recovery.executor.as_ref().map(|_| {
            control_datapoints_for_tsl(
                properties,
                configured.controls_for_product(&canonical.product_key),
            )
        });
        if (configured.lan_ip.is_some() || configured.auto_discover)
            && !coordinator
                .has_status_source(crate::TransportKind::Wifi)
                .await
        {
            let session = WifiSessionCoordinator::new(configured.lan_ip);
            if let Some(source) = build_cli_wifi_status_source(
                configured,
                model,
                &canonical.product_key,
                coordinator.status_tsl(),
                session.clone(),
                recovery.lan_address_persister.clone(),
            )? {
                if coordinator.attach_missing_local_source(source).await? {
                    if let (Some(executor), Some(Ok(mappings))) = (&recovery.executor, &mappings) {
                        if let Some(backend) =
                            build_cli_wifi_control_backend(device, configured, mappings, session)?
                        {
                            executor.attach_missing_local_backend(&device.device_key, backend);
                        }
                    }
                }
            }
        }
        #[cfg(feature = "ble")]
        if !recovery.no_ble
            && configured.uses_ble()
            && !coordinator
                .has_status_source(crate::TransportKind::Ble)
                .await
        {
            if let Some(key) = configured.local_auth_key() {
                let transport = crate::transport::ble::BleTransport::new(
                    key.expose_secret(),
                    configured.ble_address.clone(),
                    Some(device.device_key.clone()),
                )
                .await?;
                let session = crate::transport::ble::BleDeviceSession::new(transport);
                let status =
                    crate::BleStatusSource::for_session(session.clone(), coordinator.status_tsl());
                if coordinator
                    .attach_missing_local_source(Arc::new(status))
                    .await?
                {
                    if let (Some(executor), Some(Ok(_))) = (&recovery.executor, &mappings) {
                        let backend = crate::BleControlBackend::for_session(device, session, None)?;
                        executor
                            .attach_missing_local_backend(&device.device_key, Arc::new(backend));
                    }
                }
            }
        }
        Ok(())
    }

    #[cfg(test)]
    async fn try_recover(&mut self, monitor: &Monitor) -> bool {
        self.try_recover_cancellable(monitor, None).await
    }

    async fn try_recover_cancellable(
        &mut self,
        monitor: &Monitor,
        mut shutdown: Option<tokio::sync::watch::Receiver<bool>>,
    ) -> bool {
        if self.recovered_client.is_some() {
            return false;
        }
        #[cfg(test)]
        let now = self
            .test_recovery_elapsed
            .as_ref()
            .map(|elapsed| Duration::from_nanos(elapsed.load(std::sync::atomic::Ordering::SeqCst)))
            .unwrap_or_else(|| self.recovery_started_at.elapsed());
        #[cfg(not(test))]
        let now = self.recovery_started_at.elapsed();
        if !self
            .recovery_state
            .recovery_ready(now, self.recovery_cooldown)
        {
            return false;
        }
        self.recovery_state.record_attempt(now);

        let mut client = match self.new_cloud_client() {
            Ok(client) => client,
            Err(error) => {
                eprintln!("Cloud recovery setup failed: {error}");
                return false;
            }
        };
        let mut login_preference = self.login_preference;
        client.set_login_preference(login_preference);
        let probe = async {
            client
                .login(&self.email, self.password.expose_secret())
                .await?;
            login_preference = client.login_preference();
            let candidates: Vec<_> = self
                .selected
                .iter()
                .map(|(device, _, _)| device.clone())
                .collect();
            let (devices, status) = client
                .resolve_configured_device_bindings_with_status(&candidates)
                .await?;
            let mut resolved = Vec::with_capacity(self.selected.len());
            let mut resolved_tsl = self.tsl_by_device.clone();
            let mut local_configs = HashMap::new();
            for ((configured_device, configured, _), device) in self.selected.iter().zip(devices) {
                if let Some(mut device) = device {
                    if let (Some(recovery), Some(configured), Some(monitored)) = (
                        self.local_recovery.as_ref(),
                        configured.as_ref(),
                        monitor.devices().iter().find(|monitored| {
                            monitored.device.device_key == configured_device.device_key
                        }),
                    ) {
                        let coordinator = &monitored.coordinator;
                        let wifi = (configured.lan_ip.is_some() || configured.auto_discover)
                            && !coordinator
                                .has_status_source(crate::TransportKind::Wifi)
                                .await;
                        #[cfg(feature = "ble")]
                        let ble = !recovery.no_ble
                            && configured.uses_ble()
                            && !coordinator
                                .has_status_source(crate::TransportKind::Ble)
                                .await;
                        #[cfg(not(feature = "ble"))]
                        let ble = {
                            let _ = recovery;
                            false
                        };
                        if wifi || ble {
                            let mut local = configured.clone();
                            match local.fetch_missing_local_auth_key(&client, &device).await {
                                Ok(()) if local.local_auth_key().is_some() => {
                                    local_configs
                                        .insert(configured_device.device_key.clone(), local);
                                }
                                Ok(()) => {}
                                Err(_) => eprintln!(
                                    "Could not read the local auth key for {}; continuing cloud recovery",
                                    configured_device.device_key,
                                ),
                            }
                        }
                    }
                    device.device_key.clone_from(&configured_device.device_key);
                    let product_key_was_corrected =
                        device.product_key != configured_device.product_key;
                    // Upstream resolves product TSL on every cloud startup.
                    // Refresh it when cloud recovery restores account access;
                    // a cache from a stale product key must never be reused.
                    let live_tsl = client.get_product_tsl_catalog(&device).await.ok();
                    let cached_tsl = (!product_key_was_corrected)
                        .then(|| self.tsl_by_device.get(&device.device_key).cloned())
                        .flatten();
                    resolved_tsl.insert(
                        device.device_key.clone(),
                        select_control_tsl_catalog(live_tsl, cached_tsl),
                    );
                    resolved.push(device);
                }
            }
            if resolved.is_empty() {
                return Err(PecronError::DeviceNotFound(
                    "cloud recovery resolved no configured account devices".into(),
                ));
            }
            Ok::<_, PecronError>((resolved, resolved_tsl, local_configs, status))
        };
        let probe_result = if let Some(shutdown) = shutdown.as_mut() {
            if *shutdown.borrow() {
                return false;
            }
            tokio::select! {
                biased;
                _ = shutdown.changed() => return false,
                result = probe => result,
            }
        } else {
            probe.await
        };
        self.login_preference = login_preference;
        let (resolved, resolved_tsl_by_device, mut local_configs, status) = match probe_result {
            Ok(resolved) => resolved,
            Err(error) => {
                eprintln!("Cloud recovery probe failed: {error}");
                return false;
            }
        };
        // Disable managed writes for the cloud-bound devices being recovered.
        // Each removal takes the same device lease held from catalog lookup
        // through the routed write, so no stale rule can write after its
        // catalog has been invalidated. Local-only and unrelated devices keep
        // their catalogs throughout this handoff.
        let mut effective_selection = self.selected.clone();
        for (device, _, _) in &mut effective_selection {
            if let Some(wire) = resolved
                .iter()
                .find(|wire| wire.device_key.eq_ignore_ascii_case(&device.device_key))
            {
                device.product_key.clone_from(&wire.product_key);
            }
        }
        let resolved_rule_tsl =
            managed_rule_control_tsl(&effective_selection, &resolved_tsl_by_device);
        for (device, _, account_bound) in &self.selected {
            let was_or_is_cloud_bound = *account_bound
                || resolved
                    .iter()
                    .any(|resolved| resolved.device_key.eq_ignore_ascii_case(&device.device_key));
            if was_or_is_cloud_bound {
                self.control_catalog.remove_device(&device.device_key).await;
            }
        }
        #[cfg(feature = "cloud-mqtt")]
        for device in &resolved {
            let configured = self
                .selected
                .iter()
                .find(|(selected, _, _)| {
                    selected.device_key.eq_ignore_ascii_case(&device.device_key)
                })
                .and_then(|(_, configured, _)| configured.as_ref());
            let properties = resolved_tsl_by_device
                .get(&device.device_key)
                .map(Vec::as_slice)
                .unwrap_or_default();
            let mappings = match control_datapoints_for_tsl(
                properties,
                configured
                    .and_then(|configured| configured.controls_for_product(&device.product_key)),
            ) {
                Ok(mappings) => mappings,
                Err(error) => {
                    eprintln!("Cloud recovery control TSL could not be mapped safely: {error}");
                    HashMap::new()
                }
            };
            self.mqtt_control_session
                .replace_device_datapoints(&device.device_key, mappings)
                .await;
        }
        self.tsl_by_device = resolved_tsl_by_device;

        let client = Arc::new(tokio::sync::Mutex::new(client));
        // Commit only after the full login and device-resolution probe has
        // succeeded. Later MQTT or source setup failures are best-effort and
        // must not return a healthy account to offline fallback.
        self.recovered_client = Some(client.clone());
        self.recovery_state.recovered();
        self.rest_control_session
            .replace(Some(client.clone()), resolved.clone())
            .await;
        for device in &resolved {
            self.cloud_availability
                .record_rest_status(&device.device_key, status.online(device))
                .await;
        }

        #[cfg(feature = "cloud-mqtt")]
        let mqtt = if mode_uses_cloud(self.mode)
            && self.mode != TransportMode::RestOnly
            && !resolved.is_empty()
        {
            #[cfg(test)]
            let mqtt_connector = self.test_mqtt_connector.clone();
            #[cfg(not(test))]
            let mqtt_connector = None;
            match start_mqtt_runtime(
                &client,
                &resolved,
                &self.tsl_by_device,
                self.cache.clone(),
                mqtt_connector,
                self.broker_rejection_delay,
            )
            .await
            {
                Ok(runtime) => Some(runtime),
                Err(error) => {
                    eprintln!("Cloud recovery MQTT setup failed: {error}");
                    None
                }
            }
        } else {
            None
        };
        #[cfg(feature = "cloud-mqtt")]
        self.mqtt_control_session
            .replace(mqtt.as_ref().map(|runtime| runtime.handle.clone()))
            .await;

        for device in &resolved {
            let mut sources: Vec<Arc<dyn StatusSource>> = Vec::new();
            if mode_uses_rest(self.mode) {
                sources.push(Arc::new(CloudRestStatusSource::new(
                    client.clone(),
                    device.clone(),
                    crate::CloudRetryPolicy::default(),
                )));
            }
            #[cfg(feature = "cloud-mqtt")]
            if let Some(runtime) = mqtt.as_ref() {
                if mode_uses_mqtt(self.mode) {
                    sources.push(Arc::new(crate::CloudMqttStatusSource::new(
                        &self.cache,
                        runtime.handle.clone(),
                    )));
                }
            }
            let properties = self
                .tsl_by_device
                .get(&device.device_key)
                .cloned()
                .unwrap_or_default();
            if let Err(error) = monitor
                .attach_recovered_cloud(&device.device_key, properties.clone(), sources)
                .await
            {
                eprintln!("Cloud recovery source setup failed: {error}");
            }
            if let Some((local, monitored)) = local_configs.remove(&device.device_key).zip(
                monitor
                    .devices()
                    .iter()
                    .find(|entry| entry.device.device_key == device.device_key),
            ) {
                let repair = self.recover_local_sources(monitored, &local, device, &properties);
                let result = if let Some(shutdown) = shutdown.as_mut() {
                    tokio::select! {
                        biased;
                        _ = shutdown.wait_for(|stop| *stop) => Ok(()),
                        result = repair => result,
                    }
                } else {
                    repair.await
                };
                if let Err(error) = result {
                    eprintln!("Local source setup after cloud recovery failed: {error}");
                }
            }
        }
        #[cfg(feature = "cloud-mqtt")]
        {
            self.mqtt_runtime = mqtt;
        }
        // Publish each refreshed eligibility catalog only after that device's
        // REST/MQTT routes and sources have been installed. Keep unrelated
        // and local-only catalogs intact.
        for device in &resolved {
            let is_selected_device = self.selected.iter().any(|(selected, _, _)| {
                selected.device_key.eq_ignore_ascii_case(&device.device_key)
            });
            if !is_selected_device {
                continue;
            }
            if let Some((_, properties)) = resolved_rule_tsl
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(&device.device_key))
            {
                self.control_catalog
                    .replace_device(&device.device_key, properties.clone())
                    .await;
            }
        }
        self.token_renewal = Some(CliCloudRenewal::start(
            client,
            self.email.clone(),
            self.password.clone(),
            cli_renewal_devices(&self.selected, &resolved, &self.tsl_by_device),
            CliRenewalTargets {
                mode: self.mode,
                monitor: monitor.clone(),
                control_catalog: self.control_catalog.clone(),
                rest_session: self.rest_control_session.clone(),
                availability: self.cloud_availability.clone(),
                mqtt_cache: self.cache.clone(),
                #[cfg(feature = "cloud-mqtt")]
                mqtt_handle: self.mqtt_runtime.as_ref().map(|mqtt| mqtt.handle.clone()),
                #[cfg(feature = "cloud-mqtt")]
                mqtt_session: self.mqtt_control_session.clone(),
            },
            None,
        ));
        eprintln!("Cloud recovered; cloud status sources restored");
        true
    }

    async fn stop(&mut self) {
        if let Some(renewal) = self.token_renewal.take() {
            renewal.stop().await;
        }
        self.rest_control_session.replace(None, Vec::new()).await;
        #[cfg(feature = "cloud-mqtt")]
        self.mqtt_control_session.replace(None).await;
        #[cfg(feature = "cloud-mqtt")]
        if let Some(runtime) = self.mqtt_runtime.take() {
            runtime.stop().await;
        }
    }

    fn new_cloud_client(&self) -> Result<CloudClient> {
        #[cfg(test)]
        if let Some(endpoint) = self.test_endpoint.clone() {
            return Ok(CloudClient::with_test_endpoint(self.region, endpoint));
        }
        CloudClient::new(self.region)
    }
}

#[cfg(feature = "cloud-mqtt")]
fn mqtt_broker_rejection_delay(config: Option<&AppConfig>) -> Duration {
    Duration::from_secs(
        config.map_or(crate::config::DEFAULT_MQTT_RECONNECT_INTERVAL, |config| {
            config.mqtt_reconnect_interval
        }),
    )
}

#[cfg(feature = "cloud-mqtt")]
async fn start_mqtt_runtime(
    client: &Arc<tokio::sync::Mutex<CloudClient>>,
    devices: &[Device],
    tsl_by_device: &HashMap<String, Vec<TslProperty>>,
    cache: Arc<MqttStatusCache>,
    connector: Option<Arc<dyn crate::MqttConnector>>,
    broker_rejection_delay: Duration,
) -> Result<CliMqttRuntime> {
    let (region, tokens) = {
        let client = client.lock().await;
        let tokens = client
            .tokens()
            .cloned()
            .ok_or_else(|| PecronError::Authentication {
                message: "cloud MQTT requires an authenticated account".into(),
                code: None,
            })?;
        (client.region(), tokens)
    };
    start_mqtt_runtime_for_account(
        region,
        tokens,
        devices,
        tsl_by_device,
        cache,
        connector,
        broker_rejection_delay,
    )
    .await
}

#[cfg(feature = "cloud-mqtt")]
async fn start_mqtt_runtime_for_account(
    region: Region,
    tokens: CloudTokens,
    devices: &[Device],
    tsl_by_device: &HashMap<String, Vec<TslProperty>>,
    cache: Arc<MqttStatusCache>,
    connector: Option<Arc<dyn crate::MqttConnector>>,
    broker_rejection_delay: Duration,
) -> Result<CliMqttRuntime> {
    let mut config = CloudMqttConfig::from_tokens(region, &tokens, devices)?;
    config.set_broker_rejection_delay(broker_rejection_delay);
    // The TSL map also carries offline-only configured devices for local
    // transports. Attach metadata only for devices this MQTT session subscribes.
    for device in devices {
        if let Some(properties) = tsl_by_device.get(&device.device_key) {
            config.set_device_tsl(&device.device_key, properties.clone())?;
        }
    }
    let (session, handle) = if let Some(connector) = connector {
        CloudMqttSession::with_connector(config, connector)
    } else {
        CloudMqttSession::new(config)
    };
    cache.bind_cloud_mqtt_session(&handle);
    let events = handle.subscribe_with_arrival();
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let (guidance_sender, guidance) = tokio::sync::mpsc::unbounded_channel();
    let event_cache = cache;
    let event_shutdown = receiver.clone();
    let event_task = tokio::spawn(async move {
        event_cache
            .run_cloud_mqtt_arrivals(events, event_shutdown, guidance_sender)
            .await;
    });
    let task = tokio::spawn(session.run(receiver));
    Ok(CliMqttRuntime {
        shutdown,
        task,
        event_task,
        guidance: Some(guidance),
        guidance_logger: None,
        handle,
    })
}

async fn run_monitor(cli: &Cli, watch_mode: bool) -> Result<()> {
    run_monitor_mode(cli, watch_mode, true, false, None, true, true)
        .await
        .map(|_| ())
}

#[cfg(feature = "tui")]
enum TuiSetupOutcome {
    Saved,
    Cancelled,
}

#[cfg(feature = "tui")]
fn tui_setup_required(force_setup: bool, has_configured_devices: bool) -> bool {
    force_setup || !has_configured_devices
}

#[cfg(feature = "tui")]
fn continue_to_dashboard_after_setup(
    outcome: TuiSetupOutcome,
    has_configured_devices: bool,
) -> bool {
    matches!(outcome, TuiSetupOutcome::Saved) || has_configured_devices
}

#[cfg(feature = "tui")]
async fn run_tui_setup(cli: &Cli) -> Result<TuiSetupOutcome> {
    let existing = load_config_optional(cli)?.unwrap_or_default();
    let mut email = cli
        .email
        .clone()
        .or_else(|| existing.email.clone())
        .unwrap_or_default();
    let mut password = cli
        .password
        .as_ref()
        .filter(|password| !password.0.is_empty())
        .map(|password| crate::SecretString::new(password.0.clone()))
        .or_else(|| existing.password.clone());
    let mut region = resolved_region(cli, Some(&existing));

    loop {
        let Some(credentials) = crate::tui::run_setup_credentials(
            email.clone(),
            password.clone(),
            region,
            cli.region.is_none(),
        )
        .await?
        else {
            return Ok(TuiSetupOutcome::Cancelled);
        };
        email = credentials.email.clone();
        password = Some(credentials.password.clone());
        region = credentials.region;

        let account_result = crate::tui::with_setup_progress(
            "Signing in and loading account-bound devices",
            async {
                let client =
                    login_setup_account(region, &credentials.email, &credentials.password).await?;
                let devices = setup_account_devices(&client, true).await?;
                Ok::<_, PecronError>((client, devices))
            },
        )
        .await;
        let (client, mut account_devices) = match account_result {
            Ok(account) => account,
            Err(_) => {
                if !crate::tui::show_setup_message(
                    "Could not connect to the account",
                    "Sign-in or device discovery failed. Check the region, credentials, and connection, then retry.",
                    "retry",
                )
                .await?
                {
                    return Ok(TuiSetupOutcome::Cancelled);
                }
                continue;
            }
        };
        let Some((mut selected_device_keys, manual)) =
            crate::tui::run_setup_device_selection(account_devices.clone()).await?
        else {
            return Ok(TuiSetupOutcome::Cancelled);
        };
        if manual {
            let Some(enrolled) =
                enroll_manual_devices(&client, &mut TerminalManualDeviceSetup).await?
            else {
                return Ok(TuiSetupOutcome::Cancelled);
            };
            add_verified_setup_devices(&mut account_devices, &mut selected_device_keys, enrolled);
        }
        if selected_device_keys.is_empty() {
            if !crate::tui::show_setup_message(
                "No verified Pecron devices selected",
                "Select an account device or enter a device key to verify.",
                "try again",
            )
            .await?
            {
                return Ok(TuiSetupOutcome::Cancelled);
            }
            continue;
        }
        let transport = resolved_mode(cli, Some(&existing));
        let min_poll_interval = if matches!(
            transport,
            TransportMode::Automatic | TransportMode::CloudOnly | TransportMode::RestOnly
        ) {
            crate::MIN_CLOUD_POLL_INTERVAL.as_secs()
        } else {
            1
        };
        let Some(poll_interval) =
            crate::tui::run_setup_poll_interval(existing.poll_interval, min_poll_interval, 86_400)
                .await?
        else {
            return Ok(TuiSetupOutcome::Cancelled);
        };
        let mut prepared_settings = existing.clone();
        loop {
            match configure_setup_integrations(
                &mut prepared_settings,
                &mut TerminalIntegrationSetup,
            )
            .await
            {
                Ok(true) => break,
                Ok(false) => return Ok(TuiSetupOutcome::Cancelled),
                Err(error) => {
                    if !crate::tui::show_setup_message(
                        "Optional setup settings are invalid",
                        &error.to_string(),
                        "retry",
                    )
                    .await?
                    {
                        return Ok(TuiSetupOutcome::Cancelled);
                    }
                }
            }
        }
        let setup_options = SetupConfigOptions {
            email: credentials.email.clone(),
            password: credentials.password.clone(),
            region,
            account_devices: &account_devices,
            selected_device_keys: &selected_device_keys,
            // Persist only the cadence explicitly accepted in the setup
            // screen. A TUI refresh override remains runtime-only.
            poll_interval: Some(poll_interval),
            low_battery_threshold: None,
            transport,
            allow_auth_key_regeneration: false,
        };
        let config_result = crate::tui::with_setup_progress(
            "Fetching device metadata and local access keys",
            prepare_setup_config(&client, prepared_settings, setup_options),
        )
        .await;
        let mut config = match config_result {
            Ok(config) => config,
            Err(_) => {
                if !crate::tui::show_setup_message(
                    "Device setup failed",
                    "Device metadata or local access keys could not be prepared. No configuration was saved.",
                    "retry",
                )
                .await?
                {
                    return Ok(TuiSetupOutcome::Cancelled);
                }
                continue;
            }
        };
        if config
            .devices
            .iter()
            .any(|device| device.local_auth_key().is_none())
        {
            let regenerate =
                crate::tui::choose_setup_key_regeneration(mode_uses_cloud(config.transport))
                    .await?;
            let Some(regenerate) = regenerate else {
                return Ok(TuiSetupOutcome::Cancelled);
            };
            if regenerate {
                crate::tui::with_setup_progress(
                    "Trying the explicitly approved auth-key regeneration fallback",
                    async {
                        retry_missing_setup_keys(&client, &mut config, &account_devices).await;
                        Ok::<(), PecronError>(())
                    },
                )
                .await?;
            }
        }
        let missing = match check_setup_local_keys(&config) {
            Ok(missing) => missing,
            Err(error) => {
                if !crate::tui::show_setup_message(
                    "Local setup incomplete",
                    &error.to_string(),
                    "retry",
                )
                .await?
                {
                    return Ok(TuiSetupOutcome::Cancelled);
                }
                continue;
            }
        };
        if !configure_tui_local_transports(&mut config, cli.no_ble, &mut TerminalLocalSetup).await?
        {
            return Ok(TuiSetupOutcome::Cancelled);
        }
        let store = match crate::tui::with_setup_progress(
            "Saving the configuration with owner-only file permissions",
            async { save_setup_config(cli, &config) },
        )
        .await
        {
            Ok(store) => store,
            Err(_) => {
                if !crate::tui::show_setup_message(
                    "Could not save configuration",
                    "The configuration could not be saved securely. Check the config directory and retry.",
                    "retry",
                )
                .await?
                {
                    return Ok(TuiSetupOutcome::Cancelled);
                }
                continue;
            }
        };
        let local_note = if missing > 0 {
            format!(" Local access is unavailable for {missing} device(s) without a key.")
        } else {
            String::new()
        };
        let _ = crate::tui::show_setup_message(
            "Setup complete",
            &format!(
                "Saved {} device(s) to {}.{local_note} The live dashboard will start next.",
                config.devices.len(),
                store.path().display()
            ),
            "continue",
        )
        .await?;
        return Ok(TuiSetupOutcome::Saved);
    }
}

enum MonitorRunOutcome {
    Complete(Option<MonitorSnapshot>),
    Raw(Value),
    #[cfg(feature = "tui")]
    Reconfigure,
}

async fn run_raw_collection(cli: &Cli, rest_envelope: bool) -> Result<Option<Value>> {
    if rest_envelope {
        let config = load_config_optional(cli)?;
        if !mode_uses_rest(resolved_mode(cli, config.as_ref())) {
            return Err(PecronError::InvalidInput(
                "the REST envelope requires a mode that permits cloud REST".into(),
            ));
        }
        let cloud = connect(cli).await?;
        let devices = filter_devices(cloud.get_devices().await?, cli.device.as_deref())?;
        let mut records = Map::new();
        for device in devices {
            let raw = safe_raw_output(&cloud.get_device_business_attributes_raw(&device).await?);
            records.insert(
                crate::config::device_selection_id(&device),
                json!({
                    "product_key": device.product_key,
                    "device_key": device.device_key,
                    "device_name": device.device_name,
                    "source": crate::TransportKind::CloudRest,
                    "raw": raw
                }),
            );
        }
        return Ok(Some(Value::Object(records)));
    }
    match run_monitor_mode(cli, false, false, false, None, false, false).await? {
        MonitorRunOutcome::Raw(data) => Ok(Some(data)),
        MonitorRunOutcome::Complete(None) => Ok(None),
        _ => Err(PecronError::InvalidResponse(
            "raw collection did not return raw telemetry".into(),
        )),
    }
}

fn raw_monitor_records(
    snapshot: &MonitorSnapshot,
    selected: &[(Device, Option<ConfigDevice>, bool)],
) -> Result<Value> {
    let mut records = Map::new();
    for status in &snapshot.devices {
        let Some(telemetry) = status
            .telemetry
            .as_ref()
            .filter(|telemetry| !telemetry.raw.is_empty())
        else {
            continue;
        };
        let (device, _, _) = selected
            .iter()
            .find(|(device, _, _)| device.device_key == status.device_key)
            .ok_or_else(|| {
                PecronError::InvalidResponse("raw status identity was not selected".into())
            })?;
        let inspection = crate::diagnostics::inspect_telemetry(&device.device_key, telemetry);
        records.insert(
            crate::config::device_selection_id(device),
            json!({
                "product_key": device.product_key,
                "device_key": device.device_key,
                "device_name": status.device_name,
                "source": status.source,
                "quality": status.quality,
                "known_fields": inspection.known_fields,
                "unknown_fields": inspection.unknown_fields,
                "raw": inspection.raw
            }),
        );
    }
    Ok(Value::Object(records))
}

#[cfg(feature = "tui")]
async fn run_tui_command(cli: &Cli, force_setup: bool, refresh_seconds: Option<u64>) -> Result<()> {
    let mut setup_requested = force_setup;
    loop {
        let config = load_config_optional(cli)?;
        let has_configured_devices = config
            .as_ref()
            .is_some_and(|config| !config.devices.is_empty());
        if tui_setup_required(setup_requested, has_configured_devices) {
            let outcome = tokio::select! {
                biased;
                _ = wait_for_cli_interrupt() => return Ok(()),
                outcome = run_tui_setup(cli) => outcome?,
            };
            if !continue_to_dashboard_after_setup(outcome, has_configured_devices) {
                return Ok(());
            }
        }
        match run_monitor_mode(cli, true, false, true, refresh_seconds, true, true).await? {
            MonitorRunOutcome::Complete(_) => return Ok(()),
            MonitorRunOutcome::Raw(_) => unreachable!("TUI cannot request raw collection"),
            #[cfg(feature = "tui")]
            MonitorRunOutcome::Reconfigure => setup_requested = true,
        }
    }
}

async fn run_monitor_mode(
    cli: &Cli,
    watch_mode: bool,
    emit_output: bool,
    tui_mode: bool,
    refresh_seconds: Option<u64>,
    allow_high_frequency_warmup: bool,
    allow_rule_runtime: bool,
) -> Result<MonitorRunOutcome> {
    #[cfg(test)]
    let test_shutdown = cli.test_monitor_shutdown.clone().or_else(|| {
        cli.test_monitor_hooks
            .as_ref()
            .map(|hooks| hooks.shutdown.clone())
    });
    #[cfg(not(test))]
    let test_shutdown = None;
    let mut interrupt = MonitorInterrupt::start(test_shutdown);
    #[cfg(not(feature = "cloud-mqtt"))]
    let _ = allow_high_frequency_warmup;
    let config = load_config_optional(cli)?;
    let ha_config = home_assistant::monitoring_config(
        config.as_ref(),
        cli.homeassistant,
        watch_mode || tui_mode,
    );
    let mode = resolved_mode(cli, config.as_ref());
    let poll_seconds = refresh_seconds
        .or_else(|| config.as_ref().map(|config| config.poll_interval))
        .unwrap_or_else(|| crate::DEFAULT_CLOUD_POLL_INTERVAL.as_secs());
    if watch_mode || tui_mode {
        validate_monitor_poll_interval(mode, poll_seconds, |message| {
            eprintln!("Warning: {message}");
        })?;
    }
    let credentials_available = has_cloud_credentials(cli, config.as_ref());
    let must_connect =
        mode_uses_cloud(mode) && (mode != TransportMode::Automatic || credentials_available);
    let mut recovery_credentials: Option<(String, crate::SecretString)> = None;
    let mut login_preference = crate::CloudLoginPreference::default();
    let mut renewal_credentials = None;
    let mut cloud = None;
    let mut account_status = crate::AccountDeviceSnapshot::default();
    let mut selected = monitor_device_selection(config.as_ref(), None);
    if must_connect {
        let Some(connection) =
            while_monitor_running(&mut interrupt.receiver, connect_with_credentials(cli)).await
        else {
            return Ok(MonitorRunOutcome::Complete(None));
        };
        match connection {
            Ok((client, email, password)) => {
                login_preference = client.login_preference();
                let configured = config.as_ref().filter(|config| !config.devices.is_empty());
                let lookup = async {
                    if let Some(configured) = configured {
                        let candidates: Vec<_> = configured
                            .devices
                            .iter()
                            .map(config_device_as_device)
                            .collect();
                        client
                            .resolve_configured_device_bindings_with_status(&candidates)
                            .await
                            .map(|(resolved, status)| {
                                let selected = configured
                                    .devices
                                    .iter()
                                    .zip(candidates)
                                    .zip(resolved)
                                    .map(|((configured, candidate), mut resolved)| {
                                        if let Some(device) = resolved.as_mut() {
                                            device.device_key.clone_from(&configured.device_key);
                                        }
                                        let account_bound = resolved.is_some();
                                        (
                                            resolved.unwrap_or(candidate),
                                            Some(configured.clone()),
                                            account_bound,
                                        )
                                    })
                                    .collect::<Vec<_>>();
                                (selected, status)
                            })
                    } else {
                        client
                            .get_managed_account_devices()
                            .await
                            .map(|(mut devices, status)| {
                                for device in &mut devices {
                                    device.fill_missing_account_label("");
                                }
                                (monitor_device_selection(None, Some(&devices)), status)
                            })
                    }
                };
                let Some(devices_result) =
                    while_monitor_running(&mut interrupt.receiver, lookup).await
                else {
                    return Ok(MonitorRunOutcome::Complete(None));
                };
                let client = Arc::new(tokio::sync::Mutex::new(client));
                match devices_result {
                    Ok((devices, status)) if !devices.is_empty() => {
                        let devices = device_matches(
                            devices,
                            cli.device.as_deref(),
                            |(device, configured, _), needle| {
                                device_match(Some(device), configured.as_ref(), needle)
                            },
                        )?;
                        let has_selected_bound_device = configured.is_none()
                            || devices.iter().any(|(_, _, account_bound)| *account_bound);
                        if !has_selected_bound_device
                            && mode == TransportMode::Automatic
                            && config_can_run_offline(
                                config.as_ref(),
                                cli.device.as_deref(),
                                cli.no_ble,
                            )
                        {
                            eprintln!(
                                "Cloud account devices did not resolve the selected cached devices; continuing with local transports"
                            );
                            recovery_credentials = Some((email, password));
                        } else if !has_selected_bound_device {
                            return Err(PecronError::DeviceNotFound(
                                "no selected configured devices are bound to this Pecron account"
                                    .into(),
                            ));
                        } else {
                            selected = devices;
                            account_status = status;
                            if watch_mode || tui_mode {
                                renewal_credentials = Some((email, password));
                            }
                            cloud = Some(client);
                        }
                    }
                    Ok(_)
                        if mode == TransportMode::Automatic
                            && config_can_run_offline(
                                config.as_ref(),
                                cli.device.as_deref(),
                                cli.no_ble,
                            ) =>
                    {
                        eprintln!(
                            "Cloud device lookup returned no devices; continuing with cached local transports"
                        );
                        recovery_credentials = Some((email, password));
                    }
                    Ok(_) => {
                        return Err(PecronError::DeviceNotFound(
                            "the account has no bound Pecron devices".into(),
                        ));
                    }
                    Err(error)
                        if mode == TransportMode::Automatic
                            && config_can_run_offline(
                                config.as_ref(),
                                cli.device.as_deref(),
                                cli.no_ble,
                            ) =>
                    {
                        eprintln!(
                            "Cloud device lookup failed ({error}); continuing with cached local transports"
                        );
                        recovery_credentials = Some((email, password));
                    }
                    Err(error) => return Err(error),
                }
            }
            Err(error)
                if mode == TransportMode::Automatic
                    && config_can_run_offline(
                        config.as_ref(),
                        cli.device.as_deref(),
                        cli.no_ble,
                    ) =>
            {
                eprintln!("Cloud login failed ({error}); continuing with cached local transports");
                // `connect_with_credentials` prompts/loads the secret as one
                // operation. A retry needs the same credentials, so obtain
                // them again only after the failure has been classified.
                let (email, password) = match credentials_for_retry(cli, config.as_ref()) {
                    Ok(credentials) => credentials,
                    Err(_) => return Err(error),
                };
                recovery_credentials = Some((email, password));
            }
            Err(error) => return Err(error),
        }
    }
    if let Some(filter) = cli
        .device
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        selected = device_matches(selected, Some(filter), |(device, configured, _), needle| {
            device_match(Some(device), configured.as_ref(), needle)
        })?;
        if selected.is_empty() {
            return Err(PecronError::DeviceNotFound(format!(
                "no configured or bound device matches {filter:?}"
            )));
        }
    }
    if cloud.is_some() {
        let skipped = finalize_cloud_startup_devices(&mut selected, mode, cli.no_ble)?;
        if !skipped.is_empty() {
            eprintln!(
                "Skipping configured devices that are not bound to this account and have no usable local transport: {}",
                skipped.join(", ")
            );
        }
    }
    if selected.is_empty() {
        return Err(PecronError::InvalidInput(
            "no devices are available; run `pecron setup` or select an account device".into(),
        ));
    }
    if while_monitor_running(
        &mut interrupt.receiver,
        fetch_monitor_local_auth_keys(&mut selected, mode, cli.no_ble, cloud.as_deref()),
    )
    .await
    .is_none()
    {
        return Ok(MonitorRunOutcome::Complete(None));
    }
    let Some(device_tsl_by_key) = while_monitor_running(
        &mut interrupt.receiver,
        monitor_tsl_by_device(&selected, cloud.as_ref()),
    )
    .await
    else {
        return Ok(MonitorRunOutcome::Complete(None));
    };
    let rule_control_catalog =
        ManagedControlCatalog::new(managed_rule_control_tsl(&selected, &device_tsl_by_key));

    let pending_restore = config
        .as_ref()
        .filter(|_| watch_mode || tui_mode)
        .map(|config| {
            crate::restore::ManagedOutputRestore::configured(
                &config.restore_outputs,
                selected
                    .iter()
                    .map(|(device, _, _)| device.device_key.clone()),
            )
        })
        .transpose()?
        .flatten();
    let mqtt_cache = MqttStatusCache::default();
    #[cfg(feature = "cloud-mqtt")]
    let mqtt_cache = match &pending_restore {
        Some(restore) => mqtt_cache.with_output_restore(restore.events()),
        None => mqtt_cache,
    };
    let mqtt_cache = Arc::new(mqtt_cache);
    #[cfg(all(test, feature = "cloud-mqtt"))]
    if let Some(hooks) = cli.test_monitor_hooks.as_ref() {
        *hooks.mqtt_cache_observer.lock().await = Some(mqtt_cache.clone());
    }
    let cloud_availability = mqtt_cache.cloud_availability();
    let policy_poll_seconds = monitor_policy_poll_seconds(poll_seconds, mode, watch_mode, tui_mode);
    cloud_availability.set_poll_interval(poll_seconds).await;
    let guidance_target = if tui_mode && refresh_seconds.is_some() {
        PollIntervalGuidanceTarget::TuiRefreshOverride
    } else {
        PollIntervalGuidanceTarget::ConfigFile
    };
    cloud_availability
        .set_poll_interval_guidance_target(guidance_target)
        .await;
    #[allow(unused_mut)]
    let mut transport_policy =
        TransportPolicy::new(mode, Duration::from_secs(policy_poll_seconds))?;
    #[allow(unused_mut)]
    let mut monitor_policy = MonitorPolicy::new(Duration::from_secs(policy_poll_seconds), mode)?;
    #[cfg(test)]
    if let Some(hooks) = cli.test_monitor_hooks.as_ref() {
        // The production cloud quota floor is still validated above; only
        // the unit-test monitor's cycle delay is shortened.
        transport_policy.poll_interval = hooks.poll_interval;
        monitor_policy.poll_interval = hooks.poll_interval;
    }
    #[cfg(test)]
    if let Some(timeout) = cli.test_collection_window {
        monitor_policy = monitor_policy.with_collection_window(timeout, Duration::from_secs(1))?;
    }
    for (device, _, account_bound) in &selected {
        if *account_bound {
            cloud_availability
                .record_rest_status(&device.device_key, account_status.online(device))
                .await;
        }
    }

    if matches!(
        mode,
        TransportMode::WifiOnly | TransportMode::BleOnly | TransportMode::MqttOnly
    ) && cloud.is_none()
        && mode == TransportMode::MqttOnly
    {
        return Err(PecronError::InvalidInput(
            "MQTT mode requires cloud credentials".into(),
        ));
    }

    #[cfg(feature = "cloud-mqtt")]
    let cloud_devices = selected
        .iter()
        .filter(|(_, _, account_bound)| *account_bound)
        .map(|(device, _, _)| device.clone())
        .collect::<Vec<_>>();

    #[cfg(feature = "cloud-mqtt")]
    let mut mqtt =
        if mode_uses_cloud(mode) && mode != TransportMode::RestOnly && !cloud_devices.is_empty() {
            if let Some(client) = &cloud {
                #[cfg(test)]
                let connector = cli.test_startup_mqtt_connector.clone();
                #[cfg(not(test))]
                let connector = None;
                Some(
                    start_mqtt_runtime(
                        client,
                        &cloud_devices,
                        &device_tsl_by_key,
                        mqtt_cache.clone(),
                        connector,
                        mqtt_broker_rejection_delay(config.as_ref()),
                    )
                    .await?,
                )
            } else {
                None
            }
        } else {
            None
        };
    #[cfg(not(feature = "cloud-mqtt"))]
    let mqtt: Option<()> = None;

    if mode == TransportMode::MqttOnly && mqtt.is_none() {
        return Err(PecronError::InvalidInput(
            "MQTT mode is unavailable; rebuild with cloud-mqtt and configure an account".into(),
        ));
    }

    #[cfg(feature = "cloud-mqtt")]
    let mqtt_control_session = {
        #[cfg(test)]
        if let Some(hooks) = cli.test_monitor_hooks.as_ref() {
            hooks.mqtt_control_session.clone()
        } else {
            managed_rule_mqtt_session(mqtt.as_ref().map(|runtime| runtime.handle.clone()))
        }
        #[cfg(not(test))]
        {
            managed_rule_mqtt_session(mqtt.as_ref().map(|runtime| runtime.handle.clone()))
        }
    };
    #[cfg(feature = "cloud-mqtt")]
    let managed_mqtt_cursor = mqtt.as_ref().map(|_| mqtt_cache.subscribe_ordered());
    #[cfg(not(feature = "cloud-mqtt"))]
    let mqtt_control_session = managed_rule_mqtt_session(None);
    let rest_control_session = {
        #[cfg(test)]
        if let Some(hooks) = cli.test_monitor_hooks.as_ref() {
            hooks.rest_control_session.clone()
        } else {
            CloudRestControlSession::new(
                cloud.clone(),
                selected
                    .iter()
                    .filter(|(_, _, account_bound)| *account_bound)
                    .map(|(device, _, _)| device.clone())
                    .collect(),
            )
        }
        #[cfg(not(test))]
        {
            CloudRestControlSession::new(
                cloud.clone(),
                selected
                    .iter()
                    .filter(|(_, _, account_bound)| *account_bound)
                    .map(|(device, _, _)| device.clone())
                    .collect(),
            )
        }
    };
    let wifi_sessions = if mode_uses_wifi(mode) {
        selected
            .iter()
            .filter_map(|(device, configured, _)| {
                configured.as_ref().and_then(|configured| {
                    configured
                        .auth_key
                        .as_ref()
                        .filter(|key| !key.is_empty())
                        .map(|_| {
                            (
                                device.device_key.clone(),
                                WifiSessionCoordinator::new(configured.lan_ip),
                            )
                        })
                })
            })
            .collect::<HashMap<_, _>>()
    } else {
        HashMap::new()
    };
    let rule_config = config
        .as_ref()
        .filter(|config| allow_rule_runtime && !config.rules.is_empty());
    let mut rule_runtime = None;
    let mut ready_restore = None;

    let lan_address_persister: Option<Arc<dyn LanAddressPersister>> =
        if config.is_some() && !matches!(cli.command, Some(Command::Raw { .. })) {
            config_store(cli)
                .ok()
                .map(|store| Arc::new(store) as Arc<dyn LanAddressPersister>)
        } else {
            None
        };
    let mut monitor_devices = Vec::with_capacity(selected.len());
    #[cfg(feature = "ble")]
    let mut ble_sessions = HashMap::new();
    let mut warmup_targets = Vec::new();
    for (device, configured, account_bound) in &selected {
        if !account_bound {
            continue;
        }
        let model = configured
            .as_ref()
            .and_then(|configured| {
                configured
                    .model
                    .as_ref()
                    .or(configured.product_name.as_ref())
            })
            .filter(|model| !model.is_empty())
            .cloned()
            .unwrap_or_else(|| device.product_name.clone());
        let online = cloud_availability
            .snapshot(&device.device_key)
            .await
            .and_then(|snapshot| snapshot.online);
        warmup_targets.push(HighFrequencyWarmupTarget {
            device: device.clone(),
            model,
            online,
        });
    }
    for (device, configured, account_bound) in &selected {
        let model = configured
            .as_ref()
            .and_then(|configured| {
                configured
                    .model
                    .as_ref()
                    .or(configured.product_name.as_ref())
            })
            .cloned()
            .filter(|model| !model.is_empty())
            .unwrap_or_else(|| device.product_name.clone());
        let status_tsl = crate::transport::selection::StatusTsl::new(
            device_tsl_by_key
                .get(&device.device_key)
                .cloned()
                .unwrap_or_default(),
        );
        let mut sources: Vec<Arc<dyn StatusSource>> = Vec::new();
        if mode_uses_wifi(mode) {
            if let Some(configured) = configured.as_ref() {
                sources.extend(build_cli_wifi_status_source(
                    configured,
                    &model,
                    &device.product_key,
                    status_tsl.clone(),
                    wifi_sessions
                        .get(&device.device_key)
                        .cloned()
                        .unwrap_or_default(),
                    lan_address_persister.clone(),
                )?);
            }
        }
        #[cfg(feature = "ble")]
        if mode_uses_ble(mode) && !cli.no_ble {
            if let Some(configured) = configured.as_ref() {
                if configured.uses_ble() {
                    if let Some(key) = configured.local_auth_key() {
                        let setup = crate::transport::ble::BleTransport::new(
                            key.expose_secret(),
                            configured.ble_address.clone(),
                            Some(device.device_key.clone()),
                        );
                        let Some(transport) =
                            while_monitor_running(&mut interrupt.receiver, setup).await
                        else {
                            #[cfg(feature = "cloud-mqtt")]
                            if let Some(mqtt) = mqtt.take() {
                                mqtt.stop().await;
                            }
                            return Ok(MonitorRunOutcome::Complete(None));
                        };
                        match transport {
                            Ok(transport) => {
                                let session =
                                    crate::transport::ble::BleDeviceSession::new(transport);
                                sources.push(Arc::new(crate::BleStatusSource::for_session(
                                    session.clone(),
                                    status_tsl.clone(),
                                )));
                                ble_sessions.insert(device.device_key.clone(), session);
                            }
                            Err(error) if mode == TransportMode::BleOnly => return Err(error),
                            Err(error) if cli.verbose > 0 => {
                                eprintln!("BLE source unavailable: {error}")
                            }
                            Err(_) => {}
                        }
                    }
                }
            }
        }
        #[cfg(not(feature = "ble"))]
        if mode_uses_ble(mode) && !cli.no_ble && mode == TransportMode::BleOnly {
            return Err(PecronError::InvalidInput(
                "BLE mode is unavailable; rebuild with the ble feature".into(),
            ));
        }
        #[cfg(feature = "cloud-mqtt")]
        if mode_uses_mqtt(mode) && *account_bound {
            if let Some(mqtt) = mqtt.as_ref() {
                // A monitor owns its own cursor on the shared MQTT cache.
                sources.push(Arc::new(crate::CloudMqttStatusSource::new(
                    &mqtt_cache,
                    mqtt.handle.clone(),
                )));
            }
        }
        if mode_uses_rest(mode) && *account_bound {
            if let Some(client) = &cloud {
                sources.push(Arc::new(CloudRestStatusSource::new(
                    client.clone(),
                    device.clone(),
                    crate::CloudRetryPolicy::default(),
                )));
            }
        }
        #[cfg(test)]
        if let Some(hooks) = cli.test_monitor_hooks.as_ref() {
            sources.retain(|source| {
                !matches!(
                    source.kind(),
                    crate::TransportKind::Wifi | crate::TransportKind::Ble
                )
            });
            sources.push(hooks.local_status_source.clone());
        }
        if sources.is_empty() {
            return Err(PecronError::InvalidInput(format!(
                "no usable source is configured for device {} in the selected mode",
                device.device_key
            )));
        }
        #[cfg(test)]
        let coordinator = if cli.test_monitor_hooks.is_some() {
            TransportCoordinator::new_for_test(transport_policy.clone(), model.clone(), sources)
        } else {
            TransportCoordinator::new(transport_policy.clone(), model.clone(), sources)
        };
        #[cfg(not(test))]
        let coordinator =
            TransportCoordinator::new(transport_policy.clone(), model.clone(), sources);
        let coordinator = Arc::new(
            coordinator?
                .with_status_tsl(status_tsl)
                .with_cloud_availability(cloud_availability.clone()),
        );
        monitor_devices.push(MonitorDevice::new(device.clone(), coordinator).with_model(model));
    }
    #[cfg(test)]
    let monitor = if cli.test_monitor_hooks.is_some() {
        Monitor::new_for_test(monitor_policy, monitor_devices)?
    } else {
        Monitor::new(monitor_policy, monitor_devices)?
    };
    #[cfg(not(test))]
    let monitor = Monitor::new(monitor_policy, monitor_devices)?;
    let mut recovery_executor = None;
    let monitor = if rule_config.is_some() || pending_restore.is_some() || ha_config.is_some() {
        let routes = build_cli_monitor_routes(
            #[cfg(feature = "ble")]
            &ble_sessions,
            (mode, rule_config.is_some() || pending_restore.is_some()),
            &selected,
            &device_tsl_by_key,
            &wifi_sessions,
            (&rest_control_session, &mqtt_control_session),
            rule_control_catalog.clone(),
        );
        let Some(routes) = while_monitor_running(&mut interrupt.receiver, routes).await else {
            #[cfg(feature = "cloud-mqtt")]
            if let Some(mqtt) = mqtt.take() {
                mqtt.stop().await;
            }
            return Ok(MonitorRunOutcome::Complete(None));
        };
        let (executor, rule_devices) = routes?;
        recovery_executor = Some(executor.clone());
        if let Some(config) = rule_config {
            rule_runtime = ManagedRuleRuntime::from_config(config, executor.clone(), rule_devices)?
                .map(|runtime| {
                    let runtime = runtime.with_control_catalog(rule_control_catalog.clone());
                    let runtime = device_tsl_by_key
                        .iter()
                        .fold(runtime, |runtime, (key, tsl)| {
                            runtime.with_device_tsl(key.clone(), tsl.clone())
                        });
                    #[cfg(feature = "cloud-mqtt")]
                    if let Some(cursor) = managed_mqtt_cursor {
                        return runtime.with_ordered_mqtt_cursor(cursor);
                    }
                    runtime
                });
        }
        if let Some(restore) = pending_restore {
            let monitor = monitor.with_output_restore(restore.events());
            ready_restore = Some((restore, executor));
            monitor
        } else {
            monitor
        }
    } else {
        monitor
    };
    #[cfg(feature = "cloud-mqtt")]
    let (warmup_renewal, warmup_lease) = if renewal_credentials.is_some() {
        let (renewal, lease) = crate::warmup::WarmupRenewal::coordinate();
        (Some(renewal), Some(lease))
    } else {
        (None, None)
    };
    #[cfg(not(feature = "cloud-mqtt"))]
    let warmup_renewal = None;
    let token_renewal =
        cloud
            .as_ref()
            .zip(renewal_credentials)
            .map(|(client, (email, password))| {
                let bound: Vec<_> = selected
                    .iter()
                    .filter(|(_, _, bound)| *bound)
                    .map(|(device, _, _)| device.clone())
                    .collect();
                CliCloudRenewal::start(
                    client.clone(),
                    email,
                    password,
                    cli_renewal_devices(&selected, &bound, &device_tsl_by_key),
                    CliRenewalTargets {
                        mode,
                        monitor: monitor.clone(),
                        control_catalog: rule_control_catalog.clone(),
                        rest_session: rest_control_session.clone(),
                        availability: cloud_availability.clone(),
                        mqtt_cache: mqtt_cache.clone(),
                        #[cfg(feature = "cloud-mqtt")]
                        mqtt_handle: mqtt.as_ref().map(|mqtt| mqtt.handle.clone()),
                        #[cfg(feature = "cloud-mqtt")]
                        mqtt_session: mqtt_control_session.clone(),
                    },
                    warmup_renewal,
                )
            });
    let cloud_recovery = recovery_credentials.map(|(email, password)| {
        #[allow(unused_mut)]
        let mut controller = CloudRecoveryController::new(CloudRecoveryInputs {
            region: resolved_region(cli, config.as_ref()),
            email,
            password,
            mode,
            selected: selected.clone(),
            tsl_by_device: device_tsl_by_key.clone(),
            rest_control_session,
            mqtt_control_session: mqtt_control_session.clone(),
            cache: mqtt_cache.clone(),
            cloud_availability: cloud_availability.clone(),
            recovery_cooldown: CloudRecoveryCooldown::new(Duration::from_secs(
                config
                    .as_ref()
                    .map(|config| config.cloud_retry_interval)
                    .unwrap_or(300),
            )),
        })
        .with_control_catalog(rule_control_catalog.clone());
        controller.login_preference = login_preference;
        controller.local_recovery = Some(CliLocalRecovery {
            #[cfg(feature = "ble")]
            no_ble: cli.no_ble,
            lan_address_persister,
            executor: recovery_executor.clone(),
        });
        #[cfg(feature = "cloud-mqtt")]
        {
            controller.broker_rejection_delay = mqtt_broker_rejection_delay(config.as_ref());
        }
        #[cfg(test)]
        {
            controller.test_endpoint = cli.test_endpoint.clone();
            controller.test_recovery_elapsed = cli
                .test_monitor_hooks
                .as_ref()
                .map(|hooks| hooks.recovery_elapsed.clone());
            #[cfg(feature = "cloud-mqtt")]
            if let Some(hooks) = cli.test_monitor_hooks.as_ref() {
                controller.test_mqtt_connector = Some(hooks.mqtt_connector.clone());
            }
        }
        controller
    });
    let mut alert_config = config
        .as_ref()
        .map(|config| config.alerts.clone())
        .unwrap_or_default();
    alert_config.disable_invalid_destinations(|error| {
        eprintln!("Warning: skipping alert destination: {error}");
    });
    let mut alerts = AlertManager::new(alert_config)?.with_cloud_routes(cloud_availability.clone());
    let ha_runtime = ha_config
        .zip(recovery_executor)
        .and_then(|(config, executor)| {
            let devices = selected
                .iter()
                .map(|(device, _, _)| device.clone())
                .collect();
            match home_assistant::CliHomeAssistant::start(
                &config,
                devices,
                rule_control_catalog,
                executor,
            ) {
                Ok(runtime) => Some(runtime),
                Err(error) => {
                    log_safe("Home Assistant bridge could not start", &error);
                    None
                }
            }
        });
    let ha_snapshots = ha_runtime.as_ref().map(|runtime| runtime.snapshots.clone());

    if watch_mode || tui_mode {
        if let Some(runtime) = rule_runtime.as_mut() {
            while_monitor_running(&mut interrupt.receiver, async {
                let (startup_telemetry, startup_outcomes) = runtime.drain_ordered_mqtt().await;
                report_rule_outcomes(startup_outcomes);
                let (now, local_time) = crate::rules::managed_rule_clock();
                report_rule_outcomes(
                    runtime
                        .initialize_with_telemetry(&startup_telemetry, now, &local_time)
                        .await,
                );
            })
            .await;
        }
    }
    #[cfg(feature = "cloud-mqtt")]
    let warmup = {
        let warmup_lease = warmup_lease;
        let duration = config
            .as_ref()
            .map(|config| config.high_frequency_warmup_seconds)
            .unwrap_or(crate::DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS);
        if high_frequency_warmup_requested(
            allow_high_frequency_warmup,
            mode,
            mqtt.is_some(),
            duration,
        ) {
            if let Some(client) = &cloud {
                // MQTT may need a short TLS/WebSocket handshake. Do not issue the
                // cloud write unless the event bridge has observed Connected.
                let ready = async {
                    tokio::time::timeout(Duration::from_secs(3), async {
                        loop {
                            if cloud_availability.mqtt_connected().await == Some(true) {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                    })
                    .await
                    .is_ok()
                };
                let connected = while_monitor_running(&mut interrupt.receiver, ready)
                    .await
                    .unwrap_or(false);
                if high_frequency_warmup_allowed(mode, connected) {
                    let control = Arc::new(
                        CloudHighFrequencyReportingControl::new(client.clone())
                            .with_mqtt_session(mqtt_control_session.clone()),
                    );
                    let session = HighFrequencyWarmupSession::start_coordinated(
                        HighFrequencyWarmupPolicy {
                            enabled: true,
                            duration: Duration::from_secs(duration),
                            ..HighFrequencyWarmupPolicy::default()
                        },
                        warmup_targets,
                        control,
                        Some(interrupt.receiver.clone()),
                        warmup_lease,
                    )
                    .await;
                    let session = match session {
                        Ok(session) => session,
                        Err(error) => {
                            if let Some(ha) = ha_runtime {
                                ha.stop().await;
                            }
                            return Err(error);
                        }
                    };
                    let report = session.report();
                    if report.enabled_devices > 0 || report.enable_failures > 0 {
                        eprintln!(
                            "Cloud MQTT reporting warm-up: {} enabled, {} request(s) failed",
                            report.enabled_devices, report.enable_failures
                        );
                    }
                    Some(session)
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        }
    };
    #[cfg(not(feature = "cloud-mqtt"))]
    let warmup: Option<HighFrequencyWarmupSession> = None;
    #[cfg(feature = "cloud-mqtt")]
    if !tui_mode {
        if let Some(mqtt) = mqtt.as_mut() {
            mqtt.log_guidance();
        }
    }

    let restore_runtime = ready_restore
        .filter(|_| !*interrupt.receiver.borrow())
        .map(|(restore, executor)| restore.start(executor));
    let result = if tui_mode {
        #[cfg(feature = "tui")]
        {
            #[cfg(feature = "cloud-mqtt")]
            let cloud_notices = mqtt
                .as_mut()
                .and_then(CliMqttRuntime::take_guidance_receiver)
                .unwrap_or_else(|| tokio::sync::mpsc::unbounded_channel().1);
            #[cfg(not(feature = "cloud-mqtt"))]
            let cloud_notices = tokio::sync::mpsc::unbounded_channel().1;
            run_monitor_tui_stream(
                monitor,
                alerts,
                Duration::from_secs(poll_seconds),
                config
                    .as_ref()
                    .and_then(|config| config.alerts.low_battery_percent)
                    .unwrap_or(20),
                cloud_notices,
                MonitorStreamTasks {
                    warmup,
                    cloud_availability: cloud_availability.clone(),
                    rules: rule_runtime,
                    cloud_recovery,
                    restore: restore_runtime.as_ref(),
                    ha_snapshots,
                },
                wait_for_monitor_stop(&mut interrupt.receiver),
            )
            .await
            .map(|exit| match exit {
                crate::tui::TuiExit::Quit => MonitorRunOutcome::Complete(None),
                crate::tui::TuiExit::Reconfigure => MonitorRunOutcome::Reconfigure,
            })
        }
        #[cfg(not(feature = "tui"))]
        {
            let _ = (
                monitor,
                alerts,
                poll_seconds,
                warmup,
                cloud_availability,
                rule_runtime,
            );
            Err(PecronError::InvalidInput(
                "rebuild with the tui feature to use the live dashboard".into(),
            ))
        }
    } else if watch_mode {
        run_monitor_stream(
            monitor,
            &mut alerts,
            cli.json,
            emit_output,
            MonitorStreamTasks {
                warmup,
                cloud_availability,
                rules: rule_runtime,
                cloud_recovery,
                restore: restore_runtime.as_ref(),
                ha_snapshots,
            },
            wait_for_monitor_stop(&mut interrupt.receiver),
        )
        .await
        .map(|()| MonitorRunOutcome::Complete(None))
    } else {
        let status = run_monitor_status_once(
            monitor.clone(),
            warmup,
            cloud_availability,
            rule_runtime,
            wait_for_monitor_stop(&mut interrupt.receiver),
        )
        .await;
        match status {
            Ok(Some(snapshot))
                if matches!(
                    cli.command,
                    Some(Command::Raw {
                        rest_envelope: false
                    })
                ) =>
            {
                raw_monitor_records(&snapshot, &selected).map(MonitorRunOutcome::Raw)
            }
            Ok(Some(snapshot)) => {
                let delivered = if emit_output {
                    while_monitor_running(&mut interrupt.receiver, async {
                        for warning in monitor.local_poll_warnings(&snapshot).await {
                            eprintln!("Warning: {warning}");
                        }
                        deliver_snapshot_alerts(&mut alerts, &snapshot).await;
                        print_snapshot(&snapshot, cli.json)
                    })
                    .await
                    .transpose()
                    .map(|printed| printed.is_some())
                } else {
                    Ok(true)
                };
                delivered.map(|printed| MonitorRunOutcome::Complete(printed.then_some(snapshot)))
            }
            Ok(None) => Ok(MonitorRunOutcome::Complete(None)),
            Err(error) => Err(error),
        }
    };
    if let Some(ha) = ha_runtime {
        ha.stop().await;
    }
    if let Some(restore) = restore_runtime {
        restore.stop().await;
    }
    if let Some(renewal) = token_renewal {
        renewal.stop().await;
    }
    #[cfg(feature = "cloud-mqtt")]
    if let Some(mqtt) = mqtt {
        mqtt.stop().await;
    }
    result
}

async fn build_cli_monitor_routes(
    #[cfg(feature = "ble")] ble_sessions: &HashMap<String, crate::transport::ble::BleDeviceSession>,
    (mode, require_valid_controls): (TransportMode, bool),
    selected: &[(Device, Option<ConfigDevice>, bool)],
    tsl_by_device: &HashMap<String, Vec<TslProperty>>,
    wifi_sessions: &HashMap<String, WifiSessionCoordinator>,
    (rest_control_session, mqtt_control_session): (
        &CloudRestControlSession,
        &ManagedRuleMqttSession,
    ),
    control_catalog: ManagedControlCatalog,
) -> Result<(Arc<RoutedRuleExecutor>, Vec<RuleDevice>)> {
    let mut executor = RoutedRuleExecutor::new_for_devices()
        .with_control_catalog(control_catalog.clone())
        .with_command_executor(Arc::new(
            ProcessRuleCommandExecutor::default().with_output_reporter(|output| {
                let mut log = io::stderr().lock();
                if let Some(stdout) = output.stdout {
                    let _ = writeln!(log, "Rule command stdout: {stdout}");
                }
                if let Some(stderr) = output.stderr {
                    let _ = writeln!(log, "Warning: rule command stderr: {stderr}");
                }
            }),
        ));
    let mut rule_devices = Vec::with_capacity(selected.len());

    for (device, configured, _account_bound) in selected {
        let properties = tsl_by_device
            .get(&device.device_key)
            .cloned()
            .unwrap_or_default();
        let controls = properties
            .iter()
            .filter(|property| property.writable)
            .map(|property| property.code.clone())
            .collect::<Vec<_>>();
        let mappings = control_datapoints_for_tsl(
            &properties,
            configured
                .as_ref()
                .and_then(|configured| configured.controls_for_product(&device.product_key)),
        );
        let mappings = match mappings {
            Ok(mappings) => mappings,
            Err(error) if require_valid_controls => return Err(error),
            Err(error) => {
                log_safe(
                    "Home Assistant controls disabled for a station with invalid mappings",
                    &error,
                );
                let mut read_only = properties;
                for property in &mut read_only {
                    property.writable = false;
                }
                control_catalog
                    .replace_device(&device.device_key, read_only)
                    .await;
                continue;
            }
        };
        #[cfg(feature = "cloud-mqtt")]
        mqtt_control_session
            .replace_device_datapoints(&device.device_key, mappings.clone())
            .await;
        let mut backends: Vec<Arc<dyn ControlBackend>> = Vec::new();

        if mode_uses_wifi(mode) {
            if let Some(configured) = configured.as_ref() {
                if let Some(backend) = build_cli_wifi_control_backend(
                    device,
                    configured,
                    &mappings,
                    wifi_sessions
                        .get(&device.device_key)
                        .cloned()
                        .unwrap_or_else(|| WifiSessionCoordinator::new(configured.lan_ip)),
                )? {
                    backends.push(backend);
                }
            }
        }

        #[cfg(feature = "ble")]
        if let Some(session) = ble_sessions.get(&device.device_key).filter(|_| {
            mode_uses_ble(mode) && configured.as_ref().is_some_and(ConfigDevice::uses_ble)
        }) {
            backends.push(Arc::new(crate::BleControlBackend::for_session(
                device,
                session.clone(),
                None,
            )?));
        }

        #[cfg(feature = "cloud-mqtt")]
        if mode_uses_mqtt(mode) {
            backends.push(Arc::new(
                crate::CloudMqttControlBackend::new_for_device_session(
                    mqtt_control_session.clone(),
                    device,
                    mappings.clone(),
                )?,
            ));
        }
        #[cfg(not(feature = "cloud-mqtt"))]
        let _ = (&mqtt_control_session, _account_bound);

        if mode_uses_rest(mode) {
            backends.push(Arc::new(CloudRestControlBackend::new_for_session(
                rest_control_session.clone(),
            )));
        }

        executor.register_device_with_router(
            device.clone(),
            properties,
            Arc::new(ControlRouter::new(backends)),
        );
        rule_devices.push(RuleDevice::new(device.device_key.clone(), controls));
    }

    Ok((Arc::new(executor), rule_devices))
}

fn report_rule_outcomes(outcomes: Vec<RuleExecution>) {
    for outcome in outcomes {
        if let Some(error) = outcome.error {
            eprintln!(
                "Rule '{}' failed for device {}: {error}",
                outcome.rule_name, outcome.target_device_key
            );
        }
    }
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

#[cfg(feature = "cloud-mqtt")]
fn mode_uses_mqtt(mode: TransportMode) -> bool {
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

#[cfg(feature = "cloud-mqtt")]
fn high_frequency_warmup_mode(mode: TransportMode) -> bool {
    matches!(mode, TransportMode::Automatic | TransportMode::CloudOnly)
}

#[cfg(feature = "cloud-mqtt")]
fn high_frequency_warmup_allowed(mode: TransportMode, mqtt_connected: bool) -> bool {
    high_frequency_warmup_mode(mode) && mqtt_connected
}

#[cfg(feature = "cloud-mqtt")]
fn high_frequency_warmup_requested(
    allow_warmup: bool,
    mode: TransportMode,
    mqtt_available: bool,
    duration_seconds: u64,
) -> bool {
    allow_warmup && high_frequency_warmup_mode(mode) && mqtt_available && duration_seconds > 0
}

fn log_warmup_cleanup(report: crate::HighFrequencyWarmupReport) {
    if report.restored_devices > 0 || report.restore_failures > 0 {
        eprintln!(
            "Cloud MQTT reporting warm-up complete: {} device(s) restored, {} restore request(s) failed",
            report.restored_devices, report.restore_failures
        );
    }
}

async fn run_warmup_until_shutdown(
    mut warmup: HighFrequencyWarmupSession,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
) {
    let deadline = warmup.deadline();
    let mut connection_check = tokio::time::interval(Duration::from_millis(100));
    connection_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    while !*shutdown.borrow() {
        tokio::select! {
            _ = async {
                match deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            } => break,
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            _ = connection_check.tick() => {
                if cloud_availability.mqtt_connected().await == Some(false) {
                    break;
                }
            }
            _ = warmup.renewal_requested() => break,
        }
    }
    log_warmup_cleanup(warmup.finish().await);
}

async fn run_monitor_status_once(
    monitor: Monitor,
    warmup: Option<HighFrequencyWarmupSession>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
    mut rule_runtime: Option<ManagedRuleRuntime>,
    interrupt: impl Future<Output = ()>,
) -> Result<Option<MonitorSnapshot>> {
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let warmup_task = warmup.map(|warmup| {
        tokio::spawn(run_warmup_until_shutdown(
            warmup,
            receiver,
            cloud_availability,
        ))
    });
    let status = tokio::select! {
        biased;
        _ = interrupt => Ok(None),
        status = collect_status_with_rule_runtime(&monitor, &mut rule_runtime) => status.map(Some),
    };
    let _ = shutdown.send(true);
    if let Some(task) = warmup_task {
        task.await
            .map_err(|_| PecronError::Transport("reporting warm-up task failed".into()))?;
    }
    status
}

async fn collect_status_with_rule_runtime(
    monitor: &Monitor,
    rule_runtime: &mut Option<ManagedRuleRuntime>,
) -> Result<MonitorSnapshot> {
    let policy = monitor.policy().clone();
    let started = tokio::time::Instant::now();
    let deadline = started + policy.collection_timeout;
    if policy.collection_timeout.is_zero() {
        let snapshot = monitor.poll_once().await?;
        evaluate_managed_rules(rule_runtime, &snapshot).await;
        return Ok(snapshot);
    }
    let mut snapshot = monitor.poll_once_until(deadline).await?;
    monitor.restrict_snapshot_to_event_deadline(&mut snapshot, deadline);
    if let Some(runtime) = rule_runtime.as_mut() {
        runtime.set_observation_deadline(Some(deadline));
    }
    evaluate_managed_rules(rule_runtime, &snapshot).await;
    let check_interval = policy.collection_check_interval();
    let mut next_check = started + check_interval;
    let mut next_retry = started + policy.collection_retry_interval;
    let mut terminal_sampled = false;
    loop {
        let complete = snapshot.devices.iter().all(|device| {
            device
                .telemetry
                .as_ref()
                .is_some_and(crate::DeviceTelemetry::has_telemetry_fields)
        });
        if complete && tokio::time::Instant::now() < deadline || terminal_sampled {
            break;
        }
        let wake_at = next_check.min(deadline);
        tokio::time::sleep_until(wake_at).await;

        // Let an MQTT callback scheduled before the collection cutoff finish
        // its cache update when the final timer wake races that callback. This
        // preserves the upstream final no-request sample without extending the
        // bounded collection window or issuing another device read.
        let at_deadline = tokio::time::Instant::now() >= deadline;
        if at_deadline {
            tokio::task::yield_now().await;
        }

        let cutoff = if at_deadline {
            crate::transport::selection::source_event_cutoff(deadline)
        } else {
            crate::transport::selection::source_event_time_cutoff(deadline)
        };
        let join_deadline = if at_deadline {
            deadline + crate::transport::selection::ONE_SHOT_MQTT_INGRESS_BUDGET
        } else {
            crate::monitor::one_shot_cache_probe_join_deadline(
                tokio::time::Instant::now(),
                next_retry,
                deadline,
            )
        };
        let mut cached_snapshot = monitor
            .poll_cached_mqtt_through(cutoff, join_deadline)
            .await?;
        terminal_sampled |= at_deadline;
        monitor.restrict_snapshot_to_event_deadline(&mut cached_snapshot, deadline);
        evaluate_managed_rules(rule_runtime, &cached_snapshot).await;
        monitor.preserve_retry_provenance(&snapshot, &mut cached_snapshot);
        snapshot = cached_snapshot;
        let complete = snapshot.devices.iter().all(|device| {
            device
                .telemetry
                .as_ref()
                .is_some_and(crate::DeviceTelemetry::has_telemetry_fields)
        });
        if terminal_sampled || complete && tokio::time::Instant::now() < deadline {
            break;
        }

        if tokio::time::Instant::now() >= deadline {
            continue;
        }

        if tokio::time::Instant::now() >= next_retry {
            let mut next_snapshot = monitor.poll_once_until(deadline).await?;
            monitor.restrict_snapshot_to_event_deadline(&mut next_snapshot, deadline);
            evaluate_managed_rules(rule_runtime, &next_snapshot).await;
            monitor.preserve_retry_provenance(&snapshot, &mut next_snapshot);
            snapshot = next_snapshot;
            next_retry += policy.collection_retry_interval;
            if next_retry <= tokio::time::Instant::now() {
                next_retry = tokio::time::Instant::now() + policy.collection_retry_interval;
            }
        }

        next_check += check_interval;
        if next_check <= tokio::time::Instant::now() {
            next_check = tokio::time::Instant::now() + check_interval;
        }
    }
    Ok(snapshot)
}

async fn evaluate_managed_rules(
    rule_runtime: &mut Option<ManagedRuleRuntime>,
    snapshot: &MonitorSnapshot,
) {
    let (now, local_time) = crate::rules::managed_rule_clock();
    evaluate_managed_rules_at(rule_runtime, snapshot, now, &local_time).await;
}

async fn evaluate_managed_rules_at(
    rule_runtime: &mut Option<ManagedRuleRuntime>,
    snapshot: &MonitorSnapshot,
    now: f64,
    local_time: &str,
) {
    if let Some(runtime) = rule_runtime.as_mut() {
        report_rule_outcomes(
            runtime
                .observe_snapshot_with_ordered_mqtt(snapshot, now, local_time)
                .await,
        );
    }
}

#[cfg(feature = "tui")]
async fn evaluate_tui_managed_rules(
    rule_runtime: &mut Option<ManagedRuleRuntime>,
    snapshot: &MonitorSnapshot,
) {
    let (now, local_time) = crate::rules::managed_rule_clock();
    evaluate_tui_managed_rules_at(rule_runtime, snapshot, now, &local_time).await;
}

#[cfg(feature = "tui")]
async fn evaluate_tui_managed_rules_at(
    rule_runtime: &mut Option<ManagedRuleRuntime>,
    snapshot: &MonitorSnapshot,
    now: f64,
    local_time: &str,
) {
    evaluate_managed_rules_at(rule_runtime, snapshot, now, local_time).await;
}

struct MonitorStreamTasks<'a> {
    warmup: Option<HighFrequencyWarmupSession>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
    rules: Option<ManagedRuleRuntime>,
    cloud_recovery: Option<CloudRecoveryController>,
    restore: Option<&'a crate::restore::OutputRestoreRuntime>,
    ha_snapshots: Option<tokio::sync::watch::Sender<Option<MonitorSnapshot>>>,
}

enum MonitorWatchOutput {
    Json,
    Human(HashMap<String, HumanWatchStatus>),
}

#[derive(PartialEq)]
struct HumanWatchStatus {
    measurements: Option<HumanWatchMeasurements>,
    cloud_online: Option<bool>,
    mqtt_connected: Option<bool>,
    cloud_notice: Option<i64>,
}

#[derive(Clone, Copy, PartialEq)]
enum HumanWatchMeasurements {
    Offline,
    Readings {
        battery: i32,
        voltage: f64,
        temperature: f64,
        input: i128,
        output: i128,
        source: Option<crate::TransportKind>,
        stale: bool,
    },
}

impl MonitorWatchOutput {
    fn render(&mut self, snapshot: &MonitorSnapshot) -> Result<Option<String>> {
        let Self::Human(previous) = self else {
            return snapshot.to_json().map(|json| Some(format!("{json}\n")));
        };
        let mut text = String::new();
        for device in &snapshot.devices {
            let measurements = match device.telemetry.as_ref() {
                None => Some(HumanWatchMeasurements::Offline),
                Some(telemetry) => {
                    let battery = telemetry.battery_percentage.unwrap_or(-1);
                    let voltage = telemetry
                        .monitor_host_voltage()
                        .and_then(|value| value.ok())
                        .unwrap_or_default();
                    let (input, output) = crate::monitor::human_status_power_totals(telemetry);
                    let incomplete = voltage == 0.0 && (battery >= 0 || input == 0 && output == 0);
                    let shutdown = crate::is_local_shutdown_zero_frame(device.source, telemetry);
                    (!incomplete && !shutdown).then_some(HumanWatchMeasurements::Readings {
                        battery,
                        voltage,
                        temperature: telemetry.temperature.unwrap_or_default().trunc(),
                        input,
                        output,
                        source: device.source,
                        stale: device.quality == crate::MonitorQuality::Stale,
                    })
                }
            };
            let last = previous.get(&device.device_key);
            let cloud = device.cloud_availability.as_ref();
            let current = HumanWatchStatus {
                measurements: measurements.or_else(|| last.and_then(|last| last.measurements)),
                cloud_online: cloud.and_then(|cloud| cloud.online),
                mqtt_connected: cloud.and_then(|cloud| cloud.mqtt_connected),
                cloud_notice: cloud.and_then(|cloud| cloud.system_error_code),
            };
            if last == Some(&current) {
                continue;
            }
            match measurements {
                Some(HumanWatchMeasurements::Readings { .. }) => {
                    MonitorSnapshot::append_human_devices(&mut text, [device]);
                }
                Some(HumanWatchMeasurements::Offline) | None
                    if measurements.is_some()
                        || current.cloud_online.is_some()
                        || current.mqtt_connected.is_some()
                        || current.cloud_notice.is_some() =>
                {
                    text.push_str(&format!(
                        "\nDevice: {}\n",
                        crate::monitor::device_label(device)
                    ));
                    if measurements.is_some() {
                        text.push_str("Status:        Offline\n");
                    }
                    MonitorSnapshot::append_human_cloud_status(&mut text, device, false);
                    if current.mqtt_connected == Some(true) {
                        text.push_str("Cloud MQTT:    CONNECTED\n");
                    }
                }
                _ => {}
            }
            previous.insert(device.device_key.clone(), current);
        }
        Ok((!text.is_empty()).then_some(text))
    }
}

async fn consume_watch_snapshot(
    snapshot: &MonitorSnapshot,
    rule_runtime: &mut Option<ManagedRuleRuntime>,
    alerts: &mut AlertManager,
    output: Option<&mut MonitorWatchOutput>,
) -> Result<Option<String>> {
    evaluate_managed_rules(rule_runtime, snapshot).await;
    let Some(output) = output else {
        return Ok(None);
    };
    deliver_snapshot_alerts(alerts, snapshot).await;
    output.render(snapshot)
}

async fn run_monitor_stream(
    monitor: Monitor,
    alerts: &mut AlertManager,
    json_output: bool,
    emit_output: bool,
    tasks: MonitorStreamTasks<'_>,
    interrupt: impl Future<Output = ()>,
) -> Result<()> {
    let MonitorStreamTasks {
        warmup,
        cloud_availability,
        rules: mut rule_runtime,
        cloud_recovery,
        restore,
        ha_snapshots,
    } = tasks;
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let cloud_recovery = cloud_recovery.map(|recovery| Arc::new(tokio::sync::Mutex::new(recovery)));
    let mut recovery_task: Option<tokio::task::JoinHandle<()>> = None;
    let (snapshots, mut snapshot_receiver) = tokio::sync::mpsc::channel(2);
    let warmup_task = warmup.map(|warmup| {
        tokio::spawn(run_warmup_until_shutdown(
            warmup,
            receiver.clone(),
            cloud_availability,
        ))
    });
    let polling_monitor = monitor.clone();
    let monitor_shutdown = receiver.clone();
    let monitor_task = tokio::spawn(async move {
        polling_monitor
            .run_to_channel_controlled(monitor_shutdown, snapshots, None, true)
            .await
    });
    if io::stdin().is_terminal() {
        eprintln!("Monitoring. Press Enter or Ctrl-C to stop.");
    }
    let stop_input: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        if io::stdin().is_terminal() {
            Box::pin(async {
                // Stdin may stay open after a signal. Leave the reader
                // outside Tokio's blocking pool so shutdown never joins it.
                let (done, stopped) = tokio::sync::oneshot::channel();
                let _ = std::thread::Builder::new()
                    .name("pecron-stdin".into())
                    .spawn(move || {
                        let mut line = String::new();
                        let _ = io::stdin().read_line(&mut line);
                        let _ = done.send(());
                    });
                let _ = stopped.await;
            })
        } else {
            Box::pin(std::future::pending())
        };
    tokio::pin!(stop_input);
    tokio::pin!(interrupt);
    let mut output_error = None;
    let mut output = emit_output.then(|| {
        if json_output {
            MonitorWatchOutput::Json
        } else {
            MonitorWatchOutput::Human(HashMap::new())
        }
    });
    loop {
        tokio::select! {
            biased;
            _ = &mut interrupt => break,
            _ = &mut stop_input => break,
            snapshot = snapshot_receiver.recv() => match snapshot {
                Some(snapshot) => {
                    if let Some(snapshots) = &ha_snapshots {
                        snapshots.send_replace(Some(snapshot.clone()));
                    }
                    if emit_output {
                        for warning in monitor.local_poll_warnings(&snapshot).await {
                            eprintln!("Warning: {warning}");
                        }
                    }
                    let emitted = tokio::select! {
                        biased;
                        _ = &mut interrupt => break,
                        result = consume_watch_snapshot(&snapshot, &mut rule_runtime, alerts, output.as_mut()) => result,
                    };
                    match emitted {
                        Ok(Some(text)) => print!("{text}"),
                        Ok(None) => {},
                        Err(error) => {
                            output_error = Some(error);
                            break;
                        }
                    }
                    reap_recovery_attempt(&mut recovery_task).await;
                    if recovery_task.is_none() {
                        if let Some(recovery) = cloud_recovery.as_ref() {
                            let recovery = recovery.clone();
                            let monitor = monitor.clone();
                            let shutdown = receiver.clone();
                            recovery_task = Some(tokio::spawn(async move {
                                recovery
                                    .lock()
                                    .await
                                    .try_recover_cancellable(&monitor, Some(shutdown))
                                    .await;
                            }));
                        }
                    }
                }
                None => break,
            }
        }
    }
    if let Some(restore) = restore {
        restore.request_stop();
    }
    let _ = shutdown.send(true);
    stop_recovery_attempt(&mut recovery_task).await;
    let monitor_result = monitor_task
        .await
        .map_err(|_| PecronError::Transport("monitor task failed".into()));
    let warmup_result = if let Some(task) = warmup_task {
        task.await
            .map_err(|_| PecronError::Transport("reporting warm-up task failed".into()))
    } else {
        Ok(())
    };
    if let Some(recovery) = cloud_recovery {
        recovery.lock().await.stop().await;
    }
    if let Some(error) = output_error {
        return Err(error);
    }
    monitor_result??;
    warmup_result?;
    Ok(())
}

async fn reap_recovery_attempt(task: &mut Option<tokio::task::JoinHandle<()>>) {
    if task
        .as_ref()
        .is_some_and(tokio::task::JoinHandle::is_finished)
    {
        if let Some(task) = task.take() {
            if task.await.is_err() {
                eprintln!("Cloud recovery task failed");
            }
        }
    }
}

async fn stop_recovery_attempt(task: &mut Option<tokio::task::JoinHandle<()>>) {
    let Some(task_handle) = task.take() else {
        return;
    };
    if task_handle.await.is_err() {
        eprintln!("Cloud recovery task failed while stopping");
    }
}

#[cfg(feature = "tui")]
async fn run_monitor_tui_stream(
    monitor: Monitor,
    alerts: AlertManager,
    refresh_interval: Duration,
    low_battery_threshold: u8,
    cloud_notices: tokio::sync::mpsc::UnboundedReceiver<String>,
    tasks: MonitorStreamTasks<'_>,
    interrupt: impl Future<Output = ()>,
) -> Result<crate::tui::TuiExit> {
    let MonitorStreamTasks {
        warmup,
        cloud_availability,
        rules: mut rule_runtime,
        cloud_recovery,
        restore,
        ha_snapshots,
    } = tasks;
    let (shutdown, monitor_shutdown) = tokio::sync::watch::channel(false);
    let warmup_task = warmup.map(|warmup| {
        tokio::spawn(run_warmup_until_shutdown(
            warmup,
            monitor_shutdown.clone(),
            cloud_availability,
        ))
    });
    let (monitor_sender, mut monitor_receiver) = tokio::sync::mpsc::channel(2);
    let (controls, control_receiver) = tokio::sync::mpsc::channel(4);
    let polling_monitor = monitor.clone();
    let polling_shutdown = monitor_shutdown.clone();
    let monitor_task = tokio::spawn(async move {
        polling_monitor
            .run_to_channel_controlled(
                polling_shutdown,
                monitor_sender,
                Some(control_receiver),
                true,
            )
            .await
    });
    let (ui_sender, ui_receiver) = tokio::sync::mpsc::channel(2);
    let (notice_sender, notice_receiver) = tokio::sync::mpsc::channel(4);
    let recovery_monitor = monitor;
    let cloud_recovery = cloud_recovery.map(|recovery| Arc::new(tokio::sync::Mutex::new(recovery)));
    let mut recovery_shutdown = monitor_shutdown.clone();
    let alert_task = tokio::spawn(async move {
        let mut alerts = alerts;
        let mut recovery_task: Option<tokio::task::JoinHandle<()>> = None;
        while let Some(snapshot) = monitor_receiver.recv().await {
            if let Some(snapshots) = &ha_snapshots {
                snapshots.send_replace(Some(snapshot.clone()));
            }
            for warning in recovery_monitor.local_poll_warnings(&snapshot).await {
                let _ = notice_sender.try_send(warning);
            }
            tokio::select! {
            biased;
            _ = wait_for_monitor_stop(&mut recovery_shutdown) => break,
            _ = async {
                evaluate_tui_managed_rules(&mut rule_runtime, &snapshot).await;
                for notice in alerts.observe_snapshot(&snapshot).await {
                    if notice_sender.send(notice).await.is_err() {
                        break;
                    }
                }
            } => {}
            }
            if ui_sender.send(snapshot).await.is_err() {
                break;
            }
            reap_recovery_attempt(&mut recovery_task).await;
            if recovery_task.is_none() {
                if let Some(recovery) = cloud_recovery.as_ref() {
                    let recovery = recovery.clone();
                    let monitor = recovery_monitor.clone();
                    let shutdown = recovery_shutdown.clone();
                    recovery_task = Some(tokio::spawn(async move {
                        recovery
                            .lock()
                            .await
                            .try_recover_cancellable(&monitor, Some(shutdown))
                            .await;
                    }));
                }
            }
        }
        stop_recovery_attempt(&mut recovery_task).await;
        if let Some(recovery) = cloud_recovery {
            recovery.lock().await.stop().await;
        }
    });

    let ui_result = tokio::select! {
        biased;
        _ = interrupt => Ok(crate::tui::TuiExit::Quit),
        result = crate::tui::run_terminal(
            ui_receiver,
            notice_receiver,
            cloud_notices,
            controls,
            refresh_interval,
            low_battery_threshold,
        ) => result,
    };
    if let Some(restore) = restore {
        restore.request_stop();
    }
    let _ = shutdown.send(true);
    let alert_result = alert_task
        .await
        .map_err(|_| PecronError::Transport("dashboard alert task failed".into()));
    let monitor_result = monitor_task
        .await
        .map_err(|_| PecronError::Transport("dashboard monitor task failed".into()));
    let warmup_result = if let Some(task) = warmup_task {
        task.await
            .map_err(|_| PecronError::Transport("reporting warm-up task failed".into()))
    } else {
        Ok(())
    };
    let exit = ui_result?;
    alert_result?;
    monitor_result??;
    warmup_result?;
    Ok(exit)
}

async fn deliver_snapshot_alerts(alerts: &mut AlertManager, snapshot: &MonitorSnapshot) {
    for notice in alerts.observe_snapshot(snapshot).await {
        eprintln!("{notice}");
    }
}

fn print_snapshot(snapshot: &MonitorSnapshot, json_output: bool) -> Result<()> {
    if json_output {
        println!("{}", snapshot.to_json()?);
    } else {
        print!("{}", snapshot.to_human());
    }
    Ok(())
}

fn print_completions(shell: CliShell) {
    let commands = if cfg!(feature = "tui") {
        "devices status monitor tui setup config diagnose controls set tsl raw probe completion"
    } else {
        "devices status monitor setup config diagnose controls set tsl raw probe completion"
    };
    let output = match shell {
        CliShell::Bash => format!(
            "_pecron_complete() {{\n  local cur=\"${{COMP_WORDS[COMP_CWORD]}}\"\n  COMPREPLY=( $(compgen -W \"{commands} --help --version --json --device --config --mode --yes\" -- \"$cur\") )\n}}\ncomplete -F _pecron_complete pecron\n"
        ),
        CliShell::Zsh => {
            format!("#compdef pecron\n_arguments '1:command:({commands})' '*::argument:->args'\n")
        }
        CliShell::Fish => format!(
            "complete -c pecron -f -n '__fish_use_subcommand' -a '{commands}'\ncomplete -c pecron -l json -d 'Emit JSON'\ncomplete -c pecron -l yes -d 'Confirm the displayed write'\n"
        ),
    };
    print!("{output}");
}

async fn connect(cli: &Cli) -> Result<CloudClient> {
    connect_with_credentials(cli)
        .await
        .map(|(client, _, _)| client)
}

async fn connect_with_credentials(cli: &Cli) -> Result<(CloudClient, String, crate::SecretString)> {
    let config = load_config_optional(cli)?;
    let (email, saved_password) = credentials_for_retry(cli, config.as_ref())?;
    let region = resolved_region(cli, config.as_ref());
    let client = login_for_cli(cli, region, &email, &saved_password).await?;
    Ok((client, email, saved_password))
}

async fn login_for_cli(
    _cli: &Cli,
    region: Region,
    email: &str,
    password: &crate::SecretString,
) -> Result<CloudClient> {
    #[cfg(test)]
    if let Some(endpoint) = _cli.test_endpoint.clone() {
        let mut client = CloudClient::with_test_endpoint(region, endpoint);
        client.login(email, password.expose_secret()).await?;
        return Ok(client);
    }
    login_setup_account(region, email, password).await
}

fn credentials_for_retry(
    cli: &Cli,
    config: Option<&AppConfig>,
) -> Result<(String, crate::SecretString)> {
    credentials_for_cli(cli, config, io::stdin().is_terminal())
}

fn credentials_for_cli(
    cli: &Cli,
    config: Option<&AppConfig>,
    allow_prompt: bool,
) -> Result<(String, crate::SecretString)> {
    let email = cli
        .email
        .as_deref()
        .filter(|email| !email.trim().is_empty())
        .map(str::trim)
        .map(str::to_owned)
        .or_else(|| {
            config
                .as_ref()
                .and_then(|config| config.email.clone())
                .filter(|email| !email.trim().is_empty())
        });
    let email = match email {
        Some(email) => email,
        None if allow_prompt => prompt_line("Email: ")?,
        None => {
            return Err(PecronError::InvalidInput(
                "cloud credentials are required; use --email/--password, PECRON_EMAIL/PECRON_PASSWORD, or a config file"
                    .into(),
            ));
        }
    };
    let mut password = match &cli.password {
        Some(password) if !password.0.is_empty() => password.0.clone(),
        _ => match config.as_ref().and_then(|config| config.password.as_ref()) {
            Some(password) if !password.is_empty() => password.expose_secret().to_owned(),
            _ if allow_prompt => rpassword::prompt_password("Password: ").map_err(|_| {
                PecronError::Authentication {
                    message: "password prompt failed".into(),
                    code: None,
                }
            })?,
            _ => {
                return Err(PecronError::InvalidInput(
                    "cloud credentials are required; use --email/--password, PECRON_EMAIL/PECRON_PASSWORD, or a config file"
                        .into(),
                ));
            }
        },
    };
    if email.trim().is_empty() || password.is_empty() {
        password.zeroize();
        return Err(PecronError::InvalidInput(
            "email and password are required".into(),
        ));
    }
    let saved_password = crate::SecretString::new(password.clone());
    password.zeroize();
    Ok((email, saved_password))
}

async fn login_setup_account(
    region: Region,
    email: &str,
    password: &crate::SecretString,
) -> Result<CloudClient> {
    let mut client = CloudClient::new(region)?;
    client.login(email, password.expose_secret()).await?;
    Ok(client)
}

async fn setup_account_devices(client: &CloudClient, allow_manual: bool) -> Result<Vec<Device>> {
    let mut devices = match client.get_devices().await {
        Ok(devices) => devices,
        Err(error)
            if allow_manual && !crate::cloud_api::binding_lookup_auth_or_quota_error(&error) =>
        {
            Vec::new()
        }
        Err(error) => return Err(error),
    };
    devices.retain(|device| {
        !device.device_key.trim().is_empty() && !device.product_key.trim().is_empty()
    });
    if devices.is_empty() && !allow_manual {
        return Err(PecronError::DeviceNotFound(
            "the account has no bound Pecron devices".into(),
        ));
    }
    Ok(devices)
}

fn prompt_line(prompt: &str) -> Result<String> {
    print!("{prompt}");
    io::stdout()
        .flush()
        .map_err(|_| PecronError::InvalidInput("could not display the prompt".into()))?;
    let mut value = String::new();
    let read = io::stdin()
        .read_line(&mut value)
        .map_err(|_| PecronError::InvalidInput("could not read the prompt response".into()))?;
    if read == 0 {
        return Err(PecronError::InvalidInput(
            "input ended before a response".into(),
        ));
    }
    Ok(value.trim().to_owned())
}

fn device_summary(device: &Device, online: Option<bool>) -> Value {
    json!({
        "name": device.device_name,
        "product": device.product_name,
        "product_key": device.product_key,
        "device_key": device.device_key,
        "online": online,
        "protocol": device.protocol,
        "firmware": device.firmware_version,
        "signal_strength": device.signal_strength,
    })
}

fn tsl_summary(device: &Device, properties: &[TslProperty]) -> Value {
    json!({
        "device": device.device_name,
        "product": device.product_name,
        "properties": properties,
    })
}

fn status_summary(device: &Device, properties: &DeviceProperties) -> Value {
    json!({
        "device": device.device_name,
        "product": device.product_name,
        "online": device.online,
        "firmware": device.firmware_version,
        "battery_pct": properties.battery_percentage,
        "input_watts": properties.total_input_power,
        "output_watts": properties.total_output_power,
        "ac_switch": properties.ac_switch,
        "dc_switch": properties.dc_switch,
        "ups_mode": properties.ups_status,
        "eco_mode": properties.eco_mode,
        "auto_dim": properties.auto_dim,
        "ac_charge_speed": properties.ac_charge_speed,
        "device_status": properties.device_status,
        "led_status": properties.led_status,
        "screen_brightness": properties.screen_brightness,
        "auto_off_time": properties.auto_off_time,
        "charge_minutes": properties.remain_charging_time,
        "discharge_minutes": properties.remain_discharging_time,
        "ac_output": properties.ac_output,
        "dc_output": properties.dc_output,
        "ac_input": properties.ac_input,
        "dc_input": properties.dc_input,
        "battery_pack": properties.battery_pack,
    })
}

fn print_json(value: &impl serde::Serialize) -> Result<()> {
    println!("{}", serde_json::to_string_pretty(value)?);
    Ok(())
}

fn safe_raw_output(value: &Value) -> Value {
    crate::diagnostics::redact_sensitive_value(value)
}

fn print_status(value: &Value) {
    println!(
        "{} ({}) [{}]",
        value["device"].as_str().unwrap_or_default(),
        value["product"].as_str().unwrap_or_default(),
        if value["online"] == true {
            "Online"
        } else {
            "Offline"
        }
    );
    for (label, field, suffix) in [
        ("Battery", "battery_pct", "%"),
        ("Input Power", "input_watts", " W"),
        ("Output Power", "output_watts", " W"),
        ("Device Status", "device_status", ""),
    ] {
        if !value[field].is_null() {
            println!("  {label}: {}{suffix}", value[field]);
        }
    }
    let switches = [
        ("AC", "ac_switch"),
        ("DC", "dc_switch"),
        ("UPS", "ups_mode"),
    ]
    .into_iter()
    .filter(|(_, key)| !value[*key].is_null())
    .map(|(label, key)| format!("{label}={}", if value[key] == true { "ON" } else { "OFF" }))
    .collect::<Vec<_>>();
    if !switches.is_empty() {
        println!("  Switches: {}", switches.join(", "));
    }
    for (label, field) in [
        ("Charge speed", "ac_charge_speed"),
        ("LED", "led_status"),
        ("Brightness", "screen_brightness"),
        ("Auto-off", "auto_off_time"),
    ] {
        if !value[field].is_null() {
            println!("  {label}: {}", value[field]);
        }
    }
    for (label, field) in [
        ("Time to full", "charge_minutes"),
        ("Time to empty", "discharge_minutes"),
    ] {
        if let Some(minutes) = value[field].as_i64().filter(|minutes| *minutes > 0) {
            println!("  {label}: {}h {:02}m", minutes / 60, minutes % 60);
        }
    }
    println!();
}

fn print_tsl(device: &Device, properties: &[TslProperty]) {
    println!(
        "{} ({}) — {} properties",
        device.device_name,
        device.product_name,
        properties.len()
    );
    for property in properties {
        println!(
            "  {:30} {:20} {:8} {}",
            property.code,
            property.name,
            property.data_type,
            if property.writable {
                "writable"
            } else {
                "read-only"
            }
        );
    }
}

#[cfg(test)]
mod baseline {
    use std::{
        collections::HashMap,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    use clap::Parser;

    use super::{
        Cli, CliDevice, Command, SecretArg, await_probe_with_interrupt,
        build_cli_wifi_control_backend, cached_tsl_catalog, cached_tsl_properties,
        config_can_run_offline, device_summary, device_tsl, filter_devices,
        monitor_device_selection, monitor_tsl_by_device, parse_property_value,
        remove_unrunnable_unbound_devices, resolve_selected_account_devices, safe_raw_output,
        select_one_device, setup_device_selection, status_summary, validate_set,
    };
    use crate::{
        ConfigDevice, Device, DeviceProperties, PecronError, PropertyValue, SecretString,
        TslProperty, WifiSessionCoordinator,
    };

    #[test]
    fn parser_accepts_every_baseline_subcommand_and_shared_flags() {
        for args in [
            vec!["pecron", "devices", "--json"],
            vec!["pecron", "status", "--region", "eu", "--device", "e1500"],
            vec!["pecron", "set", "--device", "e1500", "--ac", "on"],
            vec!["pecron", "tsl", "--writable"],
            vec!["pecron", "raw"],
        ] {
            Cli::try_parse_from(args).unwrap();
        }
    }

    fn offline_device() -> ConfigDevice {
        ConfigDevice {
            product_key: "pk".into(),
            device_key: "dk".into(),
            name: "E1500LFP".into(),
            auth_key: Some(SecretString::new("BwcHBwcHBwcHBwcHBwcHBw==")),
            lan_ip: Some("192.0.2.10".parse().unwrap()),
            ..ConfigDevice::default()
        }
    }

    #[test]
    fn automatic_cloud_failure_fallback_requires_every_selected_device_to_be_local_capable() {
        let mut config = crate::AppConfig {
            devices: vec![offline_device()],
            ..Default::default()
        };
        assert!(config_can_run_offline(Some(&config), None, false));
        assert!(config_can_run_offline(Some(&config), None, true));

        config.devices.push(ConfigDevice {
            product_key: "pk2".into(),
            device_key: "dk2".into(),
            name: "second".into(),
            ..ConfigDevice::default()
        });
        assert!(!config_can_run_offline(Some(&config), None, false));
        assert!(config_can_run_offline(Some(&config), Some("E1500"), false));
    }

    #[test]
    fn automatic_cloud_failure_fallback_accepts_ble_as_the_cached_local_transport() {
        let mut device = offline_device();
        device.lan_ip = None;
        device.ble_enabled = Some(true);
        let mut config = crate::AppConfig {
            devices: vec![device],
            ..Default::default()
        };
        assert_eq!(
            config_can_run_offline(Some(&config), None, false),
            cfg!(feature = "ble")
        );
        assert!(!config_can_run_offline(Some(&config), None, true));

        config.devices[0].ble_enabled = Some(false);
        config.devices[0].ble_address = Some("  ".into());
        assert!(!config_can_run_offline(Some(&config), None, false));

        config.devices[0].auth_key = None;
        assert!(!config_can_run_offline(Some(&config), None, false));
    }

    #[cfg(feature = "ble")]
    #[tokio::test]
    async fn managed_ble_explicit_disable_wins_over_saved_address_in_cli() {
        let mut configured = offline_device();
        configured.lan_ip = None;
        configured.ble_address = Some("AA:BB:CC:DD:EE:FF".into());
        let mut config = crate::AppConfig {
            devices: vec![configured.clone()],
            transport: crate::TransportMode::BleOnly,
            ..Default::default()
        };
        let cli = Cli::try_parse_from(["pecron", "set", "--ac", "on"]).unwrap();
        let no_ble = Cli::try_parse_from(["pecron", "set", "--no-ble", "--ac", "on"]).unwrap();
        assert!(config_can_run_offline(Some(&config), None, false));
        assert!(!config_can_run_offline(Some(&config), None, true));
        for (options, preference) in [(&cli, Some(false)), (&no_ble, Some(true))] {
            configured.ble_enabled = preference;
            config.devices[0] = configured.clone();
            assert!(!config_can_run_offline(Some(&config), None, options.no_ble));
            let selected = CliDevice {
                device: Device {
                    product_key: "pk".into(),
                    device_key: "dk".into(),
                    ..Default::default()
                },
                configured: Some(configured.clone()),
                account_bound: false,
            };
            let result = super::control_runtime(options, Some(&config), &selected, &[], None).await;
            assert!(
                matches!(result, Err(PecronError::InvalidInput(message)) if message.contains("no control transport is configured"))
            );
        }
    }

    #[test]
    fn automatic_cloud_failure_fallback_resolves_configured_devices_by_key() {
        let configured = offline_device();
        let unrelated = Device {
            product_key: "other-pk".into(),
            device_key: "unrelated".into(),
            device_name: "Other station".into(),
            ..Device::default()
        };
        assert!(resolve_selected_account_devices(
            std::slice::from_ref(&configured),
            &[unrelated],
            None,
        )
        .is_empty());

        let corrected = Device {
            product_key: "correct-pk".into(),
            device_key: "DK".into(),
            device_name: "E1500LFP".into(),
            ..Device::default()
        };
        let resolved =
            resolve_selected_account_devices(std::slice::from_ref(&configured), &[corrected], None);
        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].product_key, "correct-pk");
        assert_eq!(resolved[0].device_key, configured.device_key);

        let ambiguous = [
            Device {
                product_key: "correct-pk-a".into(),
                device_key: "DK".into(),
                device_name: "E1500LFP A".into(),
                ..Device::default()
            },
            Device {
                product_key: "correct-pk-b".into(),
                device_key: "dk".into(),
                device_name: "E1500LFP B".into(),
                ..Device::default()
            },
        ];
        assert!(
            resolve_selected_account_devices(std::slice::from_ref(&configured), &ambiguous, None,)
                .is_empty()
        );
        for filter in ["Garage", "E300LFP"] {
            let mut named_config = configured.clone();
            named_config.name = "Garage".into();
            let account_named = Device {
                device_name: "E300LFP".into(),
                ..resolved[0].clone()
            };
            assert_eq!(
                resolve_selected_account_devices(
                    std::slice::from_ref(&named_config),
                    std::slice::from_ref(&account_named),
                    Some(filter)
                )
                .len(),
                1,
                "device filter {filter:?} should match either cached or account name"
            );
        }
    }

    #[test]
    fn monitor_resolution_keeps_duplicate_device_key_ambiguous_after_an_exact_match() {
        let account_devices = vec![
            Device {
                product_key: "PK-ONE".into(),
                device_key: "DK-SHARED".into(),
                device_name: "First station".into(),
                ..Device::default()
            },
            Device {
                product_key: "PK-TWO".into(),
                device_key: "dk-shared".into(),
                device_name: "Second station".into(),
                ..Device::default()
            },
        ];
        let config = crate::AppConfig {
            devices: vec![
                ConfigDevice {
                    product_key: "PK-ONE".into(),
                    device_key: "DK-SHARED".into(),
                    ..ConfigDevice::default()
                },
                ConfigDevice {
                    product_key: "PK-STALE".into(),
                    device_key: "dk-shared".into(),
                    ..ConfigDevice::default()
                },
            ],
            ..crate::AppConfig::default()
        };

        let initially_matched =
            resolve_selected_account_devices(&config.devices, &account_devices, None);
        assert_eq!(initially_matched.len(), 1);
        assert_eq!(initially_matched[0].product_key, "PK-ONE");

        let selected = monitor_device_selection(Some(&config), Some(&account_devices));
        assert_eq!(selected.len(), 2);
        assert!(
            selected[0].2,
            "the exact configured pair remains account bound"
        );
        assert!(
            !selected[1].2,
            "an ambiguous stale pair must not become unique after another row is selected"
        );
        assert_eq!(selected[1].0.product_key, "PK-STALE");
    }

    #[test]
    fn mixed_cloud_device_selection_skips_unrunnable_and_keeps_local_only_devices() {
        let account_bound = Device {
            product_key: "bound-pk".into(),
            device_key: "bound-dk".into(),
            device_name: "Bound station".into(),
            ..Device::default()
        };
        let unrunnable = ConfigDevice {
            product_key: "unmatched-pk".into(),
            device_key: "unmatched-dk".into(),
            name: "Unmatched station".into(),
            ..ConfigDevice::default()
        };
        let local_only = ConfigDevice {
            product_key: "local-pk".into(),
            device_key: "local-dk".into(),
            name: "Local station".into(),
            ..offline_device()
        };
        let mut selected = vec![
            (account_bound, None, true),
            (
                super::config_device_as_device(&unrunnable),
                Some(unrunnable),
                false,
            ),
            (
                super::config_device_as_device(&local_only),
                Some(local_only),
                false,
            ),
        ];

        let skipped = remove_unrunnable_unbound_devices(
            &mut selected,
            super::TransportMode::Automatic,
            false,
        );

        assert_eq!(skipped, ["unmatched-dk"]);
        assert_eq!(
            selected
                .iter()
                .map(|(device, _, _)| device.device_key.as_str())
                .collect::<Vec<_>>(),
            ["bound-dk", "local-dk"]
        );
        assert!(selected.iter().any(|(device, _, account_bound)| {
            device.device_key == "bound-dk" && *account_bound
        }));
        assert!(selected.iter().any(|(device, _, account_bound)| {
            device.device_key == "local-dk" && !account_bound
        }));
    }

    #[test]
    fn mixed_cloud_device_selection_does_not_hide_an_all_unbound_selection() {
        let configured = ConfigDevice {
            product_key: "unmatched-pk".into(),
            device_key: "unmatched-dk".into(),
            name: "Unmatched station".into(),
            ..ConfigDevice::default()
        };
        let mut selected = vec![(
            super::config_device_as_device(&configured),
            Some(configured),
            false,
        )];

        let skipped = remove_unrunnable_unbound_devices(
            &mut selected,
            super::TransportMode::Automatic,
            false,
        );

        assert!(skipped.is_empty());
        assert_eq!(selected.len(), 1);
        assert!(!selected[0].2);
    }

    #[test]
    fn monitor_mode_cloud_recovery_uses_only_selected_cached_devices() {
        let config = crate::AppConfig {
            devices: vec![offline_device()],
            ..Default::default()
        };
        assert!(config_can_run_offline(Some(&config), Some("E1500"), false));
        assert!(!config_can_run_offline(
            Some(&config),
            Some("missing"),
            false
        ));
    }

    #[test]
    fn parser_accepts_operator_commands_and_every_transport_mode() {
        for mode in ["auto", "cloud", "rest", "local", "wifi", "ble", "mqtt"] {
            Cli::try_parse_from(["pecron", "--mode", mode, "status"]).unwrap();
        }
        for args in [
            vec!["pecron", "setup", "--auto"],
            vec!["pecron", "setup", "--auto", "--regenerate-auth-key"],
            vec!["pecron", "config", "show"],
            vec!["pecron", "diagnose", "--json"],
            vec!["pecron", "controls", "--device", "e1500"],
            vec!["pecron", "probe", "--property", "charge_limit"],
            vec!["pecron", "completion", "bash"],
        ] {
            Cli::try_parse_from(args).unwrap();
        }
        #[cfg(feature = "tui")]
        Cli::try_parse_from(["pecron", "tui", "--setup"]).unwrap();
    }

    #[tokio::test]
    async fn cli_probe_interrupt_waits_for_restoration_before_return() {
        let (cancellation, mut receiver) = tokio::sync::watch::channel(false);
        let restored = Arc::new(AtomicBool::new(false));
        let restored_by_probe = restored.clone();
        let probe = async move {
            receiver.changed().await.unwrap();
            assert!(*receiver.borrow());
            // This stands in for the library's restore-before-return path
            // after it observes the interrupt token.
            restored_by_probe.store(true, Ordering::SeqCst);
            Ok::<_, ()>(())
        };

        let result = await_probe_with_interrupt(cancellation, async {}, probe).await;

        assert!(result.is_ok());
        assert!(restored.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn cli_probe_polls_interrupt_listener_before_starting_probe() {
        let (cancellation, _receiver) = tokio::sync::watch::channel(false);
        let listener_polled = Arc::new(AtomicBool::new(false));
        let listener_polled_by_probe = listener_polled.clone();
        let listener_polled_by_interrupt = listener_polled.clone();
        let interrupt = std::future::poll_fn(move |_| {
            listener_polled_by_interrupt.store(true, Ordering::SeqCst);
            std::task::Poll::<()>::Pending
        });
        let probe = async move {
            assert!(listener_polled_by_probe.load(Ordering::SeqCst));
            7
        };

        assert_eq!(
            await_probe_with_interrupt(cancellation, interrupt, probe).await,
            7
        );
    }

    #[tokio::test]
    async fn cli_rule_wifi_backend_is_ready_for_first_discovered_address() {
        let device = Device {
            product_key: "product-1".into(),
            device_key: "device-1".into(),
            ..Device::default()
        };
        let configured = crate::ConfigDevice {
            product_key: device.product_key.clone(),
            device_key: device.device_key.clone(),
            auth_key: Some(crate::SecretString::new("AAECAwQFBgcICQoLDA0ODw==")),
            lan_ip: None,
            ..crate::ConfigDevice::default()
        };
        let property = TslProperty::from_api(&serde_json::json!({
            "code": "ac_switch_hm", "id": 40, "dataType": "BOOL", "subType": "RW"
        }))
        .unwrap();
        let mappings = HashMap::from([("ac_switch_hm".to_owned(), 40)]);
        let session = WifiSessionCoordinator::default();
        let backend =
            build_cli_wifi_control_backend(&device, &configured, &mappings, session.clone())
                .unwrap()
                .expect("local rules must retain Wi-Fi support before discovery");

        assert!(session.address().is_none());
        assert!(backend.supports(&device, &property, &PropertyValue::Bool(true)));
        assert!(matches!(
            backend
                .write(&device, &property, &PropertyValue::Bool(true), false,)
                .await
                .unwrap(),
            crate::BackendWrite::Unavailable
        ));
        assert!(
            backend
                .read_value(&device, &property)
                .await
                .unwrap()
                .is_none()
        );
        session.set_address("192.168.1.60".parse().unwrap());
        assert_eq!(session.address(), Some("192.168.1.60".parse().unwrap()));
    }

    #[tokio::test]
    async fn monitor_loads_cached_tsl_for_offline_configured_devices() {
        let device = Device {
            device_key: "LOCAL-ONLY".into(),
            ..Device::default()
        };
        let configured = crate::ConfigDevice {
            device_key: device.device_key.clone(),
            tsl_cache: Some(vec![serde_json::json!({
                "code": "custom_switch",
                "name": "Custom Switch",
                "data_type": "BOOL",
                "sub_type": "",
                "writable": false
            })]),
            ..crate::ConfigDevice::default()
        };
        let selected = [(device, Some(configured), false)];

        let metadata = monitor_tsl_by_device(&selected, None).await;

        assert_eq!(metadata["LOCAL-ONLY"][0].code, "custom_switch");
        assert_eq!(metadata["LOCAL-ONLY"][0].data_type, "BOOL");
    }

    #[tokio::test]
    async fn cli_uses_default_controls_only_when_live_and_cached_tsl_are_unavailable() {
        let device = Device {
            device_key: "LOCAL-ONLY".into(),
            ..Device::default()
        };
        let selected = CliDevice {
            device: device.clone(),
            configured: Some(crate::ConfigDevice {
                device_key: device.device_key.clone(),
                ..crate::ConfigDevice::default()
            }),
            account_bound: false,
        };

        let resolved = device_tsl(None, &selected).await.unwrap();
        let monitor =
            monitor_tsl_by_device(&[(device, selected.configured.clone(), false)], None).await;
        assert_eq!(resolved.len(), 15);
        assert_eq!(resolved[0].datapoint_id, Some(40));
        assert_eq!(resolved[0].code, "ac_switch_hm");
        assert!(resolved[0].writable);
        assert_eq!(monitor["LOCAL-ONLY"], resolved);
    }

    #[tokio::test]
    async fn cli_default_control_catalog_fallback_for_an_explicitly_empty_tsl_cache() {
        let selected = CliDevice {
            device: Device {
                device_key: "LOCAL-ONLY".into(),
                ..Device::default()
            },
            configured: Some(crate::ConfigDevice {
                tsl_cache: Some(Vec::new()),
                ..crate::ConfigDevice::default()
            }),
            account_bound: false,
        };

        let resolved = device_tsl(None, &selected).await.unwrap();

        assert_eq!(resolved.len(), 15);
        assert_eq!(resolved[0].code, "ac_switch_hm");
    }

    #[tokio::test]
    async fn malformed_live_tsl_authoritative_empty_cache_stays_fail_closed_after_restart() {
        let selected = CliDevice {
            device: Device {
                device_key: "LOCAL-ONLY".into(),
                ..Device::default()
            },
            configured: Some(crate::ConfigDevice {
                tsl_cache: Some(Vec::new()),
                tsl_cache_authoritative: true,
                ..crate::ConfigDevice::default()
            }),
            account_bound: false,
        };
        let resolved = device_tsl(None, &selected).await.unwrap();
        assert!(resolved.is_empty());
        assert_eq!(
            cached_tsl_catalog(selected.configured.as_ref()),
            Some(Vec::new())
        );
    }

    #[tokio::test]
    async fn cli_preserves_nonempty_sparse_cached_tsl_without_unioning_defaults() {
        let selected = CliDevice {
            device: Device {
                device_key: "LOCAL-ONLY".into(),
                ..Device::default()
            },
            configured: Some(crate::ConfigDevice {
                tsl_cache: Some(vec![serde_json::json!({
                    "code": "ac_switch_hm",
                    "id": 40,
                    "name": "AC output (read-only)",
                    "data_type": "BOOL",
                    "sub_type": "R",
                    "writable": false
                })]),
                ..crate::ConfigDevice::default()
            }),
            account_bound: false,
        };

        let resolved = device_tsl(None, &selected).await.unwrap();

        assert_eq!(resolved.len(), 1);
        assert_eq!(resolved[0].code, "ac_switch_hm");
        assert!(!resolved[0].writable);
        assert!(
            !resolved
                .iter()
                .any(|property| property.code == "dc_switch_hm")
        );
    }

    #[tokio::test]
    async fn cli_does_not_authorize_defaults_when_nonempty_cache_rows_are_malformed() {
        let selected = CliDevice {
            device: Device {
                device_key: "LOCAL-ONLY".into(),
                ..Device::default()
            },
            configured: Some(crate::ConfigDevice {
                tsl_cache: Some(vec![serde_json::json!({
                    "code": "ac_switch_hm",
                    "id": 40,
                    "name": "Malformed AC metadata",
                    "data_type": {"unexpected": "object"},
                    "sub_type": "RW",
                    "writable": true
                })]),
                ..crate::ConfigDevice::default()
            }),
            account_bound: false,
        };

        let resolved = device_tsl(None, &selected).await.unwrap();

        assert!(resolved.is_empty());
        assert!(cached_tsl_catalog(selected.configured.as_ref()).is_some());
        assert!(cached_tsl_properties(selected.configured.as_ref()).is_empty());
    }

    #[test]
    fn setup_blank_device_selection_defaults_to_all_bound_devices() {
        let devices = vec![
            Device {
                product_key: "PK-A".into(),
                device_key: "AA11".into(),
                ..Device::default()
            },
            Device {
                product_key: "PK-B".into(),
                device_key: "BB22".into(),
                ..Device::default()
            },
        ];

        assert_eq!(
            setup_device_selection(&devices, ""),
            vec!["PK-A::AA11".to_owned(), "PK-B::BB22".to_owned()]
        );
        assert_eq!(
            setup_device_selection(&devices, " , "),
            vec!["PK-A::AA11".to_owned(), "PK-B::BB22".to_owned()]
        );
        assert_eq!(
            setup_device_selection(&devices, " BB22 "),
            vec!["BB22".to_owned()]
        );
        assert!(setup_device_selection(&[], "").is_empty());
    }

    #[cfg(feature = "tui")]
    #[test]
    fn tui_setup_lifecycle_policy_handles_first_run_cancel_and_preserved_config() {
        assert!(super::tui_setup_required(false, false));
        assert!(super::tui_setup_required(true, true));
        assert!(!super::tui_setup_required(false, true));
        assert!(super::continue_to_dashboard_after_setup(
            super::TuiSetupOutcome::Saved,
            false
        ));
        assert!(super::continue_to_dashboard_after_setup(
            super::TuiSetupOutcome::Cancelled,
            true
        ));
        assert!(!super::continue_to_dashboard_after_setup(
            super::TuiSetupOutcome::Cancelled,
            false
        ));
    }

    #[test]
    fn property_values_accept_json_scalars_and_reject_compound_values() {
        assert_eq!(
            parse_property_value("true").unwrap(),
            PropertyValue::Bool(true)
        );
        assert_eq!(
            parse_property_value("600").unwrap(),
            PropertyValue::Integer(600)
        );
        assert_eq!(
            parse_property_value("48.5").unwrap(),
            PropertyValue::Float("48.5".into())
        );
        assert_eq!(
            parse_property_value("AC mode").unwrap(),
            PropertyValue::Text("AC mode".into())
        );
        assert!(parse_property_value("[1,2]").is_err());
        assert!(parse_property_value("null").is_err());
    }

    #[test]
    fn device_filter_is_case_insensitive_and_reports_missing_matches() {
        let devices = vec![
            Device {
                device_name: "E1500 North".into(),
                device_key: "AA11".into(),
                ..Device::default()
            },
            Device {
                device_name: "E1500 South".into(),
                device_key: "BB22".into(),
                ..Device::default()
            },
        ];
        assert_eq!(
            filter_devices(devices.clone(), Some("north"))
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            filter_devices(devices.clone(), Some("e1500"))
                .unwrap()
                .len(),
            2
        );
        assert!(matches!(
            filter_devices(devices, Some("missing")),
            Err(PecronError::DeviceNotFound(_))
        ));
    }

    #[test]
    fn machine_status_shape_has_stable_upstream_field_names() {
        let device = Device {
            device_name: "E1500".into(),
            product_name: "E1500 LFP".into(),
            online: true,
            ..Device::default()
        };
        let properties = DeviceProperties {
            battery_percentage: Some(87),
            total_input_power: Some(400),
            total_output_power: Some(120),
            ..DeviceProperties::default()
        };
        let status = status_summary(&device, &properties);
        assert_eq!(status["battery_pct"], 87);
        assert_eq!(status["input_watts"], 400);
        assert_eq!(status["output_watts"], 120);
        assert_eq!(status["device"], "E1500");
        assert_eq!(status["online"], true);
        assert!(status.get("battery_percentage").is_none());

        let listed = device_summary(&device, Some(device.online));
        assert_eq!(listed["name"], "E1500");
        assert!(listed.get("auth_key").is_none());
        assert!(device_summary(&device, None)["online"].is_null());
    }

    #[test]
    fn set_device_selection_requires_a_single_match() {
        let devices = vec![
            Device {
                device_name: "E1500 North".into(),
                device_key: "AA11".into(),
                ..Device::default()
            },
            Device {
                device_name: "E1500 South".into(),
                device_key: "BB22".into(),
                ..Device::default()
            },
        ];
        assert!(select_one_device(devices.clone(), None).is_err());
        assert!(select_one_device(devices.clone(), Some("E1500")).is_err());
        assert_eq!(
            select_one_device(devices, Some("north"))
                .unwrap()
                .device_key,
            "AA11"
        );
    }

    #[test]
    fn writes_require_an_action_and_property_value() {
        let empty = Cli::try_parse_from(["pecron", "set"]).unwrap();
        assert!(validate_set(empty.command.as_ref().unwrap()).is_err());
        assert!(Cli::try_parse_from(["pecron", "set", "--property", "ac_switch_hm"]).is_err());
        let selected =
            Cli::try_parse_from(["pecron", "set", "--device", "E1500", "--ac", "off"]).unwrap();
        assert!(validate_set(selected.command.as_ref().unwrap()).is_ok());
    }

    #[test]
    fn password_argument_debug_output_is_redacted() {
        let password = "sample-password-never-print";
        let secret = password.parse::<SecretArg>().unwrap();
        assert!(!format!("{secret:?}").contains(password));
    }

    #[test]
    fn raw_command_output_redacts_nested_credentials_and_preserves_unknown_fields() {
        let raw = serde_json::json!({
            "deviceData": {"deviceKey": "device-1", "auth_key": "local-secret"},
            "customizeTslInfo": [{"code": "future_sensor", "value": 17}],
            "account": {"email": "operator@example.invalid", "refresh_token": "token-secret"}
        });
        let safe = safe_raw_output(&raw);

        assert_eq!(safe["deviceData"]["deviceKey"], "device-1");
        assert_eq!(safe["deviceData"]["auth_key"], "[REDACTED]");
        assert_eq!(safe["customizeTslInfo"][0]["value"], 17);
        assert_eq!(safe["account"]["email"], "[REDACTED]");
        assert_eq!(safe["account"]["refresh_token"], "[REDACTED]");
        let serialized = serde_json::to_string(&safe).unwrap();
        assert!(!serialized.contains("local-secret"));
        assert!(!serialized.contains("operator@example.invalid"));
        assert!(!serialized.contains("token-secret"));
    }

    #[test]
    fn set_parser_keeps_one_explicit_tsl_property_selection() {
        assert!(matches!(
            Cli::try_parse_from([
                "pecron",
                "set",
                "--device",
                "E1500",
                "--property",
                "ac_switch_hm",
                "--value",
                "true"
            ])
            .unwrap()
            .command,
            Some(Command::Set {
                property: Some(_),
                ..
            })
        ));
    }
}

#[cfg(test)]
mod monitor_poll_interval_warning_tests {
    use super::load_config_optional;
    use super::{
        Cli, Command, dispatch, report_monitor_poll_advisory, validate_monitor_poll_interval,
    };
    use crate::{AppConfig, ConfigDevice, TransportMode};
    use clap::Parser;

    #[test]
    fn poll_interval_warning_cli_cadence_entrypoint_status_cadence_setup_matches_floor_and_recommendation_boundaries()
     {
        let mut warnings = Vec::new();
        assert!(
            report_monitor_poll_advisory(TransportMode::Automatic, 62, |message| {
                warnings.push(message.to_owned());
            })
            .is_err()
        );
        assert!(warnings.is_empty());

        for seconds in [63, 69] {
            report_monitor_poll_advisory(TransportMode::Automatic, seconds, |message| {
                warnings.push(message.to_owned());
            })
            .unwrap();
        }
        assert_eq!(warnings.len(), 2);
        assert!(warnings[0].contains("63 seconds"));
        assert!(warnings[1].contains("69 seconds"));
        assert!(
            warnings
                .iter()
                .all(|warning| warning.contains("recommends at least 70 seconds"))
        );

        report_monitor_poll_advisory(TransportMode::Automatic, 70, |message| {
            warnings.push(message.to_owned());
        })
        .unwrap();
        assert_eq!(warnings.len(), 2);
    }

    #[test]
    fn local_only_poll_below_cloud_floor_is_allowed_without_advisory() {
        let mut warnings = Vec::new();
        report_monitor_poll_advisory(TransportMode::LocalOnly, 1, |message| {
            warnings.push(message.to_owned());
        })
        .unwrap();
        assert!(warnings.is_empty());

        report_monitor_poll_advisory(TransportMode::MqttOnly, 1, |message| {
            warnings.push(message.to_owned());
        })
        .unwrap();
        assert!(warnings.is_empty());
    }

    #[test]
    fn cli_cadence_entrypoint_status_cadence_setup_dashboard_validation_checks_bounds_and_floor() {
        let mut warnings = Vec::new();
        for seconds in [0, 62, 86_401] {
            assert!(
                validate_monitor_poll_interval(TransportMode::Automatic, seconds, |message| {
                    warnings.push(message.to_owned())
                })
                .is_err()
            );
        }
        assert!(warnings.is_empty());
        for seconds in [63, 69] {
            validate_monitor_poll_interval(TransportMode::Automatic, seconds, |message| {
                warnings.push(message.to_owned())
            })
            .unwrap();
        }
        validate_monitor_poll_interval(TransportMode::Automatic, 70, |_| {}).unwrap();
        assert_eq!(warnings.len(), 2);
        assert!(
            warnings
                .iter()
                .all(|warning| warning.contains("recommends at least 70"))
        );
        validate_monitor_poll_interval(TransportMode::LocalOnly, 1, |_| {}).unwrap();
        assert!(validate_monitor_poll_interval(TransportMode::LocalOnly, 86_401, |_| {}).is_err());
    }

    #[test]
    fn cli_cadence_entrypoint_status_cadence_setup_one_shot_accepts_a_saved_interval_below_the_continuous_floor()
     {
        let config_path = std::env::temp_dir().join(format!(
            "pecron-cli-one-shot-poll-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&config_path, "transport: automatic\npoll_interval: 62\n").unwrap();
        let cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--mode",
            "cloud",
            "status",
        ])
        .unwrap();

        assert!(matches!(
            cli.command.as_ref(),
            Some(Command::Status { watch: false })
        ));
        let config = load_config_optional(&cli).unwrap().unwrap();
        assert_eq!(config.poll_interval, 62);
        std::fs::remove_file(config_path).unwrap();

        let invalid_path = std::env::temp_dir().join(format!(
            "pecron-cli-one-shot-invalid-poll-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&invalid_path, "transport: automatic\npoll_interval: 0\n").unwrap();
        let invalid = Cli::try_parse_from([
            "pecron",
            "--config",
            invalid_path.to_str().unwrap(),
            "status",
        ])
        .unwrap();
        assert!(load_config_optional(&invalid).is_err());
        std::fs::remove_file(invalid_path).unwrap();
    }

    #[test]
    fn cli_cadence_entrypoint_status_cadence_setup_one_shot_uses_only_an_internal_policy_floor() {
        use super::monitor_policy_poll_seconds;

        let one_shot = monitor_policy_poll_seconds(62, TransportMode::CloudOnly, false, false);
        assert_eq!(one_shot, 63);
        assert!(
            crate::transport::selection::TransportPolicy::new(
                TransportMode::CloudOnly,
                std::time::Duration::from_secs(one_shot)
            )
            .is_ok()
        );
        assert!(
            crate::monitor::MonitorPolicy::new(
                std::time::Duration::from_secs(one_shot),
                TransportMode::CloudOnly
            )
            .is_ok()
        );

        assert_eq!(
            monitor_policy_poll_seconds(62, TransportMode::LocalOnly, false, false),
            62
        );
        assert_eq!(
            monitor_policy_poll_seconds(62, TransportMode::CloudOnly, true, false),
            62
        );
        assert_eq!(
            monitor_policy_poll_seconds(62, TransportMode::CloudOnly, true, true),
            62
        );
        assert!(
            crate::transport::selection::TransportPolicy::new(
                TransportMode::CloudOnly,
                std::time::Duration::from_secs(62)
            )
            .is_err()
        );
    }

    #[cfg(feature = "tui")]
    #[test]
    fn cli_cadence_entrypoint_status_cadence_setup_tui_load_keeps_invalid_saved_value_for_editor() {
        for cadence in [0, 62, 86_401] {
            let config_path = std::env::temp_dir().join(format!(
                "pecron-cli-tui-setup-invalid-cadence-{}-{cadence}.yaml",
                std::process::id()
            ));
            std::fs::write(
                &config_path,
                format!("transport: automatic\npoll_interval: {cadence}\n"),
            )
            .unwrap();
            let cli = Cli::try_parse_from([
                "pecron",
                "--config",
                config_path.to_str().unwrap(),
                "tui",
                "--setup",
            ])
            .unwrap();

            let config = load_config_optional(&cli).unwrap().unwrap();
            assert_eq!(config.poll_interval, cadence);
            std::fs::remove_file(config_path).unwrap();
        }
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn cli_cadence_entrypoint_status_cadence_setup_one_shot_dispatch_does_not_enforce_continuous_floor()
     {
        let config_path = std::env::temp_dir().join(format!(
            "pecron-cli-one-shot-dispatch-{}.yaml",
            std::process::id()
        ));
        let config = AppConfig {
            poll_interval: 62,
            devices: vec![ConfigDevice {
                product_key: "SYNTHETIC-PK".into(),
                device_key: "SYNTHETIC-DK".into(),
                name: "Synthetic device".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        std::fs::write(&config_path, serde_norway::to_string(&config).unwrap()).unwrap();
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "status",
        ])
        .unwrap();
        // Keep this command contract independent of a developer's cloud
        // credential environment; it must not contact Pecron.
        cli.email = None;
        cli.password = None;

        let error = dispatch(cli).await.unwrap_err().to_string();
        std::fs::remove_file(config_path).unwrap();
        assert!(
            error.contains("usable source"),
            "unexpected result: {error}"
        );
        assert!(!error.contains("63-second Pecron floor"));
    }

    #[tokio::test]
    async fn poll_interval_warning_cli_cadence_entrypoint_status_cadence_setup_continuous_floor_fails_before_authentication()
     {
        let config_path = std::env::temp_dir().join(format!(
            "pecron-cli-poll-preflight-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&config_path, "transport: local_only\npoll_interval: 1\n").unwrap();
        let cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--mode",
            "cloud",
            "--email",
            "owner@example.invalid",
            "--password",
            "synthetic-password",
            "monitor",
        ])
        .unwrap();

        let result = dispatch(cli).await;
        std::fs::remove_file(config_path).unwrap();
        let error = result.unwrap_err().to_string();
        assert!(error.contains("cloud poll interval"));
        assert!(error.contains("63-second Pecron floor"));
    }

    #[tokio::test]
    async fn poll_interval_warning_cli_cadence_entrypoint_status_cadence_setup_explicit_local_mode_overrides_saved_cloud_floor()
     {
        let config_path = std::env::temp_dir().join(format!(
            "pecron-cli-local-poll-override-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&config_path, "transport: automatic\npoll_interval: 62\n").unwrap();
        let cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--mode",
            "local",
            "monitor",
        ])
        .unwrap();

        let result = dispatch(cli).await;
        std::fs::remove_file(config_path).unwrap();
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("no devices are available")
        );
    }

    #[cfg(feature = "tui")]
    #[test]
    fn cli_cadence_entrypoint_status_cadence_setup_refresh_override_does_not_replace_the_saved_interval()
     {
        let config_path = std::env::temp_dir().join(format!(
            "pecron-cli-tui-poll-override-{}.yaml",
            std::process::id()
        ));
        std::fs::write(&config_path, "transport: automatic\npoll_interval: 62\n").unwrap();
        let cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "tui",
            "--refresh-seconds",
            "70",
        ])
        .unwrap();

        let config = load_config_optional(&cli).unwrap().unwrap();
        std::fs::remove_file(config_path).unwrap();
        assert_eq!(config.poll_interval, 62);
    }
}

#[cfg(test)]
mod setup_workflow_tests {
    use std::{
        collections::HashMap,
        fs, io,
        net::SocketAddr,
        sync::{
            Arc,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use clap::Parser;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        task::JoinHandle,
    };
    use url::Url;

    use super::{
        Cli, CloudRecoveryController, CloudRecoveryInputs, ManagedControlCatalog,
        MonitorRunOutcome, MonitorTestHooks, SetupConfigOptions, apply_lan_discoveries,
        cached_tsl_catalog, cached_tsl_properties, cli_devices, finalize_cloud_startup_devices,
        managed_rule_mqtt_session, monitor_device_selection, parse_ipv4_subnet,
        prepare_setup_config, run_monitor_mode, run_setup_with_prompt, save_setup_config,
        setup_account_devices,
    };
    use crate::{
        AppConfig, CloudRestControlBackend, CloudRestControlSession, ConfigDevice, ConfigRegion,
        ConfigStore, Device, Monitor, MonitorDevice, MonitorPolicy, MqttStatusCache, PecronError,
        PropertyValue, Region, Result, SecretString, TransportCoordinator, TransportKind,
        TransportMode, TransportPolicy, TslProperty,
        cloud::fallback::CloudRecoveryCooldown,
        cloud_auth::CloudClient,
        transport::selection::{SourceObservation, StatusSource},
    };

    #[cfg(feature = "cloud-mqtt")]
    use crate::CloudMqttControlBackend;

    static NEXT_SETUP_DIR: AtomicU64 = AtomicU64::new(0);

    #[derive(Default)]
    struct FakeIntegrationSetup {
        choices: std::collections::VecDeque<Option<bool>>,
        values: std::collections::VecDeque<Option<&'static str>>,
        fields: Vec<(String, bool)>,
    }

    impl super::SetupIntegrationInput for FakeIntegrationSetup {
        async fn configure(&mut self, _: &str, _: &str) -> Result<Option<bool>> {
            Ok(self
                .choices
                .pop_front()
                .expect("unexpected integration question"))
        }
        async fn field(&mut self, label: &str, secret: bool) -> Result<Option<SecretString>> {
            self.fields.push((label.to_owned(), secret));
            Ok(self
                .values
                .pop_front()
                .expect("unexpected integration field")
                .map(SecretString::new))
        }
    }

    #[tokio::test]
    async fn setup_optional_integrations_preserve_existing_configuration_on_skip_and_enable() {
        let mut config = AppConfig::default();
        let mut skip = FakeIntegrationSetup {
            choices: [Some(false), Some(false)].into(),
            values: [Some("")].into(),
            ..FakeIntegrationSetup::default()
        };
        assert!(
            super::configure_setup_integrations(&mut config, &mut skip)
                .await
                .unwrap()
        );
        assert!(!config.alerts.telegram.enabled);
        assert!(!config.home_assistant.enabled);
        assert_eq!(skip.fields.len(), 1);

        config.home_assistant.mqtt_host = Some("  ".into());
        let mut input = FakeIntegrationSetup {
            choices: [Some(true), Some(true)].into(),
            values: [
                Some("18"),
                Some(" synthetic-bot-token "),
                Some("-1234"),
                Some(""),
                Some("mqtt-user"),
                Some("synthetic-mqtt-password"),
            ]
            .into(),
            ..FakeIntegrationSetup::default()
        };
        assert!(
            super::configure_setup_integrations(&mut config, &mut input)
                .await
                .unwrap()
        );
        let masked: Vec<_> = input
            .fields
            .iter()
            .filter(|(_, secret)| *secret)
            .map(|(label, _)| label.as_str())
            .collect();
        assert_eq!(
            masked,
            [
                "Telegram bot token (blank keeps saved token)",
                "Home Assistant MQTT password (optional)"
            ]
        );
        assert!(config.alerts.telegram.enabled);
        assert_eq!(config.alerts.low_battery_percent, Some(18));
        assert_eq!(
            config
                .alerts
                .telegram
                .bot_token
                .as_ref()
                .unwrap()
                .expose_secret(),
            "synthetic-bot-token"
        );
        assert_eq!(config.alerts.telegram.chat_id.as_deref(), Some("-1234"));
        assert!(config.home_assistant.enabled);
        assert_eq!(
            config.home_assistant.mqtt_host.as_deref(),
            Some("localhost")
        );
        assert_eq!(
            config.home_assistant.mqtt_username.as_deref(),
            Some("mqtt-user")
        );
        assert_eq!(
            config
                .home_assistant
                .mqtt_password
                .as_ref()
                .unwrap()
                .expose_secret(),
            "synthetic-mqtt-password"
        );
        let debug = format!("{config:?}");
        assert!(!debug.contains("synthetic-bot-token"));
        assert!(!debug.contains("synthetic-mqtt-password"));

        let dir = setup_temp_dir();
        let store = ConfigStore::new(dir.join("config.yaml"));
        store.save(&config).unwrap();
        let mut reloaded = store.load().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(store.path()).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(dir).unwrap();
        let before_skip = serde_json::to_value(&reloaded).unwrap();
        let mut skip = FakeIntegrationSetup {
            choices: [Some(false), Some(false)].into(),
            values: [Some("")].into(),
            ..FakeIntegrationSetup::default()
        };
        assert!(
            super::configure_setup_integrations(&mut reloaded, &mut skip)
                .await
                .unwrap()
        );
        assert_eq!(serde_json::to_value(reloaded).unwrap(), before_skip);
    }

    #[tokio::test]
    async fn setup_optional_integrations_preserve_existing_configuration_on_cancel_and_invalid_input()
     {
        let mut config = AppConfig::default();
        let before = serde_json::to_value(&config).unwrap();
        for (choices, values, error_fragment) in [
            (
                [Some(true), Some(true)],
                vec![Some("25"), Some("bot-token"), Some("-1234"), None],
                None,
            ),
            (
                [Some(false), Some(false)],
                vec![Some("101")],
                Some("battery threshold"),
            ),
            (
                [Some(true), Some(false)],
                vec![Some(""), Some(""), Some("chat-id")],
                Some("bot_token"),
            ),
            (
                [Some(false), Some(true)],
                vec![Some(""), Some(""), Some(""), Some("mqtt-password")],
                Some("requires a username"),
            ),
            (
                [Some(false), Some(true)],
                vec![Some(""), Some("mqtt://broker:1883")],
                Some("hostname or IP"),
            ),
        ] {
            let mut input = FakeIntegrationSetup {
                choices: choices.into(),
                values: values.into(),
                ..FakeIntegrationSetup::default()
            };
            let result = super::configure_setup_integrations(&mut config, &mut input).await;
            if let Some(expected) = error_fragment {
                let diagnostic = format!("{:?}", result.unwrap_err());
                assert!(diagnostic.contains(expected));
                assert!(!diagnostic.contains("mqtt-password"));
            } else {
                assert!(!result.unwrap());
            }
            assert_eq!(serde_json::to_value(&config).unwrap(), before);
        }

        config.home_assistant.mqtt_host = Some("old-broker".into());
        config.home_assistant.mqtt_username = Some("old-user".into());
        config.home_assistant.mqtt_password = Some(SecretString::new("old-password"));
        config.home_assistant.mqtt_port = Some(8884);
        config.home_assistant.mqtt_tls = true;
        let mut change_broker = FakeIntegrationSetup {
            choices: [Some(false), Some(true)].into(),
            values: [Some(""), Some("new-broker"), Some(""), Some("")].into(),
            ..FakeIntegrationSetup::default()
        };
        assert!(
            super::configure_setup_integrations(&mut config, &mut change_broker)
                .await
                .unwrap()
        );
        assert_eq!(
            config.home_assistant.mqtt_host.as_deref(),
            Some("new-broker")
        );
        assert!(config.home_assistant.mqtt_username.is_none());
        assert!(config.home_assistant.mqtt_password.is_none());
        assert_eq!(config.home_assistant.mqtt_port, Some(8884));
        assert!(config.home_assistant.mqtt_tls);
    }

    #[cfg(feature = "cloud-mqtt")]
    type MonitorTestPublishes = Arc<tokio::sync::Mutex<Vec<(String, Vec<u8>, u8)>>>;

    #[cfg(feature = "cloud-mqtt")]
    #[derive(Clone)]
    struct RecoveryTestMqttConnector {
        published: MonitorTestPublishes,
        connects: Arc<AtomicUsize>,
        disconnects: Arc<AtomicUsize>,
        events: tokio::sync::mpsc::UnboundedSender<crate::MqttConnectionEvent>,
        pending_events: Arc<
            tokio::sync::Mutex<
                Option<tokio::sync::mpsc::UnboundedReceiver<crate::MqttConnectionEvent>>,
            >,
        >,
    }

    #[cfg(feature = "cloud-mqtt")]
    impl Default for RecoveryTestMqttConnector {
        fn default() -> Self {
            let (events, pending_events) = tokio::sync::mpsc::unbounded_channel();
            Self {
                published: Arc::new(tokio::sync::Mutex::new(Vec::new())),
                connects: Arc::new(AtomicUsize::new(0)),
                disconnects: Arc::new(AtomicUsize::new(0)),
                events,
                pending_events: Arc::new(tokio::sync::Mutex::new(Some(pending_events))),
            }
        }
    }

    #[cfg(feature = "cloud-mqtt")]
    struct RecoveryTestMqttConnection {
        connected: bool,
        published: MonitorTestPublishes,
        disconnects: Arc<AtomicUsize>,
        events: tokio::sync::mpsc::UnboundedReceiver<crate::MqttConnectionEvent>,
    }

    #[cfg(feature = "cloud-mqtt")]
    #[async_trait]
    impl crate::MqttConnector for RecoveryTestMqttConnector {
        async fn connect(
            &self,
            _config: &crate::CloudMqttConfig,
        ) -> Result<Box<dyn crate::MqttConnection>> {
            self.connects.fetch_add(1, Ordering::SeqCst);
            let events = self
                .pending_events
                .lock()
                .await
                .take()
                .expect("recovery test connector has one active session");
            Ok(Box::new(RecoveryTestMqttConnection {
                connected: false,
                published: self.published.clone(),
                disconnects: self.disconnects.clone(),
                events,
            }))
        }
    }

    #[cfg(feature = "cloud-mqtt")]
    #[async_trait]
    impl crate::MqttConnection for RecoveryTestMqttConnection {
        async fn next_event(&mut self) -> Result<crate::MqttConnectionEvent> {
            if !self.connected {
                self.connected = true;
                Ok(crate::MqttConnectionEvent::Connected)
            } else {
                self.events.recv().await.ok_or_else(|| {
                    PecronError::Transport("recovery test MQTT event channel closed".into())
                })
            }
        }

        async fn subscribe(&mut self, _topic: &str, _qos: u8) -> Result<()> {
            Ok(())
        }

        fn try_publish(
            &mut self,
            topic: &str,
            payload: &[u8],
            qos: u8,
        ) -> crate::MqttPublishAdmission {
            self.published
                .try_lock()
                .expect("fake publisher is not contended")
                .push((topic.to_owned(), payload.to_vec(), qos));
            crate::MqttPublishAdmission::Accepted
        }

        async fn publish(&mut self, topic: &str, payload: Vec<u8>, qos: u8) -> Result<()> {
            self.published
                .lock()
                .await
                .push((topic.to_owned(), payload, qos));
            Ok(())
        }

        async fn disconnect(&mut self) -> Result<()> {
            self.disconnects.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    fn setup_temp_dir() -> std::path::PathBuf {
        std::env::temp_dir().join(format!(
            "pecron-setup-workflow-{}-{}",
            std::process::id(),
            NEXT_SETUP_DIR.fetch_add(1, Ordering::Relaxed)
        ))
    }

    #[test]
    fn setup_lan_subnet_input_is_bounded_to_small_ipv4_ranges() {
        let subnet = parse_ipv4_subnet("192.168.4.77/24").unwrap();
        assert_eq!(subnet.to_string(), "192.168.4.77/24");
        assert!(parse_ipv4_subnet("10.0.0.0/16").is_err());
        assert!(parse_ipv4_subnet("fd00::/64").is_err());
    }

    #[test]
    fn setup_applies_only_authenticated_lan_matches_to_bound_devices() {
        let mut config = AppConfig {
            devices: vec![
                ConfigDevice {
                    device_key: "DK-ONE".into(),
                    ..ConfigDevice::default()
                },
                ConfigDevice {
                    device_key: "DK-TWO".into(),
                    ..ConfigDevice::default()
                },
            ],
            ..AppConfig::default()
        };
        apply_lan_discoveries(
            &mut config,
            vec![
                ("dk-one".into(), "192.168.1.60".parse().unwrap()),
                ("not-selected".into(), "192.168.1.61".parse().unwrap()),
            ],
        );
        assert_eq!(
            config.devices[0].lan_ip.unwrap().to_string(),
            "192.168.1.60"
        );
        assert!(config.devices[1].lan_ip.is_none());
    }

    #[cfg(feature = "ble")]
    #[test]
    fn setup_applies_ble_suffix_match_and_enables_local_transport() {
        let mut config = AppConfig {
            devices: vec![ConfigDevice {
                device_key: "ACD9296AD469".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        super::apply_ble_discoveries(
            &mut config,
            vec![crate::transport::ble::BleAdvertisement {
                address: "AA:BB:CC:DD:EE:69".into(),
                name: "QUEC_BLE_D469".into(),
                rssi: Some(-50),
            }],
            false,
        )
        .unwrap();
        assert_eq!(
            config.devices[0].ble_address.as_deref(),
            Some("AA:BB:CC:DD:EE:69")
        );
        assert_eq!(config.devices[0].ble_enabled, Some(true));
    }

    #[cfg(feature = "tui")]
    #[derive(Default)]
    struct FakeTuiLocalDiscovery {
        choices: std::collections::VecDeque<Option<bool>>,
        manual: std::collections::VecDeque<Option<Option<std::net::IpAddr>>>,
        lan: Option<Result<Vec<(String, std::net::IpAddr)>>>,
        #[cfg(feature = "ble")]
        ble: Option<Result<Vec<crate::transport::ble::BleAdvertisement>>>,
        prompts: Vec<String>,
        results: Vec<String>,
    }

    #[cfg(feature = "tui")]
    impl super::TuiLocalSetup for FakeTuiLocalDiscovery {
        async fn scan_choice(&mut self, transport: &str) -> Result<Option<bool>> {
            self.prompts.push(transport.to_owned());
            Ok(self.choices.pop_front().expect("unexpected choice prompt"))
        }
        async fn manual_address(&mut self, name: &str) -> Result<Option<Option<std::net::IpAddr>>> {
            self.prompts.push(name.to_owned());
            Ok(self.manual.pop_front().expect("unexpected address prompt"))
        }
        async fn scan_lan(
            &mut self,
            devices: &[ConfigDevice],
        ) -> Result<Vec<(String, std::net::IpAddr)>> {
            assert!(
                devices
                    .iter()
                    .all(|device| device.lan_ip.is_none() && device.local_auth_key().is_some())
            );
            self.lan.take().expect("unexpected LAN scan")
        }
        #[cfg(feature = "ble")]
        async fn scan_ble(&mut self) -> Result<Vec<crate::transport::ble::BleAdvertisement>> {
            self.ble.take().expect("unexpected BLE scan")
        }
        async fn show_scan_result(&mut self, transport: &str, message: &str) -> Result<bool> {
            self.results.push(format!("{transport} {message}"));
            Ok(true)
        }
    }

    #[cfg(feature = "tui")]
    fn discovery_setup_fixture() -> AppConfig {
        let key = SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==");
        AppConfig {
            transport: TransportMode::WifiOnly,
            devices: vec![
                ConfigDevice {
                    product_key: "PK".into(),
                    device_key: "DK-0001".into(),
                    lan_ip: Some("192.168.1.60".parse().unwrap()),
                    ble_address: Some("AA:BB:CC:DD:EE:01".into()),
                    auth_key: Some(key.clone()),
                    ..ConfigDevice::default()
                },
                ConfigDevice {
                    product_key: "PK".into(),
                    device_key: "DK-0002".into(),
                    auth_key: Some(key.clone()),
                    ..ConfigDevice::default()
                },
                ConfigDevice {
                    product_key: "PK".into(),
                    device_key: "DK-0003".into(),
                    ble_enabled: Some(false),
                    auth_key: Some(key),
                    ..ConfigDevice::default()
                },
            ],
            ..AppConfig::default()
        }
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn tui_setup_local_choices_skip_and_manual_address_for_every_lan_outcome() {
        let manual = "192.168.1.70".parse().unwrap();
        let discovered = "192.168.1.71".parse().unwrap();
        for response in [
            None,
            Some(Ok(Vec::new())),
            Some(Err(PecronError::Transport("fake LAN scan failed".into()))),
            Some(Ok(vec![
                ("DK-0001".into(), "192.168.1.99".parse().unwrap()),
                ("DK-0002".into(), discovered),
            ])),
        ] {
            let attempted = response.is_some();
            let matched = matches!(&response, Some(Ok(found)) if !found.is_empty());
            let mut config = discovery_setup_fixture();
            let mut ui = FakeTuiLocalDiscovery {
                choices: [Some(attempted)].into(),
                manual: if matched {
                    [Some(Some(manual))].into()
                } else {
                    [Some(None), Some(Some(manual))].into()
                },
                lan: response,
                ..FakeTuiLocalDiscovery::default()
            };
            assert!(
                super::configure_tui_local_transports(&mut config, false, &mut ui)
                    .await
                    .unwrap()
            );
            assert!(ui.manual.is_empty());
            assert!(ui.lan.is_none());
            assert_eq!(ui.results.len(), usize::from(attempted));
            assert_eq!(
                config.devices[0].lan_ip,
                Some("192.168.1.60".parse().unwrap())
            );
            assert_eq!(config.devices[1].lan_ip, matched.then_some(discovered));
            assert_eq!(config.devices[2].lan_ip, Some(manual));
        }
    }

    #[cfg(all(feature = "tui", feature = "ble"))]
    #[tokio::test]
    async fn tui_setup_local_choices_skip_and_manual_address_honor_ble_policy_and_cancel() {
        let mut config = discovery_setup_fixture();
        config.transport = TransportMode::Automatic;
        let mut ui = FakeTuiLocalDiscovery {
            choices: [Some(false), Some(true)].into(),
            manual: [Some(None), Some(None)].into(),
            ble: Some(Ok(vec![
                crate::transport::ble::BleAdvertisement {
                    address: "AA:BB:CC:DD:EE:99".into(),
                    name: "QUEC_BLE_0001".into(),
                    rssi: None,
                },
                crate::transport::ble::BleAdvertisement {
                    address: "AA:BB:CC:DD:EE:02".into(),
                    name: "QUEC_BLE_0002".into(),
                    rssi: None,
                },
                crate::transport::ble::BleAdvertisement {
                    address: "AA:BB:CC:DD:EE:03".into(),
                    name: "QUEC_BLE_0003".into(),
                    rssi: None,
                },
            ])),
            ..FakeTuiLocalDiscovery::default()
        };
        assert!(
            super::configure_tui_local_transports(&mut config, false, &mut ui)
                .await
                .unwrap()
        );
        assert_eq!(ui.prompts, ["Wi-Fi LAN", "DK-0002", "DK-0003", "Bluetooth"]);
        assert_eq!(ui.results.len(), 1);
        assert!(ui.results[0].contains("matched 1"));
        assert_eq!(
            config.devices[0].ble_address.as_deref(),
            Some("AA:BB:CC:DD:EE:01")
        );
        assert_eq!(
            config.devices[1].ble_address.as_deref(),
            Some("AA:BB:CC:DD:EE:02")
        );
        assert_eq!(config.devices[2].ble_enabled, Some(false));
        assert!(config.devices[2].ble_address.is_none());

        config.transport = TransportMode::BleOnly;
        let mut ui = FakeTuiLocalDiscovery::default();
        assert!(
            super::configure_tui_local_transports(&mut config, true, &mut ui)
                .await
                .unwrap()
        );
        assert!(ui.prompts.is_empty());

        for scan in [false, true] {
            let mut config = discovery_setup_fixture();
            config.transport = TransportMode::BleOnly;
            let mut ui = FakeTuiLocalDiscovery {
                choices: [Some(scan)].into(),
                ble: scan.then(|| Err(PecronError::Transport("fake BLE scan failed".into()))),
                ..FakeTuiLocalDiscovery::default()
            };
            assert!(
                super::configure_tui_local_transports(&mut config, false, &mut ui)
                    .await
                    .unwrap()
            );
            assert_eq!(ui.prompts, ["Bluetooth"]);
            assert!(ui.ble.is_none());
            assert_eq!(ui.results.len(), usize::from(scan));
            assert!(config.devices[1].ble_address.is_none());
            assert_eq!(
                config.devices[0].ble_address.as_deref(),
                Some("AA:BB:CC:DD:EE:01")
            );
        }

        let dir = setup_temp_dir();
        let path = dir.join("config.yaml");
        let store = ConfigStore::new(&path);
        let mut config = discovery_setup_fixture();
        store.save(&config).unwrap();
        let before = fs::read(&path).unwrap();
        let mut ui = FakeTuiLocalDiscovery {
            choices: [Some(false)].into(),
            manual: [Some(Some("192.168.1.70".parse().unwrap())), None].into(),
            ..FakeTuiLocalDiscovery::default()
        };
        if super::configure_tui_local_transports(&mut config, false, &mut ui)
            .await
            .unwrap()
        {
            store.save(&config).unwrap();
        }
        assert_eq!(fs::read(&path).unwrap(), before);
        fs::remove_dir_all(dir).unwrap();
    }

    #[cfg(feature = "ble")]
    #[test]
    fn managed_ble_explicit_disable_wins_over_saved_address_during_setup_scan() {
        let mut config = AppConfig {
            devices: vec![ConfigDevice {
                device_key: "ACD9296AD469".into(),
                ble_address: Some("AA:BB:CC:DD:EE:01".into()),
                ble_enabled: Some(false),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        super::apply_ble_discoveries(
            &mut config,
            vec![crate::transport::ble::BleAdvertisement {
                address: "AA:BB:CC:DD:EE:69".into(),
                name: "QUEC_BLE_D469".into(),
                rssi: Some(-50),
            }],
            false,
        )
        .unwrap();
        assert_eq!(config.devices[0].ble_enabled, Some(false));
        assert_eq!(
            config.devices[0].ble_address.as_deref(),
            Some("AA:BB:CC:DD:EE:01")
        );
    }

    async fn read_request(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 1024];
        loop {
            let count = stream.read(&mut chunk).await?;
            if count == 0 {
                break;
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
                    break;
                }
            }
        }
        Ok(bytes)
    }

    async fn mock_api(responses: Vec<&'static str>) -> (Url, JoinHandle<Vec<Vec<u8>>>) {
        mock_api_statuses(responses.into_iter().map(|body| (200, body)).collect()).await
    }

    #[tokio::test]
    async fn managed_local_init_fetches_missing_readonly_auth_key_in_cli() {
        const VALID: &str = r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#;
        let mut responses = vec![
            (404, "{}"),
            (200, r#"{"code":200,"data":{"authKey":"malformed"}}"#),
            (200, VALID),
        ];
        if cfg!(feature = "ble") {
            responses.push((200, VALID));
        }
        let (endpoint, server) = mock_api_statuses(responses).await;
        let unauthenticated = tokio::sync::Mutex::new(CloudClient::with_test_endpoint(
            Region::US,
            endpoint.clone(),
        ));
        let mut cloud = CloudClient::with_test_endpoint(Region::US, endpoint);
        cloud.set_test_access_token("synthetic-access-token");
        let cloud = tokio::sync::Mutex::new(cloud);
        let mut selected = [
            "missing",
            "malformed",
            "good",
            "cached",
            "unbound",
            "ble-only",
            "disabled",
        ]
        .into_iter()
        .map(|key| {
            let configured = ConfigDevice {
                product_key: "old-product".into(),
                device_key: key.into(),
                lan_ip: (!matches!(key, "ble-only" | "disabled"))
                    .then(|| "192.0.2.10".parse().unwrap()),
                ble_address: Some("AA:BB:CC:DD:EE:FF".into()),
                ble_enabled: Some(key != "disabled"),
                auth_key: match key {
                    "cached" => Some(SecretString::new("BwcHBwcHBwcHBwcHBwcHBw==")),
                    "missing" => Some(SecretString::new("")),
                    _ => None,
                },
                ..Default::default()
            };
            (
                Device {
                    product_key: "current-product".into(),
                    device_key: key.into(),
                    ..Default::default()
                },
                Some(configured),
                key != "unbound",
            )
        })
        .collect::<Vec<_>>();

        for (mode, client) in [
            (TransportMode::Automatic, None),
            (TransportMode::Automatic, Some(&unauthenticated)),
            (TransportMode::RestOnly, Some(&cloud)),
            (TransportMode::LocalOnly, Some(&cloud)),
        ] {
            super::fetch_monitor_local_auth_keys(&mut selected, mode, false, client).await;
        }
        super::fetch_monitor_local_auth_keys(
            &mut selected[5..],
            TransportMode::Automatic,
            true,
            Some(&cloud),
        )
        .await;
        assert!(selected.iter().all(|(device, configured, _)| {
            configured.as_ref().unwrap().local_auth_key().is_some()
                == (device.device_key == "cached")
        }));

        super::fetch_monitor_local_auth_keys(
            &mut selected,
            TransportMode::Automatic,
            false,
            Some(&cloud),
        )
        .await;
        let configured = |index: usize| selected[index].1.as_ref().unwrap();
        for index in [0, 1, 4, 6] {
            assert!(configured(index).local_auth_key().is_none());
        }
        assert_eq!(
            configured(3).auth_key.as_ref().unwrap().expose_secret(),
            "BwcHBwcHBwcHBwcHBwcHBw=="
        );
        assert_eq!(
            configured(2).auth_key.as_ref().unwrap().expose_secret(),
            "MDEyMzQ1Njc4OWFiY2RlZg=="
        );
        assert_eq!(configured(5).auth_key.is_some(), cfg!(feature = "ble"));
        let wifi = super::build_cli_wifi_control_backend(
            &selected[2].0,
            configured(2),
            &HashMap::new(),
            crate::WifiSessionCoordinator::new(configured(2).lan_ip),
        )
        .unwrap();
        assert!(wifi.is_some());

        let requests = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        let expected = if cfg!(feature = "ble") {
            &(["missing", "malformed", "good", "ble-only"])[..]
        } else {
            &(["missing", "malformed", "good"])[..]
        };
        assert_eq!(requests.len(), expected.len());
        for (request, key) in requests.iter().zip(expected) {
            let request = String::from_utf8_lossy(request);
            assert!(request.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
            assert!(request.ends_with(&format!("pk=current-product&dk={key}")));
        }
    }

    #[tokio::test]
    async fn cli_monitor_signal_interrupts_wait_and_cleans_up_during_startup_login() {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Url::parse(&format!("http://{}", server.local_addr().unwrap())).unwrap();
        let absent =
            std::env::temp_dir().join(format!("pecron-no-config-{}.yaml", uuid::Uuid::new_v4()));
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            absent.to_str().unwrap(),
            "--mode",
            "rest",
            "--email",
            "fixture@example.invalid",
            "--password",
            "synthetic-password",
            "status",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);
        let (stop, stop_rx) = tokio::sync::watch::channel(false);
        cli.test_monitor_hooks = Some(automatic_recovery_test_hooks(
            stop_rx,
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicU64::new(0)),
            CloudRestControlSession::default(),
            #[cfg(feature = "cloud-mqtt")]
            crate::CloudMqttControlSession::default(),
            #[cfg(feature = "cloud-mqtt")]
            Arc::new(RecoveryTestMqttConnector::default()),
        ));
        let task = tokio::spawn(async move {
            run_monitor_mode(&cli, false, false, false, None, false, false).await
        });
        let (mut socket, _) = tokio::time::timeout(Duration::from_secs(1), server.accept())
            .await
            .unwrap()
            .unwrap();
        let request = read_request(&mut socket).await.unwrap();
        assert!(String::from_utf8_lossy(&request).contains("emailPwdLogin"));
        stop.send(true).unwrap();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            MonitorRunOutcome::Complete(None)
        ));
    }

    #[tokio::test]
    async fn cli_device_exact_match_precedes_substring_candidates() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const DEVICES: &str = r#"{"code":200,"data":[
            {"productKey":"P1","deviceKey":"DKEY","deviceName":"Main Station"},
            {"productKey":"P2","deviceKey":"Other","deviceName":"backup DKEY"},
            {"productKey":"P3","deviceKey":"Third","deviceName":"DKEY"}
        ]}"#;

        let config = AppConfig {
            devices: [
                ("P1", "DKEY", "Garage"),
                ("P2", "Other", "Garage shelves"),
                ("P3", "Third", "Twin"),
            ]
            .into_iter()
            .map(|(product_key, device_key, name)| ConfigDevice {
                product_key: product_key.into(),
                device_key: device_key.into(),
                name: name.into(),
                ..ConfigDevice::default()
            })
            .collect(),
            ..AppConfig::default()
        };
        for (filter, expected_key) in [
            ("  dkEy  ", "DKEY"),
            ("  gArAgE ", "DKEY"),
            (" backup DKEY ", "Other"),
            ("shelves", "Other"),
        ] {
            let (endpoint, server) = mock_api(vec![DEVICES]).await;
            let mut cloud = CloudClient::with_test_endpoint(Region::US, endpoint);
            cloud.set_test_access_token("synthetic-token");
            let cli = Cli::try_parse_from(["pecron", "--device", filter, "controls"]).unwrap();
            let devices = cli_devices(&cli, Some(&config), Some(&Arc::new(cloud)))
                .await
                .unwrap();
            assert_eq!(devices.len(), 1, "{filter}");
            assert_eq!(devices[0].device.device_key, expected_key, "{filter}");
            assert!(devices[0].account_bound);
            assert_eq!(server.await.unwrap().len(), 1);
        }

        let (endpoint, server) = mock_api(vec![DEVICES]).await;
        let mut cloud = CloudClient::with_test_endpoint(Region::US, endpoint);
        cloud.set_test_access_token("synthetic-token");
        let bound = cloud.get_devices().await.unwrap();
        assert_eq!(server.await.unwrap().len(), 1);
        assert_eq!(
            super::filter_devices(bound.clone(), Some(" dkey ")).unwrap()[0].device_key,
            "DKEY"
        );
        let mut duplicate = bound.clone();
        duplicate[1].device_key = "dkey".into();
        assert!(matches!(
            super::filter_devices(duplicate, Some("Dkey")),
            Err(PecronError::InvalidInput(_))
        ));
        assert_eq!(super::filter_devices(bound, Some("key")).unwrap().len(), 3);

        let mut ambiguous_config = config;
        ambiguous_config.devices[0].name = "Twin".into();
        let path = std::env::temp_dir().join(format!(
            "pecron-exact-selection-{}.yaml",
            uuid::Uuid::new_v4()
        ));
        crate::ConfigStore::new(&path)
            .save(&ambiguous_config)
            .unwrap();
        for (filter, error_text) in [
            (" twin ", "more than one exact"),
            ("missing", "no configured or bound device matches"),
            ("key", "must select one device"),
        ] {
            let (endpoint, server) = mock_api(vec![LOGIN, DEVICES]).await;
            let mut cli = Cli::try_parse_from([
                "pecron",
                "--config",
                path.to_str().unwrap(),
                "--device",
                filter,
                "--email",
                "synthetic@example.invalid",
                "--password",
                "synthetic-password",
                "--mode",
                "rest",
                "--yes",
                "set",
                "--ac",
                "on",
            ])
            .unwrap();
            cli.test_endpoint = Some(endpoint);
            let error = super::run_set(&cli).await.unwrap_err();
            assert!(error.to_string().contains(error_text), "{filter}: {error}");
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), 2);
            assert!(String::from_utf8_lossy(&requests[0]).contains("emailPwdLogin"));
            assert!(String::from_utf8_lossy(&requests[1]).contains("userDeviceList"));
        }
        fs::remove_file(path).unwrap();
    }

    #[tokio::test]
    async fn cli_oneshot_switch_reports_fresh_ac_dc_state() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const DEVICES: &str =
            r#"{"code":200,"data":[{"productKey":"pk","deviceKey":"DK","deviceName":"Fixture"}]}"#;
        const TSL: &str = r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":40,"dataType":"BOOL","subType":"RW"},{"code":"dc_switch_hm","id":38,"dataType":"BOOL","subType":"RW"}]}}"#;
        for status in [
            Some(
                r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"ac_switch_hm","resourceValce":false,"dataType":"BOOL"},{"resourceCode":"dc_switch_hm","resourceValce":true,"dataType":"BOOL"}]}}"#,
            ),
            Some(r#"{"code":200,"data":{"customizeTslInfo":[]}}"#),
            None,
        ] {
            let mut responses = vec![LOGIN, DEVICES, TSL, r#"{"code":200}"#, r#"{"code":200}"#];
            responses.extend(status);
            let (endpoint, server) = mock_api(responses).await;
            let config = setup_temp_dir().join("missing.yaml");
            let mut args = vec![
                "pecron",
                "--config",
                config.to_str().unwrap(),
                "--device",
                "DK",
                "--email",
                "fixture@example.invalid",
                "--password",
                "synthetic-password",
                "--mode",
                "rest",
                "--yes",
            ];
            if status.is_none() {
                args.push("--json");
            }
            args.extend(["set", "--dc", "off", "--ac", "on"]);
            let mut cli = Cli::try_parse_from(args).unwrap();
            cli.test_endpoint = Some(endpoint);
            tokio::time::timeout(Duration::from_secs(5), super::run_set(&cli))
                .await
                .unwrap()
                .unwrap();
            let requests = tokio::time::timeout(Duration::from_secs(1), server)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(requests.len(), if status.is_some() { 6 } else { 5 });
            for (index, data) in [
                (3, r#"[{"ac_switch_hm":true}]"#),
                (4, r#"[{"dc_switch_hm":false}]"#),
            ] {
                let request = String::from_utf8_lossy(&requests[index]);
                assert!(request.starts_with("POST /v2/binding/enduserapi/batchControlDevice "));
                let body: serde_json::Value =
                    serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
                assert_eq!(body["data"], data);
            }
            if status.is_some() {
                let request = String::from_utf8_lossy(&requests[5]);
                assert!(
                    request.starts_with("GET /v2/binding/enduserapi/getDeviceBusinessAttributes?")
                );
                assert!(request.contains("pk=pk") && request.contains("dk=DK"));
            }
        }
        assert_eq!(
            super::observed_switches_line("DK", Some(false), Some(true)),
            "DK observed after write AC=OFF DC=ON"
        );
        assert_eq!(
            super::observed_switches_line("DK", None, None),
            "DK observed after write AC=unavailable DC=unavailable"
        );
    }

    #[tokio::test]
    async fn control_aliases_honor_numeric_tsl_and_preserve_rest_bool_in_cli() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const DEVICE: &str =
            r#"{"code":200,"data":[{"productKey":"pk","deviceKey":"DK","deviceName":"Fixture"}]}"#;
        for (valid, catalog) in [
            (
                true,
                r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":47,"dataType":"INT","subType":"RW"},{"code":"dc_switch_hm","id":48,"dataType":"ENUM","subType":"RW"}]}}"#,
            ),
            (
                false,
                r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":47,"dataType":"INT","subType":"RW"},{"code":"dc_switch_hm","id":48,"dataType":"TEXT","subType":"RW"}]}}"#,
            ),
        ] {
            let mut responses = vec![LOGIN, DEVICE, catalog, r#"{"code":200}"#];
            if valid {
                responses.push(r#"{"code":200}"#);
            }
            let (endpoint, mut server) = mock_api(responses).await;
            let config = setup_temp_dir().join("missing.yaml");
            let mut cli = Cli::try_parse_from([
                "pecron",
                "--config",
                config.to_str().unwrap(),
                "--device",
                "DK",
                "--email",
                "fixture@example.invalid",
                "--password",
                "synthetic-password",
                "--mode",
                "rest",
                "--yes",
                "--json",
                "set",
                "--ac",
                "on",
                "--dc",
                "off",
            ])
            .unwrap();
            cli.test_endpoint = Some(endpoint);
            let result = tokio::time::timeout(Duration::from_secs(5), super::run_set(&cli))
                .await
                .unwrap();
            if valid {
                result.unwrap();
                let requests = server.await.unwrap();
                for (index, expected) in [
                    (3, r#"[{"ac_switch_hm":true}]"#),
                    (4, r#"[{"dc_switch_hm":false}]"#),
                ] {
                    let request = String::from_utf8_lossy(&requests[index]);
                    assert!(request.starts_with("POST /v2/binding/enduserapi/batchControlDevice "));
                    let data: serde_json::Value =
                        serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
                    assert_eq!(data["data"], expected);
                }
            } else {
                assert!(matches!(result, Err(PecronError::InvalidInput(_))));
                assert!(
                    tokio::time::timeout(Duration::from_millis(50), &mut server)
                        .await
                        .is_err(),
                    "rejecting DC must not send the earlier AC command"
                );
                server.abort();
                let _ = server.await;
            }
        }
    }

    async fn mock_api_statuses(
        responses: Vec<(u16, &'static str)>,
    ) -> (Url, JoinHandle<Vec<Vec<u8>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address: SocketAddr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                requests.push(read_request(&mut stream).await.unwrap());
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
        (Url::parse(&format!("http://{address}")).unwrap(), task)
    }

    async fn mock_automatic_recovery_api() -> (
        Url,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
        JoinHandle<Vec<Vec<u8>>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (recovery_login_seen_tx, recovery_login_seen_rx) = tokio::sync::oneshot::channel();
        let (release_recovery_login_tx, release_recovery_login_rx) =
            tokio::sync::oneshot::channel();
        let (cloud_status_seen_tx, cloud_status_seen_rx) = tokio::sync::oneshot::channel();
        let (stop_server_tx, mut stop_server_rx) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            let mut login_count = 0;
            let mut recovery_login_seen_tx = Some(recovery_login_seen_tx);
            let mut release_recovery_login_rx = Some(release_recovery_login_rx);
            let mut cloud_status_seen_tx = Some(cloud_status_seen_tx);

            'server: loop {
                let accepted = tokio::select! {
                    _ = &mut stop_server_rx => break 'server,
                    accepted = listener.accept() => accepted,
                };
                let (mut stream, _) = accepted.unwrap();
                let request = read_request(&mut stream).await.unwrap();
                let request_text = String::from_utf8_lossy(&request).to_ascii_lowercase();
                requests.push(request);
                let body = if request_text.contains("emailpwdlogin") {
                    login_count += 1;
                    if login_count == 1 {
                        r#"{"code":5001,"msg":"synthetic login failure"}"#
                    } else {
                        if let Some(sender) = recovery_login_seen_tx.take() {
                            let _ = sender.send(());
                        }
                        let release = release_recovery_login_rx
                            .as_mut()
                            .expect("recovery login release is available");
                        tokio::select! {
                            _ = &mut stop_server_rx => break 'server,
                            _ = release => {}
                        }
                        r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9."}}}"#
                    }
                } else if request_text.contains("getdevicebindinginfo") {
                    r#"{"code":200,"data":{}}"#
                } else if request_text.contains("userdevicelist") {
                    r#"{"code":200,"data":{"list":[{"productKey":"canonical-pk","deviceKey":"dk","deviceName":"Garage E300","onlineStatus":"1"}]}}"#
                } else if request_text.contains("producttsl") {
                    r#"{"code":200,"data":{"tslJson":"{\"properties\":[{\"code\":\"battery_percentage\",\"id\":1,\"name\":\"Battery\",\"dataType\":\"INT\",\"subType\":\"R\"},{\"code\":\"ac_switch_hm\",\"id\":47,\"name\":\"AC switch\",\"dataType\":\"BOOL\",\"subType\":\"RW\"}]}"}}"#
                } else if request_text.contains("getdevicebusinessattributes") {
                    if let Some(sender) = cloud_status_seen_tx.take() {
                        let _ = sender.send(());
                    }
                    r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88","dataType":"INT"}]}}"#
                } else if request_text.contains("batchcontroldevice") {
                    r#"{"code":200,"data":{"successList":[{"data":{"productKey":"canonical-pk","deviceKey":"dk"}}],"failureList":[]}}"#
                } else {
                    panic!("unexpected fake Pecron API request: {request_text}");
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            requests
        });
        (
            endpoint,
            recovery_login_seen_rx,
            release_recovery_login_tx,
            cloud_status_seen_rx,
            stop_server_tx,
            server,
        )
    }

    fn automatic_recovery_test_config(local_auth_key: Option<&str>) -> AppConfig {
        AppConfig {
            email: Some("synthetic@example.invalid".into()),
            password: Some(SecretString::new("synthetic-password")),
            cloud_retry_interval: 1,
            devices: vec![ConfigDevice {
                product_key: "stale-pk".into(),
                device_key: "dk".into(),
                name: "Garage E300".into(),
                auth_key: local_auth_key.map(SecretString::new),
                lan_ip: Some("192.0.2.10".parse().unwrap()),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        }
    }

    fn automatic_recovery_test_hooks(
        shutdown: tokio::sync::watch::Receiver<bool>,
        local_reads: Arc<AtomicUsize>,
        recovery_elapsed: Arc<AtomicU64>,
        rest_control_session: CloudRestControlSession,
        #[cfg(feature = "cloud-mqtt")] mqtt_control_session: crate::CloudMqttControlSession,
        #[cfg(feature = "cloud-mqtt")] mqtt_connector: Arc<dyn crate::MqttConnector>,
    ) -> MonitorTestHooks {
        MonitorTestHooks {
            poll_interval: Duration::from_millis(20),
            recovery_elapsed,
            shutdown,
            local_status_source: Arc::new(CountedEmptyWifiStatusSource { reads: local_reads }),
            rest_control_session,
            #[cfg(feature = "cloud-mqtt")]
            mqtt_control_session,
            #[cfg(feature = "cloud-mqtt")]
            mqtt_connector,
            #[cfg(feature = "cloud-mqtt")]
            mqtt_cache_observer: Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    async fn wait_for_automatic_local_reads(
        task: &mut JoinHandle<Result<MonitorRunOutcome>>,
        shutdown: &tokio::sync::watch::Sender<bool>,
        reads: &AtomicUsize,
        minimum: usize,
    ) {
        let reads_arrived = tokio::time::timeout(Duration::from_secs(2), async {
            while reads.load(Ordering::SeqCst) < minimum {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        if reads_arrived.is_ok() {
            return;
        }
        let _ = shutdown.send(true);
        match tokio::time::timeout(Duration::from_secs(2), task).await {
            Ok(Ok(Err(error))) => panic!("monitor exited before local polls: {error:?}"),
            Ok(Ok(Ok(_))) => panic!("monitor stopped normally before local polls arrived"),
            Ok(Err(error)) => panic!("monitor task panicked before local polls: {error}"),
            Err(_) => panic!(
                "monitor remained active without local polls (observed {})",
                reads.load(Ordering::SeqCst)
            ),
        }
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test]
    async fn automatic_cloud_recovery_cli_keeps_local_polls_live_then_attaches_rest_and_mqtt_controls()
     {
        let (
            endpoint,
            mut recovery_login_seen,
            release_recovery_login,
            mut cloud_status_seen,
            stop_server,
            server,
        ) = mock_automatic_recovery_api().await;
        let config_path = setup_temp_dir().with_extension("yaml");
        fs::write(
            &config_path,
            serde_norway::to_string(&automatic_recovery_test_config(Some(
                "BwcHBwcHBwcHBwcHBwcHBw==",
            )))
            .unwrap(),
        )
        .unwrap();
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--mode",
            "auto",
            "monitor",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);

        let local_reads = Arc::new(AtomicUsize::new(0));
        let recovery_elapsed = Arc::new(AtomicU64::new(0));
        let rest_session = CloudRestControlSession::default();
        let mqtt_session = managed_rule_mqtt_session(None);
        let mqtt_connector = RecoveryTestMqttConnector::default();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        cli.test_monitor_hooks = Some(automatic_recovery_test_hooks(
            shutdown_rx,
            local_reads.clone(),
            recovery_elapsed.clone(),
            rest_session.clone(),
            mqtt_session.clone(),
            Arc::new(mqtt_connector.clone()),
        ));
        let mqtt_cache_observer = cli
            .test_monitor_hooks
            .as_ref()
            .expect("recovery test hooks are installed")
            .mqtt_cache_observer
            .clone();
        let mqtt_inbound_events = mqtt_connector.events.clone();
        let mqtt_disconnects = mqtt_connector.disconnects.clone();

        // Both managed control routes are constructed before recovery, as they
        // are by the real CLI, and must become usable through their shared
        // replaceable sessions after the controller commits.
        let device = Device {
            product_key: "stale-pk".into(),
            device_key: "dk".into(),
            device_name: "Garage E300".into(),
            ..Device::default()
        };
        let property = TslProperty {
            datapoint_id: Some(47),
            code: "ac_switch_hm".into(),
            name: "AC switch".into(),
            data_type: "BOOL".into(),
            sub_type: "RW".into(),
            writable: true,
            specs: None,
            enum_values: Vec::new(),
            int_spec: None,
        };
        let rest_router = crate::ControlRouter::new(vec![Arc::new(
            CloudRestControlBackend::new_for_session(rest_session),
        )]);
        let mqtt_router = crate::ControlRouter::new(vec![Arc::new(
            CloudMqttControlBackend::new_for_device_session(
                mqtt_session.clone(),
                &device,
                HashMap::from([("ac_switch_hm".to_owned(), 47)]),
            )
            .unwrap(),
        )]);

        let mut monitor_task = tokio::spawn(async move {
            run_monitor_mode(&cli, true, false, false, None, false, false).await
        });
        wait_for_automatic_local_reads(&mut monitor_task, &shutdown_tx, &local_reads, 3).await;
        let reads_before_boundary = local_reads.load(Ordering::SeqCst);
        recovery_elapsed.store(999_000_000, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(1), async {
            while local_reads.load(Ordering::SeqCst) <= reads_before_boundary {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("monitor observes a local poll with the fake clock just before cooldown");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut recovery_login_seen)
                .await
                .is_err(),
            "recovery must remain blocked at 999 ms of a one-second cooldown"
        );
        recovery_elapsed.store(1_000_000_000, Ordering::SeqCst);

        tokio::time::timeout(Duration::from_secs(1), &mut recovery_login_seen)
            .await
            .expect("recovery becomes eligible at the exact one-second boundary")
            .expect("fake API reports the recovery login request");
        let reads_while_probe_stalled = local_reads.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            local_reads.load(Ordering::SeqCst) > reads_while_probe_stalled,
            "local monitoring must continue while recovery phase one is stalled"
        );

        release_recovery_login
            .send(())
            .expect("recovery API is still waiting for its success response");
        tokio::time::timeout(Duration::from_secs(3), &mut cloud_status_seen)
            .await
            .expect("recovered REST source begins polling")
            .expect("fake API observes the recovered REST status request");
        tokio::time::timeout(Duration::from_secs(3), async {
            while mqtt_connector.connects.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("recovered MQTT runtime connects through the injected connector");

        let mqtt_cache = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Some(cache) = mqtt_cache_observer.lock().await.clone() {
                    break cache;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("monitor exposes its shared MQTT cache to the lifecycle contract");
        let mqtt_cache_cursor = mqtt_cache.subscribe();
        mqtt_inbound_events
            .send(crate::MqttConnectionEvent::Message {
                topic: "q/2/d/qdcanonical-pkdk/bus_".into(),
                payload: br#"{"data":{"kv":{"battery_percentage":88,"voltage":12.4}}}"#.to_vec(),
            })
            .expect("recovered fake broker accepts inbound telemetry");
        let inbound = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Some(observation) = mqtt_cache_cursor.read("dk").await.observation {
                    break observation;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("recovered MQTT bus telemetry reaches the monitor-visible cache");
        assert_eq!(inbound.values["battery_percentage"], serde_json::json!(88));
        assert_eq!(inbound.values["voltage"], serde_json::json!(12.4));

        let rest_write = rest_router
            .set(&device, &property, PropertyValue::Bool(true), false)
            .await
            .unwrap();
        assert_eq!(rest_write.transport, TransportKind::CloudRest);
        let mqtt_write = mqtt_router
            .set(&device, &property, PropertyValue::Bool(true), false)
            .await
            .unwrap();
        assert_eq!(mqtt_write.transport, TransportKind::CloudMqtt);
        tokio::time::timeout(Duration::from_secs(1), async {
            while mqtt_connector.published.lock().await.is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the prebuilt MQTT control route publishes through recovered cloud state");
        let published = mqtt_connector.published.lock().await;
        let publications = published
            .iter()
            .map(|(topic, payload, qos)| {
                let frame = crate::protocol::parse_unstuffed_packet(payload).unwrap();
                let fields = crate::protocol::parse_fields(&frame.payload)
                    .unwrap()
                    .into_iter()
                    .map(|field| field.id)
                    .collect::<Vec<_>>();
                (topic, frame.command, fields, qos)
            })
            .collect::<Vec<_>>();
        assert!(
            publications
                .iter()
                .all(|(topic, _, _, _)| *topic == "q/1/d/qdcanonical-pkdk/bus"),
            "all MQTT operations target the recovered canonical device: {publications:?}"
        );
        assert!(
            publications
                .iter()
                .any(|(_, command, fields, _)| *command == 0x0011 && fields.is_empty()),
            "recovered MQTT status source requests a fresh status packet: {publications:?}"
        );
        assert_eq!(
            publications
                .iter()
                .filter(|(_, command, fields, _)| *command == 0x0013 && fields == &[47])
                .count(),
            1,
            "one explicit control write uses the recovered TSL datapoint: {publications:?}"
        );

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(3), &mut monitor_task)
            .await
            .expect("monitor shuts down after the host requests it")
            .unwrap()
            .unwrap();
        assert_eq!(
            mqtt_disconnects.load(Ordering::SeqCst),
            1,
            "monitor shutdown invokes graceful MQTT connection disconnect exactly once"
        );
        assert!(
            rest_router
                .set(&device, &property, PropertyValue::Bool(false), false)
                .await
                .is_err(),
            "shutdown clears the recovered REST control session"
        );
        assert!(
            mqtt_router
                .set(&device, &property, PropertyValue::Bool(false), false)
                .await
                .is_err(),
            "shutdown clears the recovered MQTT control session"
        );
        stop_server.send(()).unwrap();
        let requests = server.await.unwrap();
        fs::remove_file(config_path).unwrap();

        let rendered = requests
            .iter()
            .map(|request| String::from_utf8_lossy(request).to_ascii_lowercase())
            .collect::<Vec<_>>();
        assert_eq!(
            rendered
                .iter()
                .filter(|request| request.contains("emailpwdlogin"))
                .count(),
            2,
            "startup fails once, then one post-cooldown recovery login succeeds"
        );
        assert!(
            rendered
                .iter()
                .any(|request| request.contains("userdevicelist"))
        );
        assert!(
            rendered
                .iter()
                .any(|request| request.contains("producttsl"))
        );
        let rest_request = rendered
            .iter()
            .find(|request| request.contains("batchcontroldevice"))
            .expect("REST control uses the recovered account session");
        assert!(rest_request.contains("canonical-pk"));
    }

    #[tokio::test]
    async fn automatic_cloud_recovery_cli_shutdown_cancels_a_stalled_phase_one_probe() {
        let (
            endpoint,
            mut recovery_login_seen,
            _release_recovery_login,
            _cloud_status_seen,
            stop_server,
            server,
        ) = mock_automatic_recovery_api().await;
        let config_path = setup_temp_dir().with_extension("yaml");
        fs::write(
            &config_path,
            serde_norway::to_string(&automatic_recovery_test_config(Some(
                "BwcHBwcHBwcHBwcHBwcHBw==",
            )))
            .unwrap(),
        )
        .unwrap();
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--mode",
            "auto",
            "monitor",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);
        let local_reads = Arc::new(AtomicUsize::new(0));
        let recovery_elapsed = Arc::new(AtomicU64::new(0));
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let rest_session = CloudRestControlSession::default();
        #[cfg(feature = "cloud-mqtt")]
        let mqtt_session = managed_rule_mqtt_session(None);
        cli.test_monitor_hooks = Some(automatic_recovery_test_hooks(
            shutdown_rx,
            local_reads.clone(),
            recovery_elapsed.clone(),
            rest_session.clone(),
            #[cfg(feature = "cloud-mqtt")]
            mqtt_session,
            #[cfg(feature = "cloud-mqtt")]
            Arc::new(RecoveryTestMqttConnector::default()),
        ));

        let mut monitor_task = tokio::spawn(async move {
            run_monitor_mode(&cli, true, false, false, None, false, false).await
        });
        wait_for_automatic_local_reads(&mut monitor_task, &shutdown_tx, &local_reads, 3).await;
        let reads_before_boundary = local_reads.load(Ordering::SeqCst);
        recovery_elapsed.store(999_000_000, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(1), async {
            while local_reads.load(Ordering::SeqCst) <= reads_before_boundary {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("monitor observes the pre-boundary fake clock");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut recovery_login_seen)
                .await
                .is_err(),
            "recovery login is not started before the cooldown boundary"
        );
        recovery_elapsed.store(1_000_000_000, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(1), &mut recovery_login_seen)
            .await
            .expect("the exact cooldown boundary makes recovery eligible")
            .expect("the stalled recovery login reaches the fake API");
        let reads_during_probe = local_reads.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(local_reads.load(Ordering::SeqCst) > reads_during_probe);

        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(3), &mut monitor_task)
            .await
            .expect("shutdown cancels the in-flight cloud login instead of waiting for its HTTP timeout")
            .unwrap()
            .unwrap();
        stop_server.send(()).unwrap();
        let requests = server.await.unwrap();
        fs::remove_file(config_path).unwrap();
        let rendered = requests
            .iter()
            .map(|request| String::from_utf8_lossy(request).to_ascii_lowercase())
            .collect::<Vec<_>>();
        assert_eq!(
            rendered
                .iter()
                .filter(|request| request.contains("emailpwdlogin"))
                .count(),
            2
        );
        assert!(
            !rendered
                .iter()
                .any(|request| request.contains("userdevicelist")),
            "canceled phase one must not resolve or commit any cloud account state"
        );
    }

    #[tokio::test]
    async fn automatic_cloud_recovery_cli_rejects_incomplete_local_fallback_after_auth_failure() {
        let (endpoint, server) =
            mock_api(vec![r#"{"code":5001,"msg":"synthetic login failure"}"#]).await;
        let config_path = setup_temp_dir().with_extension("yaml");
        fs::write(
            &config_path,
            serde_norway::to_string(&automatic_recovery_test_config(None)).unwrap(),
        )
        .unwrap();
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--mode",
            "auto",
            "monitor",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);

        let result = run_monitor_mode(&cli, true, false, false, None, false, false).await;
        fs::remove_file(config_path).unwrap();
        assert!(matches!(
            result,
            Err(PecronError::Authentication {
                code: Some(5001),
                ..
            })
        ));
        let requests = server.await.unwrap();
        assert_eq!(
            requests.len(),
            1,
            "non-retryable auth failure is not retried"
        );
        assert!(String::from_utf8_lossy(&requests[0]).contains("emailPwdLogin"));
    }

    #[tokio::test]
    async fn automatic_cloud_recovery_cli_explicit_local_mode_never_logs_in_or_retries() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let config_path = setup_temp_dir().with_extension("yaml");
        fs::write(
            &config_path,
            serde_norway::to_string(&automatic_recovery_test_config(Some(
                "BwcHBwcHBwcHBwcHBwcHBw==",
            )))
            .unwrap(),
        )
        .unwrap();
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--mode",
            "local",
            "monitor",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);
        let local_reads = Arc::new(AtomicUsize::new(0));
        let recovery_elapsed = Arc::new(AtomicU64::new(0));
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let rest_session = CloudRestControlSession::default();
        #[cfg(feature = "cloud-mqtt")]
        let mqtt_session = managed_rule_mqtt_session(None);
        cli.test_monitor_hooks = Some(automatic_recovery_test_hooks(
            shutdown_rx,
            local_reads.clone(),
            recovery_elapsed.clone(),
            rest_session,
            #[cfg(feature = "cloud-mqtt")]
            mqtt_session,
            #[cfg(feature = "cloud-mqtt")]
            Arc::new(RecoveryTestMqttConnector::default()),
        ));
        let mut monitor_task = tokio::spawn(async move {
            run_monitor_mode(&cli, true, false, false, None, false, false).await
        });
        wait_for_automatic_local_reads(&mut monitor_task, &shutdown_tx, &local_reads, 2).await;
        let reads_before_due_time = local_reads.load(Ordering::SeqCst);
        recovery_elapsed.store(2_000_000_000, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(1), async {
            while local_reads.load(Ordering::SeqCst) <= reads_before_due_time {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("forced local mode remains active beyond the cloud retry deadline");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), listener.accept())
                .await
                .is_err(),
            "forced local mode must not initiate cloud login even after the retry deadline"
        );
        shutdown_tx.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(2), &mut monitor_task)
            .await
            .expect("forced local monitor exits on shutdown")
            .unwrap()
            .unwrap();
        drop(listener);
        fs::remove_file(config_path).unwrap();
        assert!(local_reads.load(Ordering::SeqCst) >= 2);
    }

    struct EmptyWifiStatusSource;

    #[async_trait]
    impl StatusSource for EmptyWifiStatusSource {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }

        async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
            Ok(None)
        }
    }

    struct CountedEmptyWifiStatusSource {
        reads: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl StatusSource for CountedEmptyWifiStatusSource {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }

        async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
    }

    #[tokio::test]
    async fn monitor_mode_cloud_recovery_probe_is_cancellable_and_keeps_local_polling() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let (request_seen_sender, request_seen_receiver) = tokio::sync::oneshot::channel();
        let (release_server_sender, release_server_receiver) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = [0; 2048];
            let _ = stream.read(&mut request).await.unwrap();
            let _ = request_seen_sender.send(());
            let _ = release_server_receiver.await;
        });

        let configured = ConfigDevice {
            product_key: "stale-pk".into(),
            device_key: "dk".into(),
            name: "E300LFP".into(),
            auth_key: Some(SecretString::new("local-auth")),
            lan_ip: Some("192.0.2.10".parse().unwrap()),
            ..ConfigDevice::default()
        };
        let device = Device {
            product_key: "stale-pk".into(),
            device_key: "dk".into(),
            device_name: "E300LFP".into(),
            ..Device::default()
        };
        let policy =
            TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
        let monitor = Monitor::new(
            MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
            vec![MonitorDevice::new(
                device.clone(),
                Arc::new(
                    TransportCoordinator::new(
                        policy,
                        "E300LFP",
                        vec![Arc::new(EmptyWifiStatusSource)],
                    )
                    .unwrap(),
                ),
            )],
        )
        .unwrap();
        let cache = Arc::new(MqttStatusCache::default());
        let mut controller = CloudRecoveryController::new(CloudRecoveryInputs {
            region: Region::US,
            email: "synthetic@example.invalid".into(),
            password: SecretString::new("synthetic-password"),
            mode: TransportMode::RestOnly,
            selected: vec![(device.clone(), Some(configured), false)],
            tsl_by_device: HashMap::new(),
            rest_control_session: crate::CloudRestControlSession::default(),
            mqtt_control_session: managed_rule_mqtt_session(None),
            cache: cache.clone(),
            cloud_availability: cache.cloud_availability(),
            recovery_cooldown: CloudRecoveryCooldown::new(Duration::ZERO),
        });
        controller.test_endpoint = Some(endpoint);
        let controller = Arc::new(tokio::sync::Mutex::new(controller));
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        let recovery_task = {
            let controller = controller.clone();
            let monitor = monitor.clone();
            tokio::spawn(async move {
                controller
                    .lock()
                    .await
                    .try_recover_cancellable(&monitor, Some(shutdown_receiver))
                    .await
            })
        };

        tokio::time::timeout(Duration::from_secs(2), request_seen_receiver)
            .await
            .expect("recovery begins its cloud probe")
            .expect("mock server observed the login request");
        let local_snapshot = tokio::time::timeout(Duration::from_millis(250), monitor.poll_once())
            .await
            .expect("local polling is not held behind the cloud probe")
            .unwrap();
        assert!(local_snapshot.devices[0].telemetry.is_none());

        let _ = shutdown.send(true);
        assert!(
            !tokio::time::timeout(Duration::from_secs(1), recovery_task)
                .await
                .expect("shutdown cancels a stalled cloud probe")
                .expect("recovery task joins")
        );
        let controller = controller.lock().await;
        assert!(controller.recovered_client.is_none());
        assert!(controller.recovery_state.is_unplanned_fallback());
        let _ = release_server_sender.send(());
        server.await.unwrap();
    }

    struct RecoveryLocalStatusSource(crate::transport::selection::StatusTsl);

    #[async_trait]
    impl StatusSource for RecoveryLocalStatusSource {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }

        async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
            use crate::protocol::{TtlvField, TtlvValue, fields_to_map};

            let fields = [
                TtlvField {
                    id: 1,
                    value: TtlvValue::Number(80.0),
                },
                TtlvField {
                    id: 40,
                    value: TtlvValue::Bool(false),
                },
                TtlvField {
                    id: 731,
                    value: TtlvValue::Bool(true),
                },
            ];
            let values = fields_to_map(&fields, Some(&self.0.snapshot().controls))?;
            Ok(Some(SourceObservation::now(values)))
        }
    }

    #[tokio::test]
    async fn recovered_cloud_hydrates_missing_readonly_local_routes_in_cli() {
        struct ExistingBle;

        #[async_trait]
        impl StatusSource for ExistingBle {
            fn kind(&self) -> TransportKind {
                TransportKind::Ble
            }

            async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
                Ok(Some(SourceObservation::now(
                    serde_json::json!({"voltage": 52, "battery_percentage": 80})
                        .as_object()
                        .unwrap()
                        .clone(),
                )))
            }
        }

        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const ACCOUNT: &str = r#"{"code":200,"data":{"list":[{"productKey":"corrected-pk","deviceKey":"DK","deviceName":"E300LFP"}]}}"#;
        const TSL: &str = r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","name":"AC switch","id":42,"dataType":"BOOL","subType":"RW"}]}}"#;
        for (key_response, cached, should_attach) in [
            (
                Some(r#"{"code":200,"data":{"authKey":"MDEyMzQ1Njc4OWFiY2RlZg=="}}"#),
                false,
                true,
            ),
            (
                Some(r#"{"code":200,"data":{"authKey":"malformed"}}"#),
                false,
                false,
            ),
            (None, true, true),
        ] {
            let mut responses = vec![
                LOGIN,
                r#"{"code":500,"message":"binding temporarily unavailable"}"#,
                ACCOUNT,
            ];
            responses.extend(key_response);
            responses.push(TSL);
            let (endpoint, server) = mock_api(responses).await;
            let device = Device {
                product_key: "stale-pk".into(),
                device_key: "dk".into(),
                product_name: "E300LFP".into(),
                ..Device::default()
            };
            let configured = ConfigDevice {
                product_key: device.product_key.clone(),
                device_key: device.device_key.clone(),
                lan_ip: Some("192.0.2.1".parse().unwrap()),
                ble_enabled: Some(false),
                ble_address: Some("AA:BB:CC:DD:EE:FF".into()),
                auth_key: cached.then(|| SecretString::new("BwcHBwcHBwcHBwcHBwcHBw==")),
                ..ConfigDevice::default()
            };
            let interval = Duration::from_secs(70);
            let coordinator = Arc::new(
                TransportCoordinator::new(
                    TransportPolicy::new(TransportMode::Automatic, interval).unwrap(),
                    "E300LFP",
                    vec![Arc::new(ExistingBle)],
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
                Some(TransportKind::Ble)
            );
            let cache = Arc::new(MqttStatusCache::default());
            let mut recovery = CloudRecoveryController::new(CloudRecoveryInputs {
                region: Region::US,
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                mode: TransportMode::Automatic,
                selected: vec![(device, Some(configured), false)],
                tsl_by_device: HashMap::new(),
                rest_control_session: crate::CloudRestControlSession::default(),
                mqtt_control_session: managed_rule_mqtt_session(None),
                cache: cache.clone(),
                cloud_availability: cache.cloud_availability(),
                recovery_cooldown: CloudRecoveryCooldown::new(Duration::ZERO),
            });
            recovery.test_endpoint = Some(endpoint);
            #[cfg(feature = "cloud-mqtt")]
            {
                recovery.test_mqtt_connector = Some(Arc::new(RecoveryTestMqttConnector::default()));
            }
            recovery.local_recovery = Some(super::CliLocalRecovery {
                #[cfg(feature = "ble")]
                no_ble: true,
                lan_address_persister: None,
                executor: None,
            });
            assert!(recovery.try_recover(&monitor).await);
            assert!(coordinator.has_status_source(TransportKind::Ble).await);
            assert!(
                coordinator
                    .has_status_source(TransportKind::CloudRest)
                    .await
            );
            assert_eq!(
                coordinator.has_status_source(TransportKind::Wifi).await,
                should_attach
            );
            assert!(
                coordinator
                    .status_tsl()
                    .snapshot()
                    .controls
                    .contains_key(&42)
            );
            assert_eq!(
                recovery.selected[0].1.as_ref().unwrap().auth_key.is_some(),
                cached
            );
            assert!(!recovery.try_recover(&monitor).await);
            recovery.stop().await;

            let requests = tokio::time::timeout(Duration::from_secs(2), server)
                .await
                .unwrap()
                .unwrap();
            let key_requests: Vec<_> = requests
                .iter()
                .map(|bytes| String::from_utf8_lossy(bytes))
                .filter(|request| request.contains("AuthKey"))
                .collect();
            assert_eq!(key_requests.len(), usize::from(key_response.is_some()));
            if let Some(request) = key_requests.first() {
                assert!(request.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
                assert!(request.ends_with("pk=corrected-pk&dk=DK"));
            }
        }
    }

    #[tokio::test]
    async fn cloud_recovery_refreshes_local_status_mappings_when_live_catalog_is_unavailable() {
        for (product_list, expected_switch) in [
            (
                r#"{"code":200,"data":{"list":[{"productKey":"cached-pk","deviceKey":"dk","deviceName":"E300LFP"}]}}"#,
                true,
            ),
            (
                r#"{"code":200,"data":{"list":[{"productKey":"corrected-pk","deviceKey":"dk","deviceName":"E300LFP"}]}}"#,
                false,
            ),
        ] {
            let (endpoint, server) = mock_api(vec![
                r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
                r#"{"code":500,"message":"binding service unavailable"}"#,
                product_list,
                r#"{"code":404,"message":"catalog unavailable"}"#,
            ])
            .await;
            let device = Device {
                product_key: "cached-pk".into(),
                device_key: "dk".into(),
                ..Device::default()
            };
            let cached = vec![
                TslProperty::from_api(&serde_json::json!({
                    "code": "ac_switch_hm", "id": 731, "dataType": "BOOL", "subType": "RW"
                }))
                .unwrap(),
            ];
            let status_tsl = crate::transport::selection::StatusTsl::new(cached.clone());
            let policy =
                TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
            let coordinator = Arc::new(
                TransportCoordinator::new(
                    policy,
                    "E300LFP",
                    vec![Arc::new(RecoveryLocalStatusSource(status_tsl.clone()))],
                )
                .unwrap()
                .with_status_tsl(status_tsl.clone()),
            );
            let monitor = Monitor::new(
                MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
                vec![MonitorDevice::new(device.clone(), coordinator)],
            )
            .unwrap();
            let cache = Arc::new(MqttStatusCache::default());
            let mut recovery = CloudRecoveryController::new(CloudRecoveryInputs {
                region: Region::US,
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                mode: TransportMode::RestOnly,
                selected: vec![(device, None, false)],
                tsl_by_device: HashMap::from([("dk".to_owned(), cached)]),
                rest_control_session: crate::CloudRestControlSession::default(),
                mqtt_control_session: managed_rule_mqtt_session(None),
                cache: cache.clone(),
                cloud_availability: cache.cloud_availability(),
                recovery_cooldown: CloudRecoveryCooldown::new(Duration::ZERO),
            });
            recovery.test_endpoint = Some(endpoint);
            let before = monitor.poll_once().await.unwrap();
            assert_eq!(
                before.devices[0].telemetry.as_ref().unwrap().ac_switch,
                Some(true)
            );

            assert!(recovery.try_recover(&monitor).await);
            let after = monitor.poll_once().await.unwrap();
            assert_eq!(after.devices[0].source, Some(TransportKind::Wifi));
            let telemetry = after.devices[0].telemetry.as_ref().unwrap();
            assert_eq!(telemetry.battery_percentage, Some(80));
            assert_eq!(telemetry.ac_switch, Some(expected_switch));
            assert_eq!(
                status_tsl.snapshot().controls.contains_key(&731),
                expected_switch
            );
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), 4);
            let tsl_request = String::from_utf8_lossy(&requests[3]).to_ascii_lowercase();
            assert!(tsl_request.contains("producttsl"));
            let expected_product = if expected_switch {
                "cached-pk"
            } else {
                "corrected-pk"
            };
            assert!(tsl_request.contains(&format!("pk={expected_product}")));
            assert!(String::from_utf8_lossy(&requests[2]).contains("userDeviceList"));
        }
    }

    #[tokio::test]
    async fn cloud_recovery_refreshes_local_status_mappings_only_after_verified_probe() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":5031,"msg":"account uses the fallback domain"}"#,
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":{"list":[{"productKey":"other-pk","deviceKey":"unrelated","deviceName":"Other station","onlineStatus":"1"}]}}"#,
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{"productName":"E300LFP","productKey":"stale-pk","deviceKey":"dk"}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":[]}"#,
            r#"{"code":200,"data":{"tslJson":"{\"properties\":[{\"code\":\"battery_percentage\",\"id\":1,\"name\":\"Battery\",\"dataType\":\"INT\",\"subType\":\"R\"}]}"}}"#,
            r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88","dataType":"INT"},{"resourceCode":"total_output_power","resourceValce":"18","dataType":"INT"}]}}"#,
        ])
        .await;
        let mqtt_cache = Arc::new(MqttStatusCache::default());
        let availability = mqtt_cache.cloud_availability();
        let config = ConfigDevice {
            product_key: "stale-pk".into(),
            device_key: "dk".into(),
            name: "E300LFP".into(),
            auth_key: Some(SecretString::new("local-auth")),
            lan_ip: Some("192.0.2.10".parse().unwrap()),
            ..ConfigDevice::default()
        };
        let device = Device {
            product_key: "stale-pk".into(),
            device_key: "dk".into(),
            device_name: "E300LFP".into(),
            ..Device::default()
        };
        let missing_config = ConfigDevice {
            product_key: "old-product".into(),
            device_key: "missing-dk".into(),
            name: "Garage".into(),
            auth_key: Some(SecretString::new("local-auth-2")),
            lan_ip: Some("192.0.2.11".parse().unwrap()),
            ..ConfigDevice::default()
        };
        let missing_device = Device {
            product_key: "old-product".into(),
            device_key: "missing-dk".into(),
            device_name: "Garage".into(),
            ..Device::default()
        };
        let policy =
            TransportPolicy::new(TransportMode::Automatic, std::time::Duration::from_secs(70))
                .unwrap();
        let initial_tsl = HashMap::from([
            (
                "dk".to_owned(),
                vec![TslProperty {
                    datapoint_id: Some(40),
                    code: "ac_switch_hm".into(),
                    name: "AC switch".into(),
                    data_type: "BOOL".into(),
                    sub_type: "RW".into(),
                    writable: true,
                    specs: None,
                    enum_values: Vec::new(),
                    int_spec: None,
                }],
            ),
            (
                "missing-dk".to_owned(),
                vec![TslProperty {
                    datapoint_id: Some(42),
                    code: "dc_switch_hm".into(),
                    name: "DC switch".into(),
                    data_type: "BOOL".into(),
                    sub_type: "RW".into(),
                    writable: true,
                    specs: None,
                    enum_values: Vec::new(),
                    int_spec: None,
                }],
            ),
        ]);
        let status_tsl = crate::transport::selection::StatusTsl::new(initial_tsl["dk"].clone());
        let unrelated_tsl =
            crate::transport::selection::StatusTsl::new(initial_tsl["missing-dk"].clone());
        let monitor = Monitor::new(
            MonitorPolicy::new(std::time::Duration::from_secs(70), TransportMode::Automatic)
                .unwrap(),
            vec![
                MonitorDevice::new(
                    device.clone(),
                    Arc::new(
                        TransportCoordinator::new(
                            policy.clone(),
                            "E300LFP",
                            vec![Arc::new(EmptyWifiStatusSource)],
                        )
                        .unwrap()
                        .with_status_tsl(status_tsl.clone()),
                    ),
                ),
                MonitorDevice::new(
                    missing_device.clone(),
                    Arc::new(
                        TransportCoordinator::new(
                            policy,
                            "Garage",
                            vec![Arc::new(EmptyWifiStatusSource)],
                        )
                        .unwrap()
                        .with_status_tsl(unrelated_tsl.clone()),
                    ),
                ),
            ],
        )
        .unwrap();
        let rule_control_catalog = ManagedControlCatalog::new(initial_tsl.clone());
        let mut recovery = CloudRecoveryController::new(CloudRecoveryInputs {
            region: Region::US,
            email: "synthetic@example.invalid".into(),
            password: SecretString::new("synthetic-password"),
            // REST-only keeps this runtime contract broker-free while still
            // exercising login, device resolution, and dynamic source attach.
            mode: TransportMode::RestOnly,
            selected: vec![
                (device, Some(config), false),
                (missing_device, Some(missing_config), false),
            ],
            tsl_by_device: initial_tsl,
            rest_control_session: crate::CloudRestControlSession::default(),
            mqtt_control_session: managed_rule_mqtt_session(None),
            cache: mqtt_cache,
            cloud_availability: availability,
            recovery_cooldown: CloudRecoveryCooldown::new(std::time::Duration::ZERO),
        })
        .with_control_catalog(rule_control_catalog.clone());
        recovery.test_endpoint = Some(endpoint);

        let (_shutdown, shutdown_rx) = tokio::sync::watch::channel(true);
        assert!(
            !recovery
                .try_recover_cancellable(&monitor, Some(shutdown_rx))
                .await
        );
        assert_eq!(
            status_tsl.snapshot().controls.get(&40).unwrap(),
            "ac_switch_hm"
        );
        assert!(!recovery.try_recover(&monitor).await);
        assert_eq!(
            status_tsl.snapshot().controls.get(&40).unwrap(),
            "ac_switch_hm"
        );
        assert!(recovery.recovery_state.is_unplanned_fallback());
        assert_eq!(
            rule_control_catalog.properties_for("dk").unwrap()[0].datapoint_id,
            Some(40),
            "failed phase-one recovery must leave the active rule catalog unchanged"
        );
        assert_eq!(
            rule_control_catalog.properties_for("missing-dk").unwrap()[0].datapoint_id,
            Some(42),
            "a failed probe must preserve every configured device catalog"
        );
        let local_snapshot = monitor.poll_once().await.unwrap();
        assert!(local_snapshot.devices[0].telemetry.is_none());

        assert!(recovery.try_recover(&monitor).await);
        assert!(!recovery.recovery_state.is_unplanned_fallback());
        assert!(recovery.recovered_client.is_some());
        let recovered_device_tsl = rule_control_catalog.properties_for("dk").unwrap();
        assert_eq!(recovered_device_tsl[0].code, "battery_percentage");
        assert!(!recovered_device_tsl[0].writable);
        assert_eq!(
            status_tsl.snapshot().controls.get(&1).unwrap(),
            "battery_percentage"
        );
        assert!(!status_tsl.snapshot().controls.contains_key(&40));
        assert_eq!(
            unrelated_tsl.snapshot().controls.get(&42).unwrap(),
            "dc_switch_hm"
        );
        assert_eq!(
            rule_control_catalog.properties_for("missing-dk").unwrap()[0].datapoint_id,
            Some(42),
            "successful recovery must preserve the unrelated local-only device catalog"
        );
        let cloud_snapshot = monitor.poll_once().await.unwrap();
        assert_eq!(
            cloud_snapshot.devices[0].source,
            Some(TransportKind::CloudRest)
        );
        assert_eq!(
            cloud_snapshot.devices[0]
                .telemetry
                .as_ref()
                .and_then(|telemetry| telemetry.battery_percentage),
            Some(88)
        );
        assert!(cloud_snapshot.devices[1].telemetry.is_none());
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 11);
        assert!(String::from_utf8_lossy(&requests[0]).contains("userDomain=C.DM.10351.1"));
        assert!(String::from_utf8_lossy(&requests[1]).contains("userDomain=U.DM.10351.1"));
        assert!(String::from_utf8_lossy(&requests[2]).contains("getDeviceBindingInfo"));
        assert!(String::from_utf8_lossy(&requests[4]).contains("userDeviceList"));
        assert!(String::from_utf8_lossy(&requests[5]).contains("userDomain=U.DM.10351.1"));
        assert!(String::from_utf8_lossy(&requests[6]).contains("getDeviceBindingInfo"));
        assert!(String::from_utf8_lossy(&requests[8]).contains("userDeviceList"));
        let verified_tsl_request = String::from_utf8_lossy(&requests[9]).to_ascii_lowercase();
        assert!(verified_tsl_request.contains("producttsl"));
        assert!(verified_tsl_request.contains("pk=stale-pk"));
        let telemetry_request = String::from_utf8_lossy(&requests[10]);
        assert!(telemetry_request.contains("getDeviceBusinessAttributes"));
        assert!(telemetry_request.contains("pk=stale-pk"));
        assert!(telemetry_request.contains("dk=dk"));
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test]
    async fn cloud_token_renewal_rebinds_corrected_product_in_cli_rule_router() {
        use super::{
            CliCloudRenewal, CliRenewalTargets, build_cli_monitor_routes, cli_renewal_devices,
        };

        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjF9.fixture"}}}"#,
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJ0ZXN0LWFjY291bnQiLCJleHAiOjQxMDI0NDQ4MDB9.fixture"}}}"#,
            r#"{"code":4007}"#,
            r#"{"code":200,"data":[{"deviceName":"Cabin","productKey":"new-pk","deviceKey":"DK"}]}"#,
            r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":47,"dataType":"BOOL","subType":"RW"}]}}"#,
            r#"{"code":200}"#,
        ]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client
            .login("fixture@example.invalid", "synthetic-pass")
            .await
            .unwrap();
        let active = Arc::new(tokio::sync::Mutex::new(client));
        let device = Device {
            product_key: "old-pk".into(),
            device_key: "dk".into(),
            ..Device::default()
        };
        let selected = vec![(device.clone(), None, true)];
        let property = TslProperty::from_api(&serde_json::json!({
            "code":"ac_switch_hm", "id":40, "dataType":"BOOL", "subType":"RW"
        }))
        .unwrap();
        let initial = HashMap::from([("dk".into(), vec![property])]);
        let status_tsl = crate::transport::selection::StatusTsl::new(initial["dk"].clone());
        let monitor = Monitor::new(
            MonitorPolicy::default(),
            vec![MonitorDevice::new(
                device.clone(),
                Arc::new(
                    TransportCoordinator::new(
                        TransportPolicy::default(),
                        "E300LFP",
                        vec![Arc::new(EmptyWifiStatusSource)],
                    )
                    .unwrap()
                    .with_status_tsl(status_tsl.clone()),
                ),
            )],
        )
        .unwrap();
        let rest_session = CloudRestControlSession::new(Some(active.clone()), vec![device.clone()]);
        let cache = Arc::new(MqttStatusCache::default());
        let control_catalog = ManagedControlCatalog::new(initial.clone());
        let mqtt_session = managed_rule_mqtt_session(None);
        let (executor, _) = build_cli_monitor_routes(
            #[cfg(feature = "ble")]
            &HashMap::new(),
            (TransportMode::RestOnly, true),
            &selected,
            &initial,
            &HashMap::new(),
            (&rest_session, &mqtt_session),
            control_catalog.clone(),
        )
        .await
        .unwrap();

        let renewal = CliCloudRenewal::start(
            active.clone(),
            "fixture@example.invalid".into(),
            SecretString::new("synthetic-pass"),
            cli_renewal_devices(&selected, std::slice::from_ref(&device), &initial),
            CliRenewalTargets {
                mode: TransportMode::RestOnly,
                monitor: monitor.clone(),
                control_catalog,
                rest_session,
                availability: cache.cloud_availability(),
                mqtt_cache: cache,
                mqtt_handle: None,
                mqtt_session,
            },
            None,
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if active
                    .lock()
                    .await
                    .tokens()
                    .is_some_and(|tokens| tokens.expires_at() == Some(4102444800))
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(monitor.devices()[0].device.product_key, "old-pk");
        assert_eq!(
            status_tsl.snapshot().controls.get(&47).map(String::as_str),
            Some("ac_switch_hm")
        );
        assert!(!status_tsl.snapshot().controls.contains_key(&40));
        crate::RuleActionExecutor::set_control(
            executor.as_ref(),
            "dk",
            crate::ControlAlias::Ac,
            true,
        )
        .await
        .unwrap();
        renewal.stop().await;
        let requests = server.await.unwrap();
        let write = String::from_utf8_lossy(&requests[5]);
        assert!(write.contains("batchControlDevice"));
        assert!(write.contains(r#""productKey":"new-pk""#));
        assert!(write.contains(r#""deviceKey":"DK""#));
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test]
    async fn cloud_recovery_updates_startup_control_routes_to_canonical_device_identity() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9."}}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":{"list":[{"productKey":"pk","deviceKey":"DK","deviceName":"E300LFP","onlineStatus":"0"}]}}"#,
            r#"{"code":200,"data":{"tslJson":"{\"properties\":[{\"code\":\"ac_switch_hm\",\"id\":47,\"name\":\"AC switch\",\"dataType\":\"BOOL\",\"subType\":\"RW\"},{\"code\":\"custom_relay\",\"id\":730,\"name\":\"Relay\",\"dataType\":\"BOOL\",\"subType\":\"R\"}]}"}}"#,
            r#"{"code":200,"data":{"successList":[{"data":{"productKey":"pk","deviceKey":"dk"},"ticket":"recovered-control"}],"failureList":[]}}"#,
        ])
        .await;
        let configured = ConfigDevice {
            product_key: "stale-pk".into(),
            device_key: "dk".into(),
            name: "Garage".into(),
            auth_key: Some(SecretString::new("local-auth")),
            lan_ip: Some("192.0.2.10".parse().unwrap()),
            controls: Some(serde_json::json!({"ac_switch_hm": {"id": 52, "access": "RW"}})),
            ..ConfigDevice::default()
        };
        let device = Device {
            product_key: "stale-pk".into(),
            device_key: "dk".into(),
            device_name: "Garage".into(),
            ..Device::default()
        };
        let policy =
            TransportPolicy::new(TransportMode::Automatic, Duration::from_secs(70)).unwrap();
        let property = crate::TslProperty {
            datapoint_id: Some(40),
            code: "ac_switch_hm".into(),
            name: "AC switch".into(),
            data_type: "BOOL".into(),
            sub_type: "RW".into(),
            writable: true,
            specs: None,
            enum_values: Vec::new(),
            int_spec: None,
        };
        let status_tsl = crate::transport::selection::StatusTsl::new(vec![property.clone()]);
        let coordinator = Arc::new(
            TransportCoordinator::new(policy, "Garage", vec![Arc::new(EmptyWifiStatusSource)])
                .unwrap()
                .with_status_tsl(status_tsl.clone()),
        );
        let monitor = Monitor::new(
            MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap(),
            vec![MonitorDevice::new(device.clone(), coordinator.clone())],
        )
        .unwrap();
        let cache = Arc::new(MqttStatusCache::default());
        let mqtt_control_session = managed_rule_mqtt_session(None);
        let rest_control_session = crate::CloudRestControlSession::default();
        let connector = RecoveryTestMqttConnector::default();
        let mqtt_backend = crate::CloudMqttControlBackend::new_for_device_session(
            mqtt_control_session.clone(),
            &device,
            HashMap::from([("ac_switch_hm".to_owned(), 40)]),
        )
        .unwrap();
        let mqtt_router = crate::ControlRouter::new(vec![Arc::new(mqtt_backend)]);
        let rest_router = crate::ControlRouter::new(vec![Arc::new(
            crate::CloudRestControlBackend::new_for_session(rest_control_session.clone()),
        )]);
        let mut recovery = CloudRecoveryController::new(CloudRecoveryInputs {
            region: Region::US,
            email: "synthetic@example.invalid".into(),
            password: SecretString::new("synthetic-password"),
            mode: TransportMode::Automatic,
            selected: vec![(device.clone(), Some(configured), false)],
            tsl_by_device: HashMap::from([("dk".to_owned(), vec![property.clone()])]),
            rest_control_session,
            mqtt_control_session: mqtt_control_session.clone(),
            cache: cache.clone(),
            cloud_availability: cache.cloud_availability(),
            recovery_cooldown: CloudRecoveryCooldown::new(Duration::ZERO),
        });
        recovery.test_endpoint = Some(endpoint);
        recovery.test_mqtt_connector = Some(Arc::new(connector.clone()));

        let cached =
            crate::DeviceTelemetry::from_json(&serde_json::json!({"custom_relay": 1})).unwrap();
        let updated =
            crate::DeviceTelemetry::from_json(&serde_json::json!({"custom_relay": 0})).unwrap();
        assert_eq!(
            coordinator.merge_retry_telemetry(&cached, &updated).raw["custom_relay"],
            1
        );
        assert_eq!(
            status_tsl.snapshot().controls.get(&40).unwrap(),
            "ac_switch_hm"
        );

        // The routers model managed rules, which are built before cloud
        // recovery and retain the cached product key from startup.
        assert!(recovery.try_recover(&monitor).await);
        assert_eq!(
            recovery.tsl_by_device["dk"][0].datapoint_id,
            Some(47),
            "recovery must replace stale-product TSL with corrected-account TSL"
        );
        assert_eq!(
            coordinator.merge_retry_telemetry(&cached, &updated).raw["custom_relay"],
            0
        );
        assert_eq!(
            status_tsl.snapshot().controls.get(&47).unwrap(),
            "ac_switch_hm"
        );
        assert!(!status_tsl.snapshot().controls.contains_key(&40));
        let result = mqtt_router
            .set(&device, &property, crate::PropertyValue::Bool(true), false)
            .await
            .unwrap();
        assert_eq!(result.transport, TransportKind::CloudMqtt);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if !connector.published.lock().await.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("recovered control reaches the fake cloud MQTT connection");
        let published = connector.published.lock().await;
        assert_eq!(published.len(), 1);
        assert_eq!(published[0].0, "q/1/d/qdpkdk/bus");
        assert_eq!(published[0].2, 1);
        let ttlv = crate::protocol::parse_unstuffed_packet(&published[0].1).unwrap();
        assert_eq!(ttlv.command, 0x0013);
        assert_eq!(
            crate::protocol::parse_fields(&ttlv.payload).unwrap()[0].id,
            47
        );

        let rest_result = rest_router
            .set(&device, &property, crate::PropertyValue::Bool(true), false)
            .await
            .unwrap();
        assert_eq!(rest_result.transport, TransportKind::CloudRest);

        recovery.stop().await;
        assert!(
            mqtt_router
                .set(&device, &property, crate::PropertyValue::Bool(true), false,)
                .await
                .is_err(),
            "stopping the recovered runtime detaches MQTT control routing"
        );
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 5);
        assert!(String::from_utf8_lossy(&requests[1]).contains("getDeviceBindingInfo"));
        let recovered_tsl_request = String::from_utf8_lossy(&requests[3]).to_ascii_lowercase();
        assert!(recovered_tsl_request.contains("producttsl"));
        assert!(recovered_tsl_request.contains("pk=pk"));
        assert!(String::from_utf8_lossy(&requests[2]).contains("userDeviceList"));
        let rest_request = String::from_utf8_lossy(&requests[4]);
        assert!(rest_request.starts_with("POST /v2/binding/enduserapi/batchControlDevice"));
        assert!(rest_request.contains("\"productKey\":\"pk\""));
        assert!(rest_request.contains("\"deviceKey\":\"dk\""));
    }

    #[tokio::test]
    async fn setup_workflow_reports_accounts_without_bound_devices() {
        let (endpoint, server) = mock_api(vec![r#"{"code":200,"data":[]}"#]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let error = setup_account_devices(&client, false).await.unwrap_err();
        assert!(matches!(error, crate::PecronError::DeviceNotFound(_)));
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(
            String::from_utf8_lossy(&requests[0])
                .starts_with("GET /v2/binding/enduserapi/userDeviceList")
        );
    }

    #[tokio::test]
    async fn mixed_cloud_device_selection_authenticated_startup_keeps_runnable_devices() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{"list":[{"productKey":"bound-pk","deviceKey":"bound-dk","deviceName":"Bound station","onlineStatus":"1"}]}}"#,
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client
            .login("synthetic@example.invalid", "synthetic-password")
            .await
            .unwrap();
        let account_devices = client.get_devices().await.unwrap();

        let bound = ConfigDevice {
            product_key: "bound-pk".into(),
            device_key: "bound-dk".into(),
            name: "Bound station".into(),
            ..ConfigDevice::default()
        };
        let unbound_without_transport = ConfigDevice {
            product_key: "unbound-pk".into(),
            device_key: "unbound-dk".into(),
            name: "Unbound station".into(),
            ..ConfigDevice::default()
        };
        let local_only = ConfigDevice {
            product_key: "local-pk".into(),
            device_key: "local-dk".into(),
            name: "Local station".into(),
            auth_key: Some(SecretString::new("BwcHBwcHBwcHBwcHBwcHBw==")),
            lan_ip: Some("192.0.2.10".parse().unwrap()),
            ..ConfigDevice::default()
        };
        let config = AppConfig {
            devices: vec![bound, unbound_without_transport, local_only],
            ..AppConfig::default()
        };
        let mut selected = monitor_device_selection(Some(&config), Some(&account_devices));
        let skipped =
            finalize_cloud_startup_devices(&mut selected, super::TransportMode::Automatic, false)
                .unwrap();

        assert_eq!(skipped, ["unbound-dk"]);
        assert_eq!(
            selected
                .iter()
                .map(|(device, _, _)| device.device_key.as_str())
                .collect::<Vec<_>>(),
            ["bound-dk", "local-dk"]
        );
        assert!(selected.iter().any(|(device, _, account_bound)| {
            device.device_key == "bound-dk" && *account_bound
        }));
        assert!(selected.iter().any(|(device, _, account_bound)| {
            device.device_key == "local-dk" && !account_bound
        }));

        let all_unbound = AppConfig {
            devices: vec![ConfigDevice {
                product_key: "unbound-pk".into(),
                device_key: "unbound-dk".into(),
                name: "Unbound station".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        let mut selected = monitor_device_selection(Some(&all_unbound), Some(&account_devices));
        let error =
            finalize_cloud_startup_devices(&mut selected, super::TransportMode::Automatic, false)
                .unwrap_err();
        assert!(matches!(error, crate::PecronError::DeviceNotFound(_)));

        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 2);
        assert!(String::from_utf8_lossy(&requests[0]).contains("emailPwdLogin"));
        assert!(String::from_utf8_lossy(&requests[1]).contains("userDeviceList"));
    }

    #[tokio::test]
    async fn run_monitor_mode_prunes_unbound_devices_after_successful_account_resolution() {
        verify_monitor_prunes_unbound_after_cloud_resolution(crate::AlertConfig::default()).await;
    }

    #[tokio::test]
    async fn managed_invalid_alert_channel_does_not_disable_monitor_or_valid_channels_cli() {
        verify_monitor_prunes_unbound_after_cloud_resolution(crate::AlertConfig {
            telegram: crate::TelegramAlertConfig {
                enabled: true,
                ..Default::default()
            },
            ..Default::default()
        })
        .await;
    }

    async fn verify_monitor_prunes_unbound_after_cloud_resolution(mut alerts: crate::AlertConfig) {
        let verify_alert_delivery = alerts.telegram.enabled;
        let mut responses = vec![
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{"productName":"Verified station","online":true}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":[{"productKey":"bound-pk","deviceKey":"bound-dk","online":false}]}"#,
            r#"{"code":200,"data":{"tslJson":"{\"properties\":[{\"code\":\"battery_percentage\",\"id\":1,\"name\":\"Battery\",\"dataType\":\"INT\",\"subType\":\"R\"}]}"}}"#,
        ];
        if verify_alert_delivery {
            responses.extend([
                r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"10","dataType":"INT"},{"resourceCode":"host_packet_data_jdb","resourceValce":"{\"host_packet_voltage\":51.2}","dataType":"STRUCT"}]}}"#,
                "{}",
            ]);
        } else {
            responses.push(r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"88","dataType":"INT"}]}}"#);
        }
        let (endpoint, server) = mock_api(responses).await;
        if verify_alert_delivery {
            alerts.webhook = crate::AlertEndpointConfig {
                enabled: true,
                url: Some(crate::SecretString::new(
                    endpoint.join("/alert-notification").unwrap().to_string(),
                )),
            };
        }
        let config = AppConfig {
            alerts,
            devices: vec![
                ConfigDevice {
                    product_key: "bound-pk".into(),
                    device_key: "bound-dk".into(),
                    name: "Bound station".into(),
                    ..ConfigDevice::default()
                },
                ConfigDevice {
                    product_key: "unbound-pk".into(),
                    device_key: "unbound-dk".into(),
                    name: "Unbound station".into(),
                    ..ConfigDevice::default()
                },
            ],
            ..AppConfig::default()
        };
        let config_path = std::env::temp_dir().join(format!(
            "pecron-cloud-selection-{}.yaml",
            uuid::Uuid::new_v4()
        ));
        fs::write(&config_path, serde_norway::to_string(&config).unwrap()).unwrap();
        if verify_alert_delivery {
            assert!(crate::ConfigStore::new(&config_path).load().is_err());
            assert!(crate::ConfigStore::new(&config_path).save(&config).is_err());
        }
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--email",
            "synthetic@example.invalid",
            "--password",
            "synthetic-password",
            "--mode",
            "rest",
            "monitor",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);
        cli.test_collection_window = Some(Duration::ZERO);

        let result = run_monitor_mode(
            &cli,
            false,
            verify_alert_delivery,
            false,
            None,
            false,
            false,
        )
        .await;
        fs::remove_file(&config_path).unwrap();
        let snapshot = match result.unwrap() {
            MonitorRunOutcome::Complete(Some(snapshot)) => snapshot,
            _ => panic!("one-shot monitor must return its cloud snapshot"),
        };
        assert_eq!(snapshot.devices.len(), 1);
        assert_eq!(snapshot.devices[0].device_key, "bound-dk");
        assert_eq!(snapshot.devices[0].product_name, "Verified station");
        assert_eq!(
            snapshot.devices[0]
                .cloud_availability
                .as_ref()
                .and_then(|status| status.online),
            Some(false),
        );
        assert_eq!(
            snapshot.devices[0]
                .telemetry
                .as_ref()
                .and_then(|telemetry| telemetry.battery_percentage),
            Some(if verify_alert_delivery { 10 } else { 88 })
        );
        let requests = tokio::time::timeout(Duration::from_secs(2), server)
            .await
            .expect("the fake server received every request")
            .unwrap();
        assert_eq!(requests.len(), if verify_alert_delivery { 7 } else { 6 });
        assert!(String::from_utf8_lossy(&requests[0]).contains("emailPwdLogin"));
        assert!(String::from_utf8_lossy(&requests[1]).contains("getDeviceBindingInfo"));
        assert!(String::from_utf8_lossy(&requests[2]).contains("getDeviceBindingInfo"));
        assert!(String::from_utf8_lossy(&requests[3]).contains("userDeviceList"));
        assert!(String::from_utf8_lossy(&requests[4]).contains("productTSL"));
        assert!(String::from_utf8_lossy(&requests[5]).contains("getDeviceBusinessAttributes"));
        if verify_alert_delivery {
            let request = String::from_utf8_lossy(&requests[6]);
            assert!(request.starts_with("POST /alert-notification HTTP/1.1"));
            let (_, body) = request.split_once("\r\n\r\n").unwrap();
            let payload: serde_json::Value = serde_json::from_str(body).unwrap();
            assert_eq!(payload["device_key"], "bound-dk");
            assert_eq!(payload["battery_percent"], 10);
        }
    }

    #[tokio::test]
    async fn run_monitor_mode_reports_no_runnable_selected_device_from_account_response() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{}}"#,
            r#"{"code":200,"data":{"list":[{"productKey":"account-pk","deviceKey":"account-dk","deviceName":"Account station","onlineStatus":"1"}]}}"#,
        ])
        .await;
        let config = AppConfig {
            devices: vec![ConfigDevice {
                product_key: "unbound-pk".into(),
                device_key: "unbound-dk".into(),
                name: "Unbound station".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        let config_path = std::env::temp_dir().join(format!(
            "pecron-no-runnable-selection-{}.yaml",
            uuid::Uuid::new_v4()
        ));
        fs::write(&config_path, serde_norway::to_string(&config).unwrap()).unwrap();
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            config_path.to_str().unwrap(),
            "--email",
            "synthetic@example.invalid",
            "--password",
            "synthetic-password",
            "--mode",
            "rest",
            "monitor",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);
        cli.test_collection_window = Some(Duration::ZERO);

        let result = run_monitor_mode(&cli, false, false, false, None, false, false).await;
        fs::remove_file(&config_path).unwrap();
        assert!(matches!(result, Err(PecronError::DeviceNotFound(_))));
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 3);
        assert!(String::from_utf8_lossy(&requests[0]).contains("emailPwdLogin"));
        assert!(String::from_utf8_lossy(&requests[1]).contains("getDeviceBindingInfo"));
        assert!(String::from_utf8_lossy(&requests[2]).contains("userDeviceList"));
    }

    #[tokio::test]
    async fn cli_device_listing_recovers_stale_product_key_from_unique_account_device_key() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"list":[{"deviceName":"Cabin E300","productKey":"PK-CURRENT","deviceKey":"DK-ONE","onlineStatus":"1"}]}}"#,
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let cloud = Arc::new(client);
        let config = AppConfig {
            devices: vec![ConfigDevice {
                product_key: "pk-stale".into(),
                device_key: "dk-one".into(),
                name: "Garage".into(),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };
        let cli = Cli::try_parse_from(["pecron", "devices"]).unwrap();

        let selected = cli_devices(&cli, Some(&config), Some(&cloud))
            .await
            .unwrap();

        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].device.product_key, "PK-CURRENT");
        assert_eq!(selected[0].device.device_key, "DK-ONE");
        assert_eq!(selected[0].device.device_name, "Cabin E300");
        assert!(selected[0].account_bound);
        assert_eq!(
            selected[0]
                .configured
                .as_ref()
                .map(|configured| configured.product_key.as_str()),
            Some("pk-stale")
        );
        let requests = server.await.unwrap();
        let request = String::from_utf8_lossy(&requests[0]);
        assert!(request.starts_with("GET /v2/binding/enduserapi/userDeviceList"));
    }

    #[tokio::test]
    async fn setup_cli_region_selection_precedes_login_and_saves_the_choice() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const DEVICES: &str = r#"{"code":200,"data":{"list":[{"deviceName":"Cabin E300","productKey":"PK-ONE","deviceKey":"DK-ONE"}]}}"#;
        const TSL: &str = r#"{"code":200,"data":{"properties":[]}}"#;
        const KEY: &str = r#"{"code":200,"data":{"authKey":"AQIDBAUGBwgJCgsMDQ4PEA=="}}"#;
        for (saved, explicit, auto, selection, expected) in [
            (None, None, false, Some(""), ConfigRegion::Na),
            (
                Some(ConfigRegion::Eu),
                None,
                false,
                Some(""),
                ConfigRegion::Eu,
            ),
            (None, None, false, Some(" CN "), ConfigRegion::Cn),
            (
                Some(ConfigRegion::Eu),
                Some("cn"),
                false,
                None,
                ConfigRegion::Cn,
            ),
            (Some(ConfigRegion::Eu), None, true, None, ConfigRegion::Eu),
        ] {
            let dir = setup_temp_dir();
            let path = dir.join("config.yaml");
            let store = ConfigStore::new(&path);
            if let Some(region) = saved {
                store
                    .save(&AppConfig {
                        region,
                        ..AppConfig::default()
                    })
                    .unwrap();
            }
            let mut args = vec![
                "pecron",
                "--config",
                path.to_str().unwrap(),
                "--email",
                "synthetic@example.invalid",
                "--password",
                "synthetic-password",
                "--mode",
                "cloud",
                "--json",
            ];
            if let Some(region) = explicit {
                args.extend(["--region", region]);
            }
            args.push("setup");
            let mut cli = Cli::try_parse_from(args).unwrap();
            if explicit.is_none() {
                cli.region = None;
            }
            let (endpoint, server) = mock_api(vec![LOGIN, DEVICES, TSL, KEY]).await;
            cli.test_endpoint = Some(endpoint);
            let mut prompts = Vec::new();
            run_setup_with_prompt(&cli, auto, false, |message| {
                prompts.push(message.to_owned());
                if message.starts_with("Cloud region") {
                    return Ok(selection.expect("unexpected region prompt").to_owned());
                }
                Ok(String::new())
            })
            .await
            .unwrap();
            let config = store.load().unwrap();
            fs::remove_dir_all(dir).unwrap();
            assert_eq!(config.region, expected);
            assert_eq!(config.devices[0].device_key, "DK-ONE");
            if selection.is_some() {
                assert!(prompts[0].contains(if saved == Some(ConfigRegion::Eu) {
                    "[eu]"
                } else {
                    "[na]"
                }));
                assert!(prompts[1].starts_with("Device keys"));
            } else if auto {
                assert!(prompts.is_empty());
            } else {
                assert!(prompts[0].starts_with("Device keys"));
            }
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), 4);
            let login = String::from_utf8_lossy(&requests[0]);
            assert!(login.contains("emailPwdLogin"));
            let domain = if expected == ConfigRegion::Cn {
                "C.DM.5903.1"
            } else {
                "C.DM.10351.1"
            };
            assert!(login.contains(domain));
        }
    }

    #[tokio::test]
    async fn setup_cli_region_selection_precedes_login_on_invalid_input_or_cancel() {
        let dir = setup_temp_dir();
        let path = dir.join("config.yaml");
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            path.to_str().unwrap(),
            "--email",
            "synthetic@example.invalid",
            "--password",
            "synthetic-password",
            "setup",
        ])
        .unwrap();
        cli.region = None;
        cli.test_endpoint =
            Some(Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap());
        for cancelled in [false, true] {
            let result = run_setup_with_prompt(&cli, false, false, |message| {
                assert!(message.starts_with("Cloud region"));
                if cancelled {
                    Err(PecronError::InvalidInput(
                        "synthetic cancelled prompt".into(),
                    ))
                } else {
                    Ok("antarctica".into())
                }
            })
            .await;
            let error = result.unwrap_err().to_string();
            assert!(error.contains(if cancelled { "cancelled" } else { "choose na" }));
            assert!(!path.exists());
        }
        fs::create_dir(&dir).unwrap();
        fs::write(&path, "region: eu\n").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        }
        let result = run_setup_with_prompt(&cli, false, false, |message| {
            assert!(message.contains("[eu]"));
            Err(PecronError::InvalidInput(
                "synthetic cancelled prompt".into(),
            ))
        })
        .await;
        assert!(result.unwrap_err().to_string().contains("cancelled"));
        assert_eq!(fs::read_to_string(&path).unwrap(), "region: eu\n");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o644
            );
        }
        fs::remove_dir_all(dir).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn setup_cloud_mode_preserves_devices_without_local_key_when_regeneration_is_declined() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const DEVICES: &str = r#"{"code":200,"data":{"list":[
            {"deviceName":"Cached","productKey":"PK-ONE","deviceKey":"DK-ONE"},
            {"deviceName":"Available","productKey":"PK-TWO","deviceKey":"DK-TWO"},
            {"deviceName":"Unavailable","productKey":"PK-THREE","deviceKey":"DK-THREE"}
        ]}}"#;
        const TSL: &str = r#"{"code":200,"data":{"properties":[{"code":"battery_percentage","dataType":"INT","subType":"R"}]}}"#;
        const KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEA==";
        const CACHED_KEY: &str = "MDEyMzQ1Njc4OWFiY2RlZg==";
        let dir = setup_temp_dir();
        let path = dir.join("config.yaml");
        let store = ConfigStore::new(&path);
        store
            .save(&AppConfig {
                devices: vec![ConfigDevice {
                    product_key: "PK-ONE".into(),
                    device_key: "DK-ONE".into(),
                    auth_key: Some(SecretString::new(CACHED_KEY)),
                    ..ConfigDevice::default()
                }],
                ..AppConfig::default()
            })
            .unwrap();
        let reply = r#"{"code":200,"data":{"authKey":"AQIDBAUGBwgJCgsMDQ4PEA=="}}"#;
        let (endpoint, server) = mock_api_statuses(vec![
            (200, LOGIN),
            (200, DEVICES),
            (200, TSL),
            (200, TSL),
            (200, reply),
            (200, TSL),
            (404, r#"{"message":"lookup unavailable"}"#),
        ])
        .await;
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            path.to_str().unwrap(),
            "--email",
            "synthetic@example.invalid",
            "--password",
            "synthetic-password",
            "--mode",
            "cloud",
            "--region",
            "us",
            "setup",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);
        let mut asked = 0;
        run_setup_with_prompt(&cli, false, false, |message| {
            if message.contains("regeneration") {
                asked += 1;
                return Ok("no".into());
            }
            Ok(String::new())
        })
        .await
        .unwrap();
        assert_eq!(asked, 1);
        let saved = store.load().unwrap();
        fs::remove_dir_all(dir).unwrap();
        assert_eq!(saved.transport, TransportMode::CloudOnly);
        assert_eq!(saved.devices.len(), 3);
        assert_eq!(
            saved.devices[0].local_auth_key().unwrap().expose_secret(),
            CACHED_KEY
        );
        assert_eq!(
            saved.devices[1].local_auth_key().unwrap().expose_secret(),
            KEY
        );
        assert!(saved.devices[2].local_auth_key().is_none());
        assert_eq!(saved.devices[2].product_key, "PK-THREE");
        assert_eq!(saved.devices[2].device_key, "DK-THREE");
        assert!(saved.devices[2].tsl_cache.is_some());
        let requests = server.await.unwrap();
        let lookups: Vec<_> = requests
            .iter()
            .map(|request| String::from_utf8_lossy(request))
            .filter(|request| request.starts_with("POST /v2/binding/enduserapi/"))
            .collect();
        assert_eq!(lookups.len(), 2);
        assert!(lookups[0].starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(lookups[0].ends_with("&dk=DK-TWO"));
        assert!(lookups[1].starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(lookups[1].ends_with("&dk=DK-THREE"));
    }

    #[tokio::test]
    async fn setup_cloud_mode_preserves_devices_without_local_key_in_noninteractive_runs() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const DEVICES: &str = r#"{"code":200,"data":{"list":[{"deviceName":"Cabin E300","productKey":"PK-ONE","deviceKey":"DK-ONE"}]}}"#;
        for (mode, cloud_allowed) in [
            ("cloud", true),
            ("mqtt", true),
            ("rest", true),
            ("auto", true),
            ("wifi", false),
            ("ble", false),
            ("local", false),
        ] {
            let dir = setup_temp_dir();
            let path = dir.join("config.yaml");
            let store = ConfigStore::new(&path);
            let (endpoint, server) = mock_api_statuses(vec![
                (200, LOGIN),
                (200, DEVICES),
                (200, r#"{"code":200,"data":{"properties":[]}}"#),
                (404, r#"{"message":"lookup unavailable"}"#),
            ])
            .await;
            let mut cli = Cli::try_parse_from([
                "pecron",
                "--config",
                path.to_str().unwrap(),
                "--email",
                "synthetic@example.invalid",
                "--password",
                "synthetic-password",
                "--mode",
                mode,
                "--region",
                "us",
                "setup",
                "--auto",
            ])
            .unwrap();
            cli.test_endpoint = Some(endpoint);
            let result = run_setup_with_prompt(&cli, true, false, |_| {
                panic!("noninteractive setup prompted")
            })
            .await;
            if cloud_allowed {
                result.unwrap();
                let saved = store.load().unwrap();
                fs::remove_dir_all(dir).unwrap();
                assert_eq!(saved.devices[0].device_key, "DK-ONE");
                assert!(saved.devices[0].local_auth_key().is_none());
            } else {
                let error = result.unwrap_err().to_string();
                assert!(error.contains("local auth key"));
                assert!(error.contains("--mode cloud"));
                assert!(!path.exists());
            }
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), 4);
            let key_request = String::from_utf8_lossy(&requests[3]);
            assert!(key_request.starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        }
    }

    #[tokio::test]
    async fn manual_device_cli_enrolls_only_verified_pairs_after_listing_or_explicit_choice() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const EMPTY: &str = r#"{"code":200,"data":{"list":[]}}"#;
        const BOUND: &str = r#"{"code":200,"data":{"list":[{"deviceName":"Bound","productKey":"PK-BOUND","deviceKey":"BOUND-DEVICE"}]}}"#;
        const CATALOG: &str = r#"{"code":200,"data":{"list":[{"name":"Bravo","productKey":"PK-B"},{"name":"Alpha","productKey":"PK-A"}]}}"#;
        const VERIFIED: &str = r#"{"code":200,"data":{"bound":true,"productKey":"PK-B","deviceKey":"AABBCCDDEEFF","productName":"Verified Bravo"}}"#;
        const OTHER: &str = r#"{"code":200,"data":{"bound":true,"productKey":"PK-A","deviceKey":"AABBCCDDEEFF","productName":"Verified Alpha"}}"#;
        const NO_MATCH: &str = r#"{"code":4004,"msg":"absent"}"#;
        const TSL: &str = r#"{"code":200,"data":{"properties":[{"code":"battery_percentage","id":1,"dataType":"INT","subType":"R"}]}}"#;
        const KEY: &str = r#"{"code":200,"data":{"authKey":"AQIDBAUGBwgJCgsMDQ4PEA=="}}"#;
        for (listing, mixed, explicit, ambiguous) in [
            ((200, EMPTY), false, false, false),
            ((503, "{}"), false, true, false),
            ((200, BOUND), true, true, false),
            ((200, EMPTY), false, false, true),
        ] {
            let dir = setup_temp_dir();
            let path = dir.join("config.yaml");
            let store = ConfigStore::new(&path);
            let mut config = AppConfig::default();
            config.alerts.low_battery_percent = Some(24);
            if mixed {
                config.devices.push(ConfigDevice {
                    product_key: "PK-BOUND".into(),
                    device_key: "BOUND-DEVICE".into(),
                    auth_key: Some(SecretString::new("MDEyMzQ1Njc4OWFiY2RlZg==")),
                    ..ConfigDevice::default()
                });
            }
            store.save(&config).unwrap();
            let mut responses = vec![(200, LOGIN), listing, (200, CATALOG)];
            if !explicit {
                responses.push((200, if ambiguous { OTHER } else { NO_MATCH }));
            }
            responses.push((200, VERIFIED));
            if mixed {
                responses.push((200, TSL));
            }
            responses.extend([(200, TSL), (200, KEY)]);
            let (endpoint, peer) = mock_api_statuses(responses).await;
            let mut cli = Cli::try_parse_from([
                "pecron",
                "--config",
                path.to_str().unwrap(),
                "--email",
                "synthetic@example.invalid",
                "--password",
                "synthetic-password",
                "--mode",
                "cloud",
                "--region",
                "us",
                "setup",
            ])
            .unwrap();
            cli.test_endpoint = Some(endpoint);
            let mut requests_for_key = 0;
            let mut choices = 0;
            run_setup_with_prompt(&cli, false, false, |message| {
                if message.starts_with("Device keys") {
                    assert!(mixed);
                    return Ok("BOUND-DEVICE, manual".into());
                }
                if message.starts_with("Pecron device key") {
                    requests_for_key += 1;
                    return Ok(if requests_for_key == 1 {
                        "aabbccddeeff"
                    } else {
                        ""
                    }
                    .into());
                }
                if message.starts_with("Choose a product") {
                    choices += 1;
                    return Ok(if explicit {
                        "3"
                    } else if ambiguous && choices == 2 {
                        "2"
                    } else {
                        ""
                    }
                    .into());
                }
                Ok(String::new())
            })
            .await
            .unwrap();
            assert_eq!(requests_for_key, 2);
            assert_eq!(choices, if ambiguous { 2 } else { 1 });
            let saved = store.load().unwrap();
            fs::remove_dir_all(dir).unwrap();
            assert_eq!(saved.alerts.low_battery_percent, Some(24));
            assert_eq!(saved.devices.len(), if mixed { 2 } else { 1 });
            if mixed {
                assert_eq!(
                    saved.devices[0].local_auth_key().unwrap().expose_secret(),
                    "MDEyMzQ1Njc4OWFiY2RlZg=="
                );
            }
            let manual = saved.devices.last().unwrap();
            assert_eq!(manual.product_key, "PK-B");
            assert_eq!(manual.device_key, "AABBCCDDEEFF");
            assert_eq!(manual.name, "Verified Bravo");
            assert!(
                manual
                    .tsl_cache
                    .as_ref()
                    .is_some_and(|cache| cache.len() == 1)
            );
            assert!(manual.local_auth_key().is_some());
            let requests = peer.await.unwrap();
            let paths = requests
                .iter()
                .map(|bytes| String::from_utf8_lossy(bytes))
                .collect::<Vec<_>>();
            assert!(paths[0].contains("emailPwdLogin"));
            assert!(paths[1].contains("userDeviceList"));
            assert!(paths[2].contains("getProductList"));
            let binding = paths
                .iter()
                .filter(|path| path.contains("getDeviceBindingInfo"))
                .collect::<Vec<_>>();
            assert_eq!(binding.len(), if explicit { 1 } else { 2 });
            assert!(binding.last().unwrap().contains("pk=PK-B"));
            assert!(binding.last().unwrap().contains("dk=AABBCCDDEEFF"));
            assert!(
                paths
                    .iter()
                    .any(|path| path.contains("productTSL?") && path.contains("pk=PK-B"))
            );
            assert!(paths.last().unwrap().contains("pk=PK-B&dk=AABBCCDDEEFF"));
        }
    }

    #[tokio::test]
    async fn manual_device_no_match_or_conflicting_binding_cannot_save() {
        let dir = setup_temp_dir();
        let path = dir.join("config.yaml");
        let (endpoint, peer) = mock_api(vec![
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{"list":[]}}"#,
            r#"{"code":200,"data":{"list":[{"name":"Alpha","productKey":"PK-A"},{"name":"Bravo","productKey":"PK-B"}]}}"#,
            r#"{"code":200,"data":{"bound":true,"productKey":"PK-A","deviceKey":"OTHER-KEY"}}"#,
            r#"{"code":200,"data":{"bound":false,"productKey":"PK-B","deviceKey":"AABBCCDDEEFF"}}"#,
        ]).await;
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            path.to_str().unwrap(),
            "--email",
            "synthetic@example.invalid",
            "--password",
            "synthetic-password",
            "--mode",
            "cloud",
            "--region",
            "us",
            "setup",
        ])
        .unwrap();
        cli.test_endpoint = Some(endpoint);
        let mut keys = ["aabbccddeeff", ""].into_iter();
        let result = run_setup_with_prompt(&cli, false, false, |message| {
            if message.starts_with("Pecron device key") {
                return Ok(keys.next().unwrap().into());
            }
            assert!(message.starts_with("Choose a product"));
            Ok(String::new())
        })
        .await;
        assert!(matches!(result, Err(PecronError::DeviceNotFound(_))));
        assert!(!path.exists());
        let requests = peer.await.unwrap();
        assert_eq!(requests.len(), 5);
        assert!(
            requests[3..]
                .iter()
                .all(|bytes| String::from_utf8_lossy(bytes).contains("getDeviceBindingInfo"))
        );
    }

    #[test]
    fn manual_device_verified_product_replaces_a_bare_selector_for_the_same_key() {
        let key = "AABBCCDDEEFF";
        let mut accounts = vec![Device {
            product_key: "PK-A".into(),
            device_key: key.into(),
            ..Device::default()
        }];
        let mut selected = vec![key.to_ascii_lowercase()];
        super::add_verified_setup_devices(
            &mut accounts,
            &mut selected,
            vec![Device {
                product_key: "PK-B".into(),
                device_key: key.into(),
                ..Device::default()
            }],
        );
        assert_eq!(accounts.len(), 2);
        assert_eq!(selected, ["PK-B::AABBCCDDEEFF"]);
        let prepared = crate::config::select_bound_devices(&accounts, &selected, &[]).unwrap();
        assert_eq!(prepared[0].product_key, "PK-B");
    }

    #[tokio::test]
    async fn manual_device_does_not_bypass_account_authentication_or_quota_errors() {
        for (status, envelope) in [
            (401, "{}"),
            (403, "{}"),
            (429, "{}"),
            (200, r#"{"code":429,"msg":"quota"}"#),
            (200, r#"{"code":4026,"msg":"quota"}"#),
        ] {
            let (endpoint, peer) = mock_api_statuses(vec![(status, envelope)]).await;
            let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
            client.set_test_access_token("synthetic-access-token");
            assert!(
                setup_account_devices(&client, true).await.is_err(),
                "HTTP {status}"
            );
            let requests = peer.await.unwrap();
            assert_eq!(requests.len(), 1);
            assert!(String::from_utf8_lossy(&requests[0]).contains("userDeviceList"));
        }
    }

    #[tokio::test]
    async fn cli_monitor_home_assistant_bridge_honors_configured_enable_with_invalid_control_mapping()
     {
        use super::build_cli_monitor_routes;

        let device = Device {
            product_key: "PK".into(),
            device_key: "DK".into(),
            ..Default::default()
        };
        let configured = ConfigDevice {
            product_key: device.product_key.clone(),
            controls: Some(serde_json::json!([42])),
            ..Default::default()
        };
        let tsl = HashMap::from([("DK".into(), crate::default_control_tsl())]);
        let catalog = ManagedControlCatalog::new(tsl.clone());
        let selected = [(device.clone(), Some(configured), false)];
        let no_wifi = HashMap::new();
        #[cfg(feature = "ble")]
        let no_ble = HashMap::new();
        let rest = CloudRestControlSession::default();
        let mqtt = managed_rule_mqtt_session(None);
        let (executor, _) = build_cli_monitor_routes(
            #[cfg(feature = "ble")]
            &no_ble,
            (TransportMode::WifiOnly, false),
            &selected,
            &tsl,
            &no_wifi,
            (&rest, &mqtt),
            catalog.clone(),
        )
        .await
        .unwrap();
        assert!(
            catalog
                .properties_for("DK")
                .unwrap()
                .iter()
                .all(|property| !property.writable)
        );
        catalog.replace_device("DK", tsl["DK"].clone()).await;
        assert!(
            super::home_assistant::discovery_tsl(&catalog, &executor, "DK")
                .unwrap()
                .iter()
                .all(|property| !property.writable)
        );
        let (_stop, token) = tokio::sync::watch::channel(false);
        assert!(
            executor
                .set_home_assistant_property(
                    "DK",
                    "ac_switch_hm",
                    crate::PropertyValue::Bool(true),
                    &token
                )
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn cli_monitor_home_assistant_bridge_honors_configured_enable_and_stop_at_control_lease()
    {
        let device = Device {
            product_key: "PK".into(),
            device_key: "DK".into(),
            ..Default::default()
        };
        let properties = crate::default_control_tsl();
        let catalog =
            ManagedControlCatalog::new(HashMap::from([("DK".into(), properties.clone())]));
        let mut executor =
            crate::RoutedRuleExecutor::new_for_devices().with_control_catalog(catalog.clone());
        executor.register_device_with_router(
            device,
            properties,
            Arc::new(crate::ControlRouter::new(Vec::new())),
        );
        let lease = catalog.lock_device("DK").await;
        let (stop, token) = tokio::sync::watch::channel(false);
        let command = executor.set_home_assistant_property(
            "DK",
            "ac_switch_hm",
            crate::PropertyValue::Bool(true),
            &token,
        );
        tokio::pin!(command);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut command)
                .await
                .is_err()
        );
        stop.send(true).unwrap();
        drop(lease);
        assert!(command.await.unwrap().is_none());
    }

    #[tokio::test]
    async fn cli_monitor_home_assistant_bridge_honors_configured_enable() {
        async fn read_packet(socket: &mut tokio::net::TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
            let header = socket.read_u8().await?;
            let mut remaining = 0;
            for shift in [0, 7, 14, 21] {
                let byte = socket.read_u8().await?;
                remaining |= usize::from(byte & 0x7f) << shift;
                if byte & 0x80 == 0 {
                    let mut body = vec![0; remaining];
                    socket.read_exact(&mut body).await?;
                    return Ok((header, body));
                }
            }
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid MQTT length",
            ))
        }

        async fn send_command(
            socket: &mut tokio::net::TcpStream,
            topic: &str,
            retained: bool,
            payload: &str,
        ) {
            socket
                .write_all(&[
                    0x30 | u8::from(retained),
                    (2 + topic.len() + payload.len()) as u8,
                ])
                .await
                .unwrap();
            socket.write_u16(topic.len() as u16).await.unwrap();
            socket.write_all(topic.as_bytes()).await.unwrap();
            socket.write_all(payload.as_bytes()).await.unwrap();
        }

        async fn broker(listener: TcpListener) -> (bool, bool, bool, bool) {
            let (mut socket, _) = listener.accept().await.unwrap();
            let (header, body) = read_packet(&mut socket).await.unwrap();
            assert_eq!(header, 0x10);
            assert_eq!(&body[..7], b"\x00\x04MQTT\x04");
            socket.write_all(&[0x20, 2, 0, 0]).await.unwrap();
            let mut discovery = false;
            let mut state = false;
            let mut subscribed = false;
            let mut offline = false;
            let mut sent = false;
            loop {
                let (header, body) = read_packet(&mut socket).await.unwrap();
                match header >> 4 {
                    3 => {
                        let len = usize::from(u16::from_be_bytes([body[0], body[1]]));
                        let end = 2 + len;
                        let topic = std::str::from_utf8(&body[2..end]).unwrap();
                        let qos = (header >> 1) & 3;
                        let payload = &body[end + usize::from(qos > 0) * 2..];
                        if qos == 1 {
                            socket
                                .write_all(&[0x40, 2, body[end], body[end + 1]])
                                .await
                                .unwrap();
                        }
                        discovery |= topic.starts_with("homeassistant/switch/")
                            && topic.ends_with("/config")
                            && !payload.is_empty();
                        if topic == "pecron/DK/state" && !payload.is_empty() {
                            let state_payload: serde_json::Value =
                                serde_json::from_slice(payload).unwrap();
                            state |= state_payload["soc_percent"] == 80;
                        }
                        offline |= topic == "pecron/bridge/availability" && payload == b"offline";
                    }
                    8 => {
                        let mut cursor = 2;
                        let mut response = vec![0x90, 0, body[0], body[1]];
                        while cursor < body.len() {
                            let len =
                                usize::from(u16::from_be_bytes([body[cursor], body[cursor + 1]]));
                            cursor += 2;
                            subscribed |= &body[cursor..cursor + len] == b"pecron/DK/ac/set";
                            response.push(body[cursor + len]);
                            cursor += len + 1;
                        }
                        response[1] = (response.len() - 2) as u8;
                        socket.write_all(&response).await.unwrap();
                    }
                    10 => socket
                        .write_all(&[0xb0, 2, body[0], body[1]])
                        .await
                        .unwrap(),
                    12 => socket.write_all(&[0xd0, 0]).await.unwrap(),
                    14 => break,
                    packet => panic!("unexpected MQTT packet {packet}"),
                }
                if discovery && state && subscribed && !sent {
                    send_command(&mut socket, "pecron/DK/ac/set", true, "OFF").await;
                    send_command(&mut socket, "pecron/unknown/ac/set", false, "OFF").await;
                    send_command(&mut socket, "pecron/DK/ac/set", false, "ON").await;
                    sent = true;
                }
            }
            (discovery, state, subscribed, offline)
        }

        tokio::time::timeout(Duration::from_secs(25), async {
            for (configured, flag) in [(false, false), (true, false), (false, true)] {
                let enabled = configured || flag;
                let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
                let dir = setup_temp_dir();
                let path = dir.join("config.yaml");
                ConfigStore::new(&path).save(&AppConfig {
                    home_assistant: crate::HomeAssistantConfig {
                        enabled: configured,
                        mqtt_host: Some("127.0.0.1".into()),
                        mqtt_port: Some(listener.local_addr().unwrap().port()),
                        clear_discovery_on_startup: Some(false),
                        ..Default::default()
                    },
                    ..Default::default()
                }).unwrap();
                let mut responses = vec![
                    r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
                    r#"{"code":200,"data":{"list":[{"productKey":"PK","deviceKey":"DK","deviceName":"Station","productName":"E300LFP"}]}}"#,
                    r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":40,"name":"AC switch","dataType":"BOOL","subType":"RW"}]}}"#,
                    r#"{"code":200,"data":{"customizeTslInfo":[{"resourceCode":"battery_percentage","resourceValce":"80","dataType":"INT"},{"resourceCode":"ac_switch_hm","resourceValce":false,"dataType":"BOOL"}]}}"#,
                ];
                if enabled {
                    responses.push(r#"{"code":200,"data":{}}"#);
                }
                let (endpoint, peer) = mock_api(responses).await;
                let args = [
                    "pecron", "--config", path.to_str().unwrap(), "--mode", "rest",
                    "--email", "synthetic@example.invalid", "--password", "synthetic-password",
                    "--region", "us", "monitor",
                ];
                let mut args = args.to_vec();
                if flag {
                    args.push("--homeassistant");
                }
                let mut cli = Cli::try_parse_from(args).unwrap();
                let (stop, stop_monitor) = tokio::sync::watch::channel(false);
                cli.test_monitor_shutdown = Some(stop_monitor);
                cli.test_endpoint = Some(endpoint);
                let run = tokio::spawn(async move {
                    super::run_monitor_mode(&cli, true, false, false, None, false, false).await.unwrap();
                });
                if enabled {
                    let broker = tokio::spawn(broker(listener));
                    let requests = peer.await.unwrap();
                    let writes: Vec<_> = requests.iter().map(|bytes| String::from_utf8_lossy(bytes))
                        .filter(|request| request.contains("batchControlDevice")).collect();
                    assert_eq!(writes.len(), 1);
                    assert!(writes[0].contains(r#"ac_switch_hm\":true"#));
                    stop.send(true).unwrap();
                    run.await.unwrap();
                    assert_eq!(broker.await.unwrap(), (true, true, true, true));
                } else {
                    assert_eq!(peer.await.unwrap().len(), 4);
                    assert!(tokio::time::timeout(Duration::from_millis(50), listener.accept()).await.is_err());
                    stop.send(true).unwrap();
                    run.await.unwrap();
                }
                fs::remove_dir_all(dir).unwrap();
            }
        }).await.expect("standalone Home Assistant monitoring completes");
    }

    #[tokio::test]
    async fn cli_raw_routes_selected_modes_and_keeps_same_name_devices_locally() {
        struct FixtureWifi {
            empty: bool,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait]
        impl StatusSource for FixtureWifi {
            fn kind(&self) -> TransportKind {
                TransportKind::Wifi
            }
            async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                Ok((!self.empty).then(|| {
                    SourceObservation::now(
                        serde_json::json!({
                            "total_input_power": 7,
                            "unknown_vendor": device_key,
                            "secret_token": "synthetic-local-secret",
                        })
                        .as_object()
                        .unwrap()
                        .clone(),
                    )
                }))
            }
        }
        let dir = setup_temp_dir();
        let path = dir.join("config.yaml");
        ConfigStore::new(&path)
            .save(&AppConfig {
                devices: [("PK-ONE", "ONE"), ("PK-TWO", "TWO")]
                    .into_iter()
                    .map(|(pk, dk)| ConfigDevice {
                        product_key: pk.into(),
                        device_key: dk.into(),
                        name: "Same station".into(),
                        lan_ip: Some("192.0.2.1".parse().unwrap()),
                        auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                        ..ConfigDevice::default()
                    })
                    .collect(),
                ..AppConfig::default()
            })
            .unwrap();
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let saved_config = fs::read(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o640)).unwrap();
        }
        for (empty, filter) in [(false, None), (false, Some("TWO")), (true, None)] {
            let mut args = vec![
                "pecron",
                "--config",
                path.to_str().unwrap(),
                "--mode",
                "wifi",
                "--no-ble",
            ];
            if let Some(filter) = filter {
                args.extend(["--device", filter]);
            }
            args.push("raw");
            let mut cli = Cli::try_parse_from(args).unwrap();
            cli.test_endpoint =
                Some(Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap());
            cli.test_collection_window = Some(Duration::ZERO);
            let (_hold, stop) = tokio::sync::watch::channel(false);
            let calls = Arc::new(AtomicUsize::new(0));
            let mut hooks = automatic_recovery_test_hooks(
                stop,
                Arc::new(AtomicUsize::new(0)),
                Arc::new(AtomicU64::new(0)),
                CloudRestControlSession::default(),
                #[cfg(feature = "cloud-mqtt")]
                crate::CloudMqttControlSession::default(),
                #[cfg(feature = "cloud-mqtt")]
                Arc::new(RecoveryTestMqttConnector::default()),
            );
            hooks.local_status_source = Arc::new(FixtureWifi {
                empty,
                calls: calls.clone(),
            });
            cli.test_monitor_hooks = Some(hooks);
            let output = super::run_raw_collection(&cli, false)
                .await
                .unwrap()
                .unwrap();
            let expected = if filter.is_some() { 1 } else { 2 };
            assert_eq!(calls.load(Ordering::SeqCst), expected);
            assert_eq!(
                output.as_object().unwrap().len(),
                if empty { 0 } else { expected }
            );
            if !empty {
                let two = &output["PK-TWO::TWO"];
                assert_eq!(two["source"], "wifi");
                assert_eq!(two["raw"]["unknown_vendor"], "TWO");
                assert_eq!(two["raw"]["secret_token"], "[REDACTED]");
                if filter.is_none() {
                    assert_eq!(output["PK-ONE::ONE"]["device_name"], two["device_name"]);
                }
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(30), listener.accept())
                .await
                .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), saved_config);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o640
            );
        }
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn cli_raw_routes_selected_modes_and_keeps_same_name_devices_over_rest() {
        const LOGIN: &str = r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#;
        const DEVICE: &str = r#"{"code":200,"data":{"list":[{"productKey":"PK","deviceKey":"DK","deviceName":"Station","productName":"E300LFP"}]}}"#;
        const TSL: &str = r#"{"code":200,"data":{"properties":[]}}"#;
        const VALUES: &str = r#"{"code":200,"data":{"vendorExtension":{"token":"synthetic-envelope-secret"},"customizeTslInfo":[
            {"resourceCode":"total_input_power","resourceValce":"8","dataType":"INT"},
            {"resourceCode":"future_field","resourceValce":"retained"},
            {"resourceCode":"secret_token","resourceValce":"synthetic-field-secret"},
            {"code":"auth_key","value":"synthetic-alias-secret"}
        ]}}"#;
        for envelope in [false, true] {
            let mut responses = vec![LOGIN, DEVICE];
            if !envelope {
                responses.push(TSL);
            }
            responses.push(VALUES);
            let (endpoint, peer) = mock_api(responses).await;
            let absent = setup_temp_dir().join("config.yaml");
            let mut args = vec![
                "pecron",
                "--config",
                absent.to_str().unwrap(),
                "--email",
                "synthetic@example.invalid",
                "--password",
                "synthetic-password",
                "--region",
                "us",
                "--mode",
                "rest",
                "raw",
            ];
            if envelope {
                args.push("--rest-envelope");
            }
            let mut cli = Cli::try_parse_from(args).unwrap();
            cli.test_endpoint = Some(endpoint);
            cli.test_collection_window = Some(Duration::ZERO);
            let output = super::run_raw_collection(&cli, envelope)
                .await
                .unwrap()
                .unwrap();
            let record = &output["PK::DK"];
            assert_eq!(record["source"], "cloud_rest");
            if envelope {
                assert_eq!(record["raw"]["vendorExtension"]["token"], "[REDACTED]");
                assert_eq!(
                    record["raw"]["customizeTslInfo"][2]["resourceValce"],
                    "[REDACTED]"
                );
                assert_eq!(
                    record["raw"]["customizeTslInfo"][1]["resourceValce"],
                    "retained"
                );
                assert_eq!(record["raw"]["customizeTslInfo"][3]["value"], "[REDACTED]");
            } else {
                assert_eq!(record["raw"]["total_input_power"], 8);
                assert_eq!(record["raw"]["future_field"], "retained");
                assert_eq!(record["raw"]["secret_token"], "[REDACTED]");
                assert!(record["known_fields"].as_array().is_some_and(|fields| {
                    fields
                        .iter()
                        .any(|field| field["name"] == "total_input_power")
                }));
                assert_eq!(record["unknown_fields"]["future_field"], "retained");
            }
            let requests = peer.await.unwrap();
            assert!(
                requests
                    .iter()
                    .skip(1)
                    .all(|request| request.starts_with(b"GET "))
            );
            let last = String::from_utf8_lossy(requests.last().unwrap());
            assert!(last.contains("getDeviceBusinessAttributes"));
            assert!(last.contains("pk=PK"));
        }
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test]
    async fn cli_raw_routes_selected_modes_and_keeps_same_name_devices_over_mqtt() {
        let (endpoint, peer) = mock_api(vec![
            r#"{"code":200,"data":{"accessToken":{"token":"header.eyJ1aWQiOiJzeW50aGV0aWMtdXNlciJ9.signature"}}}"#,
            r#"{"code":200,"data":{"list":[{"productKey":"PK","deviceKey":"DK","deviceName":"Station","productName":"E300LFP"}]}}"#,
            r#"{"code":200,"data":{"properties":[]}}"#,
        ]).await;
        let absent = setup_temp_dir().join("config.yaml");
        let mut cli = Cli::try_parse_from([
            "pecron",
            "--config",
            absent.to_str().unwrap(),
            "--email",
            "synthetic@example.invalid",
            "--password",
            "synthetic-password",
            "--region",
            "us",
            "--mode",
            "mqtt",
            "raw",
        ])
        .unwrap();
        let connector = RecoveryTestMqttConnector::default();
        cli.test_endpoint = Some(endpoint);
        cli.test_startup_mqtt_connector = Some(Arc::new(connector.clone()));
        cli.test_collection_window = Some(Duration::from_secs(1));
        let collection = tokio::spawn(async move { super::run_raw_collection(&cli, false).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if !connector.published.lock().await.is_empty() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
        connector.events.send(crate::MqttConnectionEvent::Message {
            topic: "q/2/d/qdPKDK/bus_".into(),
            payload: br#"{"data":{"kv":{"total_output_power":55,"future_sensor":"kept","api_token":"synthetic-mqtt-secret"}}}"#.to_vec(),
        }).unwrap();
        let output = collection.await.unwrap().unwrap().unwrap();
        assert_eq!(output["PK::DK"]["source"], "cloud_mqtt");
        assert_eq!(output["PK::DK"]["raw"]["total_output_power"], 55);
        assert_eq!(output["PK::DK"]["raw"]["future_sensor"], "kept");
        assert_eq!(output["PK::DK"]["raw"]["api_token"], "[REDACTED]");
        let publishes = connector.published.lock().await;
        assert!(!publishes.is_empty());
        for (topic, bytes, qos) in publishes.iter() {
            assert_eq!(topic, "q/1/d/qdPKDK/bus");
            assert_eq!(*qos, 1);
            assert_eq!(
                crate::protocol::parse_unstuffed_packet(bytes)
                    .unwrap()
                    .command,
                0x0011
            );
        }
        assert_eq!(peer.await.unwrap().len(), 3);
    }

    #[tokio::test]
    async fn setup_uses_explicit_regeneration_fallback_after_http_404() {
        let (endpoint, server) = mock_api_statuses(vec![
            (
                200,
                r#"{"code":200,"data":{"properties":[{"code":"battery_percentage","name":"Battery","dataType":"INT","subType":"R"}]}}"#,
            ),
            (404, r#"{"message":"read-only route unavailable"}"#),
            (
                200,
                r#"{"code":200,"data":{"authKey":"AQIDBAUGBwgJCgsMDQ4PEA=="}}"#,
            ),
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let account_devices = vec![Device {
            device_name: "Cabin E300".into(),
            product_key: "PK-ONE".into(),
            device_key: "DK-ONE".into(),
            ..Device::default()
        }];
        let config = prepare_setup_config(
            &client,
            AppConfig {
                devices: vec![ConfigDevice {
                    product_key: "PK-ONE".into(),
                    device_key: "DK-ONE".into(),
                    auth_key: Some(SecretString::new("")),
                    ..ConfigDevice::default()
                }],
                ..AppConfig::default()
            },
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::US,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: true,
            },
        )
        .await
        .unwrap();
        assert_eq!(
            config.devices[0].auth_key.as_ref().unwrap().expose_secret(),
            "AQIDBAUGBwgJCgsMDQ4PEA=="
        );
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 3);
        let requests = requests
            .iter()
            .map(|request| String::from_utf8_lossy(request).into_owned())
            .collect::<Vec<_>>();
        assert!(requests[0].starts_with("GET /v2/binding/enduserapi/productTSL?"));
        assert!(requests[1].starts_with("POST /v2/binding/enduserapi/getAuthKey "));
        assert!(requests[2].starts_with("POST /v2/binding/enduserapi/regenerateAuthKey "));
    }

    #[tokio::test]
    async fn malformed_live_tsl_setup_persists_authoritative_empty_cache() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"properties":[{"code":"valid_switch","id":731,"dataType":"BOOL","subType":"RW"},{"code":"ac_switch_hm","id":"40","dataType":"BOOL","subType":"R"}]}}"#,
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let account_devices = vec![Device {
            device_name: "Cabin E300".into(),
            product_key: "PK-ONE".into(),
            device_key: "DK-ONE".into(),
            ..Device::default()
        }];
        let configured = prepare_setup_config(
            &client,
            AppConfig {
                devices: vec![ConfigDevice {
                    product_key: "PK-ONE".into(),
                    device_key: "DK-ONE".into(),
                    auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                    ..ConfigDevice::default()
                }],
                ..AppConfig::default()
            },
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::US,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();

        assert!(configured.devices[0].tsl_cache_authoritative);
        assert_eq!(configured.devices[0].tsl_cache, Some(Vec::new()));
        assert_eq!(
            cached_tsl_properties(Some(&configured.devices[0])),
            Vec::<crate::TslProperty>::new()
        );
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn setup_workflow_fetches_only_selected_bound_device_and_preserves_local_settings() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"properties":[{"code":"battery_percentage","name":"Battery","dataType":"INT","subType":"R"}]}}"#,
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");

        let account_devices = vec![
            Device {
                device_name: "Cabin E300".into(),
                product_key: "PK-ONE".into(),
                device_key: "DK-ONE".into(),
                ..Device::default()
            },
            Device {
                device_name: "Workshop E300".into(),
                product_key: "PK-TWO".into(),
                device_key: "DK-TWO".into(),
                ..Device::default()
            },
        ];
        let existing = AppConfig {
            devices: vec![ConfigDevice {
                product_key: "PK-ONE".into(),
                device_key: "DK-ONE".into(),
                name: "Cabin E300".into(),
                auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                lan_ip: Some("192.168.1.45".parse().unwrap()),
                ble_address: Some("AA:BB:CC:DD:EE:FF".into()),
                ble_enabled: Some(true),
                controls: Some(serde_json::json!({"ac_switch_hm": "override"})),
                ..ConfigDevice::default()
            }],
            poll_interval: 83,
            ..AppConfig::default()
        };

        let configured = prepare_setup_config(
            &client,
            existing,
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::EU,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(configured.region, ConfigRegion::Eu);
        assert_eq!(configured.transport, crate::TransportMode::WifiOnly);
        assert_eq!(configured.poll_interval, 83);
        assert_eq!(configured.alerts.low_battery_percent, Some(20));
        assert_eq!(configured.devices.len(), 1);
        let device = &configured.devices[0];
        assert_eq!(device.device_key, "DK-ONE");
        assert_eq!(device.lan_ip.unwrap().to_string(), "192.168.1.45");
        assert_eq!(device.ble_address.as_deref(), Some("AA:BB:CC:DD:EE:FF"));
        assert_eq!(device.ble_enabled, Some(true));
        assert_eq!(
            device.controls,
            Some(serde_json::json!({"ac_switch_hm": "override"}))
        );
        assert_eq!(
            device.auth_key.as_ref().unwrap().expose_secret(),
            "AQIDBAUGBwgJCgsMDQ4PEA=="
        );
        assert_eq!(device.tsl_cache.as_ref().unwrap().len(), 1);
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 1);
        let captured = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
        assert!(captured.starts_with("get /v2/binding/enduserapi/producttsl?"));
        assert!(captured.contains("pk=pk-one"));
        assert!(!captured.contains("dk=dk-one"));
        assert!(!captured.contains("pk-two"));

        let config_dir = setup_temp_dir();
        fs::create_dir_all(&config_dir).unwrap();
        let config_path = config_dir.join("config.yaml");
        let cli =
            Cli::try_parse_from(["pecron", "--config", config_path.to_str().unwrap(), "setup"])
                .unwrap();
        let store = save_setup_config(&cli, &configured).unwrap();
        let saved = store.load().unwrap();
        assert_eq!(saved.devices.len(), 1);
        assert_eq!(saved.devices[0].device_key, "DK-ONE");
        assert_eq!(
            saved.password.as_ref().unwrap().expose_secret(),
            "synthetic-password"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&config_path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(config_dir).unwrap();
    }

    #[tokio::test]
    async fn setup_full_identity_selector_is_order_independent_for_duplicate_device_keys() {
        for reverse_account_rows in [false, true] {
            let (endpoint, server) = mock_api(vec![
                r#"{"code":200,"data":{"properties":[{"code":"battery_percentage","name":"Battery","dataType":"INT","subType":"R"}]}}"#,
            ])
            .await;
            let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
            client.set_test_access_token("synthetic-access-token");
            let mut account_devices = vec![
                Device {
                    device_name: "First station".into(),
                    product_key: "PK-ONE".into(),
                    device_key: "DK-SHARED".into(),
                    ..Device::default()
                },
                Device {
                    device_name: "Second station".into(),
                    product_key: "PK-TWO".into(),
                    device_key: "dk-shared".into(),
                    ..Device::default()
                },
            ];
            if reverse_account_rows {
                account_devices.reverse();
            }
            let configured = prepare_setup_config(
                &client,
                AppConfig {
                    devices: vec![ConfigDevice {
                        product_key: "PK-TWO".into(),
                        device_key: "dk-shared".into(),
                        name: "Saved second station".into(),
                        auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                        ..ConfigDevice::default()
                    }],
                    ..AppConfig::default()
                },
                SetupConfigOptions {
                    email: "synthetic@example.invalid".into(),
                    password: SecretString::new("synthetic-password"),
                    region: Region::US,
                    account_devices: &account_devices,
                    selected_device_keys: &["PK-TWO::dk-shared".into()],
                    poll_interval: None,
                    low_battery_threshold: None,
                    transport: crate::TransportMode::WifiOnly,
                    allow_auth_key_regeneration: false,
                },
            )
            .await
            .unwrap();

            assert_eq!(configured.devices.len(), 1);
            assert_eq!(configured.devices[0].product_key, "PK-TWO");
            assert_eq!(configured.devices[0].device_key, "dk-shared");
            assert_eq!(configured.devices[0].name, "Second station");
            assert_eq!(
                configured.devices[0]
                    .auth_key
                    .as_ref()
                    .unwrap()
                    .expose_secret(),
                "AQIDBAUGBwgJCgsMDQ4PEA=="
            );
            let requests = server.await.unwrap();
            assert_eq!(requests.len(), 1);
            let captured = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
            assert!(captured.contains("pk=pk-two"));
        }
    }

    #[tokio::test]
    async fn setup_caches_default_controls_when_live_tsl_is_empty() {
        let (endpoint, server) = mock_api(vec![r#"{"code":200,"data":{"properties":[]}}"#]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let account_devices = vec![Device {
            device_name: "Cabin E300".into(),
            product_key: "PK-ONE".into(),
            device_key: "DK-ONE".into(),
            ..Device::default()
        }];

        let config = prepare_setup_config(
            &client,
            AppConfig {
                devices: vec![ConfigDevice {
                    product_key: "PK-ONE".into(),
                    device_key: "DK-ONE".into(),
                    auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                    ..ConfigDevice::default()
                }],
                ..AppConfig::default()
            },
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::US,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();

        let cached = config.devices[0]
            .tsl_cache
            .as_ref()
            .unwrap()
            .iter()
            .filter_map(|value| serde_json::from_value::<crate::TslProperty>(value.clone()).ok())
            .collect::<Vec<_>>();
        assert_eq!(cached.len(), 15);
        assert_eq!(cached[0].code, "ac_switch_hm");
        assert_eq!(cached[0].datapoint_id, Some(40));
        assert!(cached[0].writable);
        assert_eq!(config.devices[0].tsl_cache_is_default, Some(true));
        assert!(cached_tsl_catalog(Some(&config.devices[0])).is_none());
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn malformed_live_tsl_authoritative_empty_cache_is_released_by_valid_empty_catalog() {
        let (endpoint, server) = mock_api(vec![r#"{"code":200,"data":{"properties":[]}}"#]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let account_devices = vec![Device {
            device_name: "Cabin E300".into(),
            product_key: "PK-ONE".into(),
            device_key: "DK-ONE".into(),
            ..Device::default()
        }];
        let config = prepare_setup_config(
            &client,
            AppConfig {
                devices: vec![ConfigDevice {
                    product_key: "PK-ONE".into(),
                    device_key: "DK-ONE".into(),
                    auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                    tsl_cache: Some(Vec::new()),
                    tsl_cache_authoritative: true,
                    ..ConfigDevice::default()
                }],
                ..AppConfig::default()
            },
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::US,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();

        assert!(!config.devices[0].tsl_cache_authoritative);
        assert_eq!(config.devices[0].tsl_cache_is_default, Some(true));
        assert!(cached_tsl_catalog(Some(&config.devices[0])).is_none());
        let selected = crate::controls::select_control_tsl_catalog(
            None,
            cached_tsl_catalog(Some(&config.devices[0])),
        );
        assert_eq!(selected.len(), 15);
        assert_eq!(selected[0].datapoint_id, Some(40));
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn malformed_live_tsl_does_not_reuse_setup_synthesized_defaults() {
        let (empty_endpoint, empty_server) =
            mock_api(vec![r#"{"code":200,"data":{"properties":[]}}"#]).await;
        let mut empty_client = CloudClient::with_test_endpoint(Region::US, empty_endpoint);
        empty_client.set_test_access_token("synthetic-access-token");
        let account_devices = vec![Device {
            device_name: "Cabin E300".into(),
            product_key: "PK-ONE".into(),
            device_key: "DK-ONE".into(),
            ..Device::default()
        }];
        let configured = prepare_setup_config(
            &empty_client,
            AppConfig {
                devices: vec![ConfigDevice {
                    product_key: "PK-ONE".into(),
                    device_key: "DK-ONE".into(),
                    auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                    ..ConfigDevice::default()
                }],
                ..AppConfig::default()
            },
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::US,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();
        empty_server.await.unwrap();

        let (malformed_endpoint, malformed_server) = mock_api(vec![
            r#"{"code":200,"data":{"properties":[{"code":"ac_switch_hm","id":"40","dataType":"BOOL","subType":"RW"}]}}"#,
        ])
        .await;
        let mut malformed_client = CloudClient::with_test_endpoint(Region::US, malformed_endpoint);
        malformed_client.set_test_access_token("synthetic-access-token");
        let live = malformed_client
            .get_product_tsl_catalog(&account_devices[0])
            .await
            .unwrap();
        assert!(!live.is_complete());
        let cached = cached_tsl_catalog(Some(&configured.devices[0]));
        assert!(cached.is_none());
        assert!(crate::controls::select_control_tsl_catalog(Some(live), cached).is_empty());
        malformed_server.await.unwrap();
    }

    #[tokio::test]
    async fn setup_uses_nonempty_sparse_cache_when_live_tsl_request_fails() {
        let (endpoint, server) = mock_api_statuses(vec![(503, r#"{"message":"offline"}"#)]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let account_devices = vec![Device {
            device_name: "Cabin E300".into(),
            product_key: "PK-ONE".into(),
            device_key: "DK-ONE".into(),
            ..Device::default()
        }];
        let existing = AppConfig {
            devices: vec![ConfigDevice {
                product_key: "PK-ONE".into(),
                device_key: "DK-ONE".into(),
                auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                tsl_cache: Some(vec![serde_json::json!({
                    "code": "ac_switch_hm",
                    "id": 40,
                    "name": "AC reported read-only",
                    "data_type": "BOOL",
                    "sub_type": "R",
                    "writable": false
                })]),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };

        let config = prepare_setup_config(
            &client,
            existing,
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::US,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();

        let cached = cached_tsl_properties(Some(&config.devices[0]));
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].code, "ac_switch_hm");
        assert!(!cached[0].writable);
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn setup_preserves_nonempty_malformed_cache_when_live_tsl_request_fails() {
        let (endpoint, server) = mock_api_statuses(vec![(503, r#"{"message":"offline"}"#)]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let account_devices = vec![Device {
            device_name: "Cabin E300".into(),
            product_key: "PK-ONE".into(),
            device_key: "DK-ONE".into(),
            ..Device::default()
        }];
        let malformed_cache = vec![serde_json::json!({
            "code": "ac_switch_hm",
            "id": 40,
            "name": "Malformed AC metadata",
            "data_type": {"unexpected": "object"},
            "sub_type": "RW",
            "writable": true
        })];
        let existing = AppConfig {
            devices: vec![ConfigDevice {
                product_key: "PK-ONE".into(),
                device_key: "DK-ONE".into(),
                auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                tsl_cache: Some(malformed_cache.clone()),
                ..ConfigDevice::default()
            }],
            ..AppConfig::default()
        };

        let config = prepare_setup_config(
            &client,
            existing,
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::US,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: None,
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();

        assert_eq!(config.devices[0].tsl_cache, Some(malformed_cache));
        assert!(
            super::cached_tsl_catalog(Some(&config.devices[0]))
                .unwrap()
                .is_empty()
        );
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn cli_cadence_entrypoint_status_cadence_setup_persists_the_explicit_setup_interval() {
        let (endpoint, server) = mock_api(vec![
            r#"{"code":200,"data":{"properties":[{"code":"custom_limit","id":999,"name":"Custom limit","dataType":"INT","subType":"R"}]}}"#,
        ])
        .await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");

        let account_devices = vec![
            Device {
                device_name: "Cabin E300".into(),
                product_key: "PK-ONE".into(),
                device_key: "DK-ONE".into(),
                ..Device::default()
            },
            Device {
                device_name: "Workshop E300".into(),
                product_key: "PK-TWO".into(),
                device_key: "DK-TWO".into(),
                ..Device::default()
            },
        ];
        let existing = AppConfig {
            devices: vec![ConfigDevice {
                product_key: "PK-ONE".into(),
                device_key: "DK-ONE".into(),
                name: "Cabin E300".into(),
                auth_key: Some(SecretString::new("AQIDBAUGBwgJCgsMDQ4PEA==")),
                lan_ip: Some("192.168.1.45".parse().unwrap()),
                ble_address: Some("AA:BB:CC:DD:EE:FF".into()),
                ble_enabled: Some(true),
                controls: Some(serde_json::json!({"ac_switch_hm": "override"})),
                ..ConfigDevice::default()
            }],
            poll_interval: 70,
            ..AppConfig::default()
        };

        let configured = prepare_setup_config(
            &client,
            existing,
            SetupConfigOptions {
                email: "synthetic@example.invalid".into(),
                password: SecretString::new("synthetic-password"),
                region: Region::EU,
                account_devices: &account_devices,
                selected_device_keys: &["DK-ONE".into()],
                poll_interval: Some(83),
                low_battery_threshold: None,
                transport: crate::TransportMode::WifiOnly,
                allow_auth_key_regeneration: false,
            },
        )
        .await
        .unwrap();
        assert_eq!(configured.region, ConfigRegion::Eu);
        assert_eq!(configured.transport, crate::TransportMode::WifiOnly);
        assert_eq!(configured.poll_interval, 83);
        assert_eq!(configured.alerts.low_battery_percent, Some(20));
        assert_eq!(configured.devices.len(), 1);
        let device = &configured.devices[0];
        assert_eq!(device.device_key, "DK-ONE");
        assert_eq!(device.lan_ip.unwrap().to_string(), "192.168.1.45");
        assert_eq!(device.ble_address.as_deref(), Some("AA:BB:CC:DD:EE:FF"));
        assert_eq!(device.ble_enabled, Some(true));
        assert_eq!(
            device.controls,
            Some(serde_json::json!({"ac_switch_hm": "override"}))
        );
        assert_eq!(
            device.auth_key.as_ref().unwrap().expose_secret(),
            "AQIDBAUGBwgJCgsMDQ4PEA=="
        );
        assert_eq!(device.tsl_cache.as_ref().unwrap().len(), 1);
        let typed_tsl = device
            .tsl_cache
            .as_ref()
            .unwrap()
            .iter()
            .filter_map(crate::TslProperty::from_api)
            .collect::<Vec<_>>();
        assert_eq!(typed_tsl[0].datapoint_id, Some(999));
        assert_eq!(
            crate::TslProperty::datapoint_map(&typed_tsl).get(&999),
            Some(&"custom_limit".to_owned())
        );
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 1);
        let captured = String::from_utf8_lossy(&requests[0]).to_ascii_lowercase();
        assert!(captured.starts_with("get /v2/binding/enduserapi/producttsl?"));
        assert!(captured.contains("pk=pk-one"));
        assert!(!captured.contains("dk=dk-one"));
        assert!(!captured.contains("pk-two"));

        let config_dir = setup_temp_dir();
        fs::create_dir_all(&config_dir).unwrap();
        let config_path = config_dir.join("config.yaml");
        let cli =
            Cli::try_parse_from(["pecron", "--config", config_path.to_str().unwrap(), "setup"])
                .unwrap();
        let store = save_setup_config(&cli, &configured).unwrap();
        let saved = store.load().unwrap();
        assert_eq!(saved.poll_interval, 83);
        assert_eq!(saved.devices.len(), 1);
        assert_eq!(saved.devices[0].device_key, "DK-ONE");
        let saved_tsl = cached_tsl_properties(Some(&saved.devices[0]));
        assert_eq!(saved_tsl[0].datapoint_id, Some(999));
        let saved_map = crate::TslProperty::datapoint_map(&saved_tsl);
        assert_eq!(saved_map.get(&999), Some(&"custom_limit".to_owned()));
        let decoded = crate::protocol::fields_to_map(
            &[crate::protocol::TtlvField {
                id: 999,
                value: crate::protocol::TtlvValue::Number(7.0),
            }],
            Some(&saved_map),
        )
        .unwrap();
        assert_eq!(decoded["custom_limit"], 7);
        assert_eq!(
            saved.password.as_ref().unwrap().expose_secret(),
            "synthetic-password"
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&config_path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        fs::remove_dir_all(config_dir).unwrap();
    }
}

#[cfg(all(test, feature = "cloud-mqtt"))]
mod high_frequency_warmup_tests {
    use std::{sync::Arc, time::Duration};

    use tokio::sync::mpsc;

    use super::{
        high_frequency_warmup_allowed, high_frequency_warmup_requested, run_warmup_until_shutdown,
    };
    use crate::{
        Device, Result, TransportMode,
        warmup::{
            HighFrequencyReportingControl, HighFrequencyWarmupPolicy, HighFrequencyWarmupSession,
            HighFrequencyWarmupTarget,
        },
    };

    struct Control(mpsc::UnboundedSender<i64>);

    #[async_trait::async_trait]
    impl HighFrequencyReportingControl for Control {
        async fn set_reporting(&self, _device: &Device, value: i64) -> Result<bool> {
            let _ = self.0.send(value);
            Ok(true)
        }
    }

    fn control() -> (Arc<Control>, mpsc::UnboundedReceiver<i64>) {
        let (sender, receiver) = mpsc::unbounded_channel();
        (Arc::new(Control(sender)), receiver)
    }

    fn target() -> HighFrequencyWarmupTarget {
        HighFrequencyWarmupTarget {
            device: Device {
                device_key: "synthetic".into(),
                ..Device::default()
            },
            model: "E1500".into(),
            online: Some(true),
        }
    }

    #[test]
    fn high_frequency_reporting_requires_auto_or_cloud_and_connected_mqtt() {
        for mode in [TransportMode::Automatic, TransportMode::CloudOnly] {
            assert!(high_frequency_warmup_allowed(mode, true));
            assert!(!high_frequency_warmup_allowed(mode, false));
        }
        for mode in [
            TransportMode::RestOnly,
            TransportMode::LocalOnly,
            TransportMode::WifiOnly,
            TransportMode::BleOnly,
            TransportMode::MqttOnly,
        ] {
            assert!(!high_frequency_warmup_allowed(mode, true));
            assert!(!high_frequency_warmup_allowed(mode, false));
        }
    }

    #[test]
    fn diagnostics_never_request_high_frequency_reporting_warmup() {
        // The upstream --diagnose branch performs account/catalog/status reads
        // but never calls _enable_high_freq_reporting. Keep that distinction
        // at the shared Rust monitor boundary: status/monitor/TUI pass true,
        // while run_diagnostics passes false.
        assert!(!high_frequency_warmup_requested(
            false,
            TransportMode::Automatic,
            true,
            60,
        ));
        assert!(!high_frequency_warmup_requested(
            false,
            TransportMode::CloudOnly,
            true,
            60,
        ));
        assert!(high_frequency_warmup_requested(
            true,
            TransportMode::Automatic,
            true,
            60,
        ));
        assert!(high_frequency_warmup_requested(
            true,
            TransportMode::CloudOnly,
            true,
            60,
        ));
    }

    #[tokio::test]
    async fn upstream_warmup_option_spelling_preserves_disable_for_managed_controls() {
        for window in [0, 45] {
            let config: crate::AppConfig =
                serde_norway::from_str(&format!("high_freq_warmup_seconds: {window}")).unwrap();
            let (backend, mut calls) = control();
            let warmup = if high_frequency_warmup_requested(
                true,
                TransportMode::Automatic,
                true,
                config.high_frequency_warmup_seconds,
            ) {
                Some(
                    HighFrequencyWarmupSession::start(
                        HighFrequencyWarmupPolicy {
                            duration: Duration::from_secs(config.high_frequency_warmup_seconds),
                            stagger: Duration::ZERO,
                            ..HighFrequencyWarmupPolicy::default()
                        },
                        [target()],
                        backend,
                    )
                    .await
                    .unwrap(),
                )
            } else {
                None
            };
            if window == 0 {
                assert!(warmup.is_none());
            } else {
                assert_eq!(calls.try_recv().unwrap(), 3);
                warmup.unwrap().finish().await;
                assert_eq!(calls.try_recv().unwrap(), 0);
            }
            assert!(calls.try_recv().is_err());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn high_frequency_reporting_restores_when_monitor_warmup_expires() {
        let (control, mut calls) = control();
        let session = HighFrequencyWarmupSession::start(
            HighFrequencyWarmupPolicy {
                enabled: true,
                duration: Duration::from_secs(10),
                stagger: Duration::ZERO,
            },
            [target()],
            control,
        )
        .await
        .unwrap();
        assert_eq!(calls.recv().await, Some(3));

        let (_shutdown, receiver) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(run_warmup_until_shutdown(
            session,
            receiver,
            Arc::new(crate::CloudAvailabilityCache::default()),
        ));
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(10)).await;
        task.await.unwrap();
        assert_eq!(calls.recv().await, Some(0));
    }

    #[tokio::test]
    async fn high_frequency_reporting_restores_when_monitor_stops_early() {
        let (control, mut calls) = control();
        let session = HighFrequencyWarmupSession::start(
            HighFrequencyWarmupPolicy {
                enabled: true,
                duration: Duration::from_secs(60),
                stagger: Duration::ZERO,
            },
            [target()],
            control,
        )
        .await
        .unwrap();
        assert_eq!(calls.recv().await, Some(3));

        let (shutdown, receiver) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(run_warmup_until_shutdown(
            session,
            receiver,
            Arc::new(crate::CloudAvailabilityCache::default()),
        ));
        let _ = shutdown.send(true);
        task.await.unwrap();
        assert_eq!(calls.recv().await, Some(0));
    }

    #[tokio::test]
    async fn cli_monitor_signal_interrupts_wait_and_cleans_up() {
        use super::{
            MonitorInterrupt, MonitorStreamTasks, run_monitor_status_once, run_monitor_stream,
            wait_for_monitor_stop,
        };
        use crate::{
            AlertConfig, AlertManager, Monitor, MonitorDevice, MonitorPolicy, SourceObservation,
            StatusSource, TransportCoordinator, TransportKind, TransportPolicy,
        };
        use async_trait::async_trait;
        use tokio::sync::Notify;

        struct Source {
            requested: Arc<Notify>,
            stall: bool,
        }
        #[async_trait]
        impl StatusSource for Source {
            fn kind(&self) -> TransportKind {
                TransportKind::Wifi
            }

            async fn read_status(&self, _: &str) -> crate::Result<Option<SourceObservation>> {
                self.requested.notify_one();
                if self.stall {
                    std::future::pending().await
                } else {
                    Ok(Some(SourceObservation::now(
                        serde_json::json!({"host_packet_data_jdb":{"host_packet_voltage":52}})
                            .as_object()
                            .unwrap()
                            .clone(),
                    )))
                }
            }
        }

        for (one_shot, stall) in [(true, true), (false, true), (false, false)] {
            let (control, mut calls) = control();
            let warmup = HighFrequencyWarmupSession::start(
                HighFrequencyWarmupPolicy {
                    enabled: true,
                    duration: Duration::from_secs(60),
                    stagger: Duration::ZERO,
                },
                [target()],
                control,
            )
            .await
            .unwrap();
            assert_eq!(calls.recv().await, Some(3));
            let mode = TransportMode::WifiOnly;
            let interval = Duration::from_secs(70);
            let requested = Arc::new(Notify::new());
            let coordinator = Arc::new(
                TransportCoordinator::new(
                    TransportPolicy::new(mode, interval).unwrap(),
                    "E1500",
                    vec![Arc::new(Source {
                        requested: requested.clone(),
                        stall,
                    })],
                )
                .unwrap(),
            );
            let monitor = Monitor::new(
                MonitorPolicy::new(interval, mode).unwrap(),
                vec![MonitorDevice::new(target().device, coordinator)],
            )
            .unwrap();
            let (signal, injected) = tokio::sync::watch::channel(false);
            let mut interrupt = MonitorInterrupt::start(Some(injected));
            let operation = tokio::spawn(async move {
                let cloud_availability = Arc::new(crate::CloudAvailabilityCache::default());
                let stop = wait_for_monitor_stop(&mut interrupt.receiver);
                if one_shot {
                    let snapshot = run_monitor_status_once(
                        monitor,
                        Some(warmup),
                        cloud_availability,
                        None,
                        stop,
                    )
                    .await
                    .unwrap();
                    assert!(snapshot.is_none());
                } else {
                    let mut alerts = AlertManager::new(AlertConfig::default()).unwrap();
                    run_monitor_stream(
                        monitor,
                        &mut alerts,
                        false,
                        false,
                        MonitorStreamTasks {
                            warmup: Some(warmup),
                            cloud_availability,
                            rules: None,
                            cloud_recovery: None,
                            restore: None,
                            ha_snapshots: None,
                        },
                        stop,
                    )
                    .await
                    .unwrap();
                }
                // Warm-up cleanup must finish before either host returns.
                assert_eq!(calls.try_recv().unwrap(), 0);
                assert!(calls.try_recv().is_err());
            });
            tokio::time::timeout(Duration::from_secs(1), requested.notified())
                .await
                .unwrap();
            if !stall {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            signal.send(true).unwrap();
            tokio::time::timeout(Duration::from_secs(1), operation)
                .await
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test]
    async fn cli_monitor_signal_interrupts_wait_and_cleans_up_during_warmup_enable() {
        struct StalledEnable(mpsc::UnboundedSender<i64>);
        #[async_trait::async_trait]
        impl crate::warmup::HighFrequencyReportingControl for StalledEnable {
            async fn set_reporting(&self, _: &Device, value: i64) -> crate::Result<bool> {
                self.0.send(value).unwrap();
                if value == 3 {
                    std::future::pending().await
                } else {
                    Ok(true)
                }
            }
        }
        let (calls, mut observed) = mpsc::unbounded_channel();
        let (signal, receiver) = tokio::sync::watch::channel(false);
        let operation = tokio::spawn(async move {
            let warmup = HighFrequencyWarmupSession::start_interruptible(
                HighFrequencyWarmupPolicy {
                    enabled: true,
                    duration: Duration::from_secs(60),
                    stagger: Duration::ZERO,
                },
                [target(), target()],
                Arc::new(StalledEnable(calls)),
                Some(receiver),
            )
            .await
            .unwrap();
            warmup.finish().await
        });
        assert_eq!(observed.recv().await, Some(3));
        signal.send(true).unwrap();
        let report = tokio::time::timeout(Duration::from_secs(1), operation)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(report.restored_devices, 1);
        assert_eq!(observed.recv().await, Some(0));
        assert!(observed.try_recv().is_err());
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test(start_paused = true)]
    async fn high_frequency_reporting_restores_when_mqtt_disconnects() {
        let mqtt = crate::MqttStatusCache::default();
        let cloud_availability = mqtt.cloud_availability();
        mqtt.record_event(&crate::CloudMqttEvent::Connected).await;
        let (control, mut calls) = control();
        let session = HighFrequencyWarmupSession::start(
            HighFrequencyWarmupPolicy {
                enabled: true,
                duration: Duration::from_secs(60),
                stagger: Duration::ZERO,
            },
            [target()],
            control,
        )
        .await
        .unwrap();
        assert_eq!(calls.recv().await, Some(3));

        let (_shutdown, receiver) = tokio::sync::watch::channel(false);
        let task = tokio::spawn(run_warmup_until_shutdown(
            session,
            receiver,
            cloud_availability,
        ));
        mqtt.record_event(&crate::CloudMqttEvent::Disconnected {
            reason: "synthetic disconnect".into(),
        })
        .await;
        tokio::time::advance(Duration::from_millis(100)).await;
        task.await.unwrap();
        assert_eq!(calls.recv().await, Some(0));
    }
}

#[cfg(test)]
mod managed_rule_collection_tests {
    use std::{
        collections::{HashMap, VecDeque},
        sync::{
            Arc, Mutex,
            atomic::{AtomicU64, AtomicUsize, Ordering},
        },
        time::Duration,
    };

    use async_trait::async_trait;
    use serde_json::json;

    #[cfg(feature = "tui")]
    use super::evaluate_tui_managed_rules_at;
    use super::{collect_status_with_rule_runtime, evaluate_managed_rules_at};
    use crate::{
        AppConfig, CloudMqttEvent, Device, DeviceStatus, DeviceTelemetry, ManagedRuleRuntime,
        Monitor, MonitorDevice, MonitorPolicy, MonitorQuality, MonitorSnapshot, MqttStatusCache,
        Result, RuleActionExecutor, RuleCommandRequest, RuleConfig, RuleDevice,
        TransportCoordinator, TransportKind, TransportMode, TransportPolicy, TslProperty,
        transport::selection::{
            MqttStatusRead, MqttStatusSubscription, SourceObservation, StatusSource,
        },
    };

    struct ScriptedStatusSource {
        reads: AtomicUsize,
        observations: Mutex<VecDeque<Option<SourceObservation>>>,
    }

    #[async_trait]
    impl StatusSource for ScriptedStatusSource {
        fn kind(&self) -> TransportKind {
            TransportKind::Wifi
        }

        async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            Ok(self
                .observations
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(None))
        }
    }

    struct DelayedMqttStatusSource {
        requests: Arc<AtomicUsize>,
        observation: Arc<Mutex<Option<SourceObservation>>>,
        delay: Duration,
        battery_percentage: i64,
    }

    struct CountedMqttSubscriptionSource {
        subscription: MqttStatusSubscription,
        requests: Arc<AtomicUsize>,
    }

    struct GatedMqttWatermarkSource {
        subscription: MqttStatusSubscription,
        block_device_key: Option<String>,
        watermark_reads: Arc<AtomicUsize>,
        first_watermark_read: Arc<tokio::sync::Notify>,
        release_first_watermark_read: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl StatusSource for CountedMqttSubscriptionSource {
        fn kind(&self) -> TransportKind {
            TransportKind::CloudMqtt
        }

        async fn request_status(&self, _device_key: &str) -> Result<()> {
            self.requests.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
            StatusSource::read_status(&self.subscription, device_key).await
        }

        async fn read_status_with_packets(
            &self,
            device_key: &str,
        ) -> Result<Option<MqttStatusRead>> {
            StatusSource::read_status_with_packets(&self.subscription, device_key).await
        }

        async fn wait_for_ingress_through(&self, arrival_id_cutoff: u64) {
            StatusSource::wait_for_ingress_through(&self.subscription, arrival_id_cutoff).await;
        }

        fn processed_arrival_stream_id(&self) -> Option<usize> {
            StatusSource::processed_arrival_stream_id(&self.subscription)
        }

        async fn processed_arrival_watermark(&self) -> Option<u64> {
            StatusSource::processed_arrival_watermark(&self.subscription).await
        }

        async fn read_status_with_packets_at_cutoff(
            &self,
            device_key: &str,
            cutoff: crate::transport::selection::SourceEventCutoff,
        ) -> Result<Option<MqttStatusRead>> {
            StatusSource::read_status_with_packets_at_cutoff(&self.subscription, device_key, cutoff)
                .await
        }
    }

    #[async_trait]
    impl StatusSource for GatedMqttWatermarkSource {
        fn kind(&self) -> TransportKind {
            TransportKind::CloudMqtt
        }

        async fn read_status(&self, device_key: &str) -> Result<Option<SourceObservation>> {
            StatusSource::read_status(&self.subscription, device_key).await
        }

        async fn read_status_with_packets(
            &self,
            device_key: &str,
        ) -> Result<Option<MqttStatusRead>> {
            StatusSource::read_status_with_packets(&self.subscription, device_key).await
        }

        async fn wait_for_ingress_through(&self, arrival_id_cutoff: u64) {
            StatusSource::wait_for_ingress_through(&self.subscription, arrival_id_cutoff).await;
        }

        fn processed_arrival_stream_id(&self) -> Option<usize> {
            StatusSource::processed_arrival_stream_id(&self.subscription)
        }

        async fn processed_arrival_watermark(&self) -> Option<u64> {
            let watermark = StatusSource::processed_arrival_watermark(&self.subscription).await;
            if self.watermark_reads.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first_watermark_read.notify_one();
                self.release_first_watermark_read.notified().await;
            }
            watermark
        }

        async fn read_status_with_packets_at_cutoff(
            &self,
            device_key: &str,
            cutoff: crate::transport::selection::SourceEventCutoff,
        ) -> Result<Option<MqttStatusRead>> {
            if self.block_device_key.as_deref() == Some(device_key) {
                return std::future::pending().await;
            }
            StatusSource::read_status_with_packets_at_cutoff(&self.subscription, device_key, cutoff)
                .await
        }
    }

    async fn settle_tasks() {
        for _ in 0..5 {
            tokio::task::yield_now().await;
        }
    }

    #[async_trait]
    impl StatusSource for DelayedMqttStatusSource {
        fn kind(&self) -> TransportKind {
            TransportKind::CloudMqtt
        }

        async fn request_status(&self, _device_key: &str) -> Result<()> {
            if self.requests.fetch_add(1, Ordering::SeqCst) == 0 {
                let observation = self.observation.clone();
                let delay = self.delay;
                let battery_percentage = self.battery_percentage;
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    *observation.lock().unwrap() = Some(SourceObservation::now(
                        json!({
                            "battery_percentage": battery_percentage,
                            "host_packet_data_jdb": {"host_packet_voltage": 52},
                            "battery_temp": 22
                        })
                        .as_object()
                        .unwrap()
                        .clone(),
                    ));
                });
            }
            Ok(())
        }

        async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
            Ok(self.observation.lock().unwrap().clone())
        }
    }

    #[derive(Default)]
    struct RecordingRuleExecutor {
        calls: Mutex<Vec<(String, String, bool)>>,
    }

    #[async_trait]
    impl RuleActionExecutor for RecordingRuleExecutor {
        async fn set_control(
            &self,
            device_key: &str,
            control: crate::ControlAlias,
            enabled: bool,
        ) -> Result<()> {
            self.calls.lock().unwrap().push((
                device_key.to_owned(),
                control.code().to_owned(),
                enabled,
            ));
            Ok(())
        }

        async fn run_command(&self, _request: RuleCommandRequest) -> Result<()> {
            Ok(())
        }
    }

    fn device(device_key: &str) -> Device {
        Device {
            device_key: device_key.into(),
            product_key: format!("product-{device_key}"),
            device_name: device_key.into(),
            product_name: "E1000LFP".into(),
            ..Device::default()
        }
    }

    fn telemetry_packet(battery_percentage: i64) -> Option<SourceObservation> {
        Some(SourceObservation::from_telemetry(
            DeviceTelemetry::from_json(&json!({
                "battery_percentage": battery_percentage,
                "host_packet_data_jdb": {"host_packet_voltage": 52},
                "total_output_power": 17
            }))
            .unwrap(),
        ))
    }

    fn managed_rule_status(
        device_key: &str,
        source: TransportKind,
        telemetry: Option<DeviceTelemetry>,
        fresh_observations: Option<Vec<crate::transport::selection::FreshTelemetryObservation>>,
    ) -> DeviceStatus {
        DeviceStatus {
            device_key: device_key.into(),
            device_name: device_key.into(),
            product_name: "synthetic".into(),
            model: "E1000LFP".into(),
            source: Some(source),
            cloud_availability: None,
            quality: MonitorQuality::Telemetry,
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
    }

    #[tokio::test]
    async fn human_watch_omits_repeated_and_incomplete_status_rows() {
        use super::{MonitorWatchOutput, consume_watch_snapshot};
        use crate::{
            AlertChannel, AlertDeliveryError, AlertEndpointConfig, AlertManager, AlertNotification,
            AlertSender, SecretString,
        };

        #[derive(Default)]
        struct RecordingAlerts(Mutex<Vec<String>>);

        #[async_trait]
        impl AlertSender for RecordingAlerts {
            async fn send(
                &self,
                _config: &crate::AlertConfig,
                _channel: AlertChannel,
                notification: &AlertNotification,
            ) -> std::result::Result<(), AlertDeliveryError> {
                self.0.lock().unwrap().push(notification.device_key.clone());
                Ok(())
            }
        }

        let mut watch = MonitorWatchOutput::Human(HashMap::new());
        let mut json_watch = MonitorWatchOutput::Json;
        let alerts = Arc::new(RecordingAlerts::default());
        let mut alert_manager = AlertManager::with_sender(
            crate::AlertConfig {
                low_battery_percent: Some(20),
                cooldown_minutes: Some(0),
                webhook: AlertEndpointConfig {
                    enabled: true,
                    url: Some(SecretString::new("https://example.invalid/pecron")),
                },
                ..Default::default()
            },
            alerts.clone(),
        )
        .unwrap();
        let state_path =
            std::env::temp_dir().join(format!("pecron-watch-rules-{}.json", uuid::Uuid::new_v4()));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "watch low battery".into(),
            device_key: Some("WATCH-A".into()),
            condition: json!({"battery_below": 20}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut rules = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new("WATCH-A", ["ac_switch_hm".to_owned()])],
        )
        .unwrap();
        let status = |key: &str, source, values: serde_json::Value, sequence: u64| {
            let telemetry = DeviceTelemetry::from_json(&values).unwrap();
            managed_rule_status(
                key,
                source,
                Some(telemetry.clone()),
                Some(vec![
                    crate::transport::selection::FreshTelemetryObservation {
                        source,
                        telemetry,
                        observed_at_unix_nanos: (1_700_000_000 + sequence) * 1_000_000_000,
                        local_time: "07:00".into(),
                        arrival_id: sequence,
                        ..Default::default()
                    },
                ]),
            )
        };
        let row = |key, battery, sequence| {
            status(
                key,
                TransportKind::Wifi,
                json!({
                    "host_packet_data_jdb": {"host_packet_electric_percentage":battery, "host_packet_voltage":52},
                    "dc_input_power":42,
                }),
                sequence,
            )
        };
        let snapshot = |a, b, sequence: u64| MonitorSnapshot {
            devices: vec![a, b],
            collected_at_unix_ms: (1_700_000_000 + sequence) * 1_000,
            arrival_id_cutoff: None,
        };

        let mut incomplete = snapshot(
            status(
                "WATCH-A",
                TransportKind::Wifi,
                json!({"battery_percentage": 18, "voltage": 52}),
                1,
            ),
            status(
                "WATCH-B",
                TransportKind::Wifi,
                json!({"ac_switch_hm": true}),
                1,
            ),
            1,
        );
        assert!(watch.render(&incomplete).unwrap().is_none());
        assert!(incomplete.to_human().contains("Device: WATCH-A"));
        incomplete.devices[0].cloud_availability = Some(crate::CloudAvailabilitySnapshot {
            online: Some(false),
            mqtt_connected: Some(false),
            ..Default::default()
        });
        let text = watch.render(&incomplete).unwrap().unwrap();
        assert!(text.contains("DISCONNECTED (reconnecting)"));
        assert!(!text.contains("Battery:"));
        assert!(!text.contains("local telemetry available"));
        assert!(watch.render(&incomplete).unwrap().is_none());

        for sequence in [2, 3] {
            let full = snapshot(
                row("WATCH-A", 18, sequence),
                row("WATCH-B", 65, sequence),
                sequence,
            );
            let rendered =
                consume_watch_snapshot(&full, &mut rules, &mut alert_manager, Some(&mut watch))
                    .await
                    .unwrap();
            if sequence == 2 {
                let rendered = rendered.unwrap();
                assert!(rendered.contains("Device: WATCH-A"));
                assert!(rendered.contains("Device: WATCH-B"));
                assert!(rendered.contains("Total Input:   42W"));
            } else {
                assert!(rendered.is_none());
            }
            let json = json_watch.render(&full).unwrap().unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&json).unwrap()["devices"]
                    .as_array()
                    .unwrap()
                    .len(),
                2
            );
        }
        assert_eq!(executor.calls.lock().unwrap().len(), 2);
        assert_eq!(*alerts.0.lock().unwrap(), ["WATCH-A", "WATCH-A"]);

        let changed = snapshot(row("WATCH-A", 18, 4), row("WATCH-B", 66, 4), 4);
        let text = watch.render(&changed).unwrap().unwrap();
        assert!(!text.contains("Device: WATCH-A"));
        assert!(text.contains("Device: WATCH-B"));

        let shutdown = json!({"host_packet_data_jdb":{"host_packet_electric_percentage":0, "host_packet_voltage":51}, "remain_time":0});
        let local = snapshot(
            status("WATCH-A", TransportKind::Wifi, shutdown.clone(), 5),
            row("WATCH-B", 66, 5),
            5,
        );
        assert!(watch.render(&local).unwrap().is_none());
        let remote = snapshot(
            status("WATCH-A", TransportKind::CloudRest, shutdown, 6),
            row("WATCH-B", 66, 6),
            6,
        );
        assert!(
            watch
                .render(&remote)
                .unwrap()
                .unwrap()
                .contains("Device: WATCH-A")
        );

        let mut offline = snapshot(
            managed_rule_status("WATCH-A", TransportKind::Wifi, None, None),
            row("WATCH-B", 66, 7),
            7,
        );
        assert!(
            watch
                .render(&offline)
                .unwrap()
                .unwrap()
                .contains("Status:        Offline")
        );
        assert!(watch.render(&offline).unwrap().is_none());
        offline.devices[0].cloud_availability = Some(crate::CloudAvailabilitySnapshot {
            online: Some(false),
            mqtt_connected: Some(false),
            system_error_code: Some(4021),
            ..Default::default()
        });
        let text = watch.render(&offline).unwrap().unwrap();
        assert!(text.contains("DISCONNECTED (reconnecting)"));
        assert!(text.contains("Pecron system code 4021"));
        offline.devices[0]
            .cloud_availability
            .as_mut()
            .unwrap()
            .mqtt_connected = Some(true);
        assert!(
            watch
                .render(&offline)
                .unwrap()
                .unwrap()
                .contains("Cloud MQTT:    CONNECTED")
        );
        assert!(watch.render(&offline).unwrap().is_none());
        let mut reconnect = snapshot(row("WATCH-A", 18, 8), row("WATCH-B", 66, 8), 8);
        reconnect.devices[0].cloud_availability = Some(crate::CloudAvailabilitySnapshot {
            online: Some(true),
            mqtt_connected: Some(false),
            ..Default::default()
        });
        assert!(
            watch
                .render(&reconnect)
                .unwrap()
                .unwrap()
                .contains("DISCONNECTED (reconnecting)")
        );
        reconnect.devices[0]
            .cloud_availability
            .as_mut()
            .unwrap()
            .mqtt_connected = Some(true);
        assert!(
            watch
                .render(&reconnect)
                .unwrap()
                .unwrap()
                .contains("Cloud:         ONLINE")
        );
        assert!(watch.render(&reconnect).unwrap().is_none());
        reconnect.devices[0]
            .cloud_availability
            .as_mut()
            .unwrap()
            .system_error_code = Some(4007);
        assert!(
            watch
                .render(&reconnect)
                .unwrap()
                .unwrap()
                .contains("Pecron system code 4007")
        );
        let _ = std::fs::remove_file(state_path);
    }

    async fn managed_rule_event_time_fixture(
        suffix: &str,
    ) -> (
        Option<ManagedRuleRuntime>,
        MonitorSnapshot,
        Arc<RecordingRuleExecutor>,
        String,
        std::path::PathBuf,
    ) {
        let device_a = device(&format!("EVENT-A-{suffix}"));
        let device_b = device(&format!("EVENT-B-{suffix}"));
        let cache = MqttStatusCache::default();
        let local_telemetry = DeviceTelemetry::from_json(&json!({
            "battery_percentage": 50,
            "host_packet_data_jdb": {"host_packet_voltage": 52},
            "total_output_power": 10
        }))
        .unwrap();
        let local_stamp = SourceObservation::from_telemetry(local_telemetry.clone());
        let local_event = crate::transport::selection::FreshTelemetryObservation {
            source: TransportKind::Wifi,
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
        let mqtt_event = CloudMqttEvent::Telemetry {
            device_key: device_b.device_key.clone(),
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
        };
        assert!(cache.record_event(&mqtt_event).await);
        let packet_id = cache.subscribe_ordered().read().await.packets[0].arrival_id;
        assert!(local_event.arrival_id < packet_id);

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-event-time-{suffix}-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules = vec![
            RuleConfig {
                name: "event minute arms state".into(),
                device_key: Some(device_a.device_key.clone()),
                condition: json!({"schedule": "07:00"}),
                action: json!({"set_state": {"mode": "armed"}}),
                cooldown_minutes: Some(0),
            },
            RuleConfig {
                name: "later cloud event sees state".into(),
                device_key: Some(device_b.device_key.clone()),
                condition: json!({"state": {"mode": "armed"}, "output_power_above": 1}),
                action: json!({"set_ac": true}),
                cooldown_minutes: Some(0),
            },
        ];
        let executor = Arc::new(RecordingRuleExecutor::default());
        let runtime = Some(
            ManagedRuleRuntime::from_config(
                &config,
                executor.clone(),
                vec![
                    RuleDevice::new(device_a.device_key.clone(), std::iter::empty()),
                    RuleDevice::new(device_b.device_key.clone(), ["ac_switch_hm".to_owned()]),
                ],
            )
            .unwrap()
            .unwrap()
            .with_ordered_mqtt_cursor(cache.subscribe_ordered()),
        );
        let snapshot = MonitorSnapshot {
            collected_at_unix_ms: 1,
            arrival_id_cutoff: Some(packet_id),
            devices: vec![
                managed_rule_status(&device_b.device_key, TransportKind::CloudMqtt, None, None),
                managed_rule_status(
                    &device_a.device_key,
                    TransportKind::Wifi,
                    Some(local_telemetry),
                    Some(vec![local_event]),
                ),
            ],
        };
        (runtime, snapshot, executor, device_b.device_key, state_path)
    }

    #[tokio::test]
    async fn status_collection_retries_preserve_and_evaluate_an_earlier_device_packet_once() {
        let device_a = device("CLI-RULE-A");
        let device_b = device("CLI-RULE-B");
        let source_a = Arc::new(ScriptedStatusSource {
            reads: AtomicUsize::new(0),
            observations: Mutex::new(VecDeque::from([telemetry_packet(20), None])),
        });
        let source_b = Arc::new(ScriptedStatusSource {
            reads: AtomicUsize::new(0),
            observations: Mutex::new(VecDeque::from([None, telemetry_packet(80)])),
        });
        let policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::LocalOnly)
            .unwrap()
            .with_collection_window(Duration::from_millis(40), Duration::from_millis(1))
            .unwrap();
        let transport_policy =
            TransportPolicy::new(TransportMode::LocalOnly, Duration::from_secs(1)).unwrap();
        let monitor = Monitor::new(
            policy,
            vec![
                MonitorDevice::new(
                    device_a.clone(),
                    Arc::new(
                        TransportCoordinator::new(
                            transport_policy.clone(),
                            "E1000LFP",
                            vec![source_a.clone()],
                        )
                        .unwrap(),
                    ),
                ),
                MonitorDevice::new(
                    device_b,
                    Arc::new(
                        TransportCoordinator::new(
                            transport_policy,
                            "E1000LFP",
                            vec![source_b.clone()],
                        )
                        .unwrap(),
                    ),
                ),
            ],
        )
        .unwrap();

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-rule-retry-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "low battery action".into(),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = Some(
            ManagedRuleRuntime::from_config(
                &config,
                executor.clone(),
                vec![RuleDevice::new(
                    device_a.device_key.clone(),
                    ["ac_switch_hm".to_owned()],
                )],
            )
            .unwrap()
            .unwrap(),
        );

        let snapshot = collect_status_with_rule_runtime(&monitor, &mut runtime)
            .await
            .unwrap();

        let status_a = snapshot
            .devices
            .iter()
            .find(|status| status.device_key == device_a.device_key)
            .unwrap();
        assert_eq!(source_a.reads.load(Ordering::SeqCst), 2);
        assert_eq!(source_b.reads.load(Ordering::SeqCst), 2);
        assert_eq!(status_a.fresh_observations.as_ref().unwrap().len(), 1);
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(device_a.device_key, "ac_switch_hm".into(), false)]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_status_collection_checks_late_mqtt_data_before_retrying() {
        let requests = Arc::new(AtomicUsize::new(0));
        let observation = Arc::new(Mutex::new(None));
        let source: Arc<dyn StatusSource> = Arc::new(DelayedMqttStatusSource {
            requests: requests.clone(),
            observation,
            delay: Duration::from_secs(6),
            battery_percentage: 77,
        });
        let policy =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let coordinator =
            Arc::new(TransportCoordinator::new(policy, "E1000LFP", vec![source]).unwrap());
        let monitor_policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
            .unwrap()
            .with_collection_window(Duration::from_secs(15), Duration::from_secs(10))
            .unwrap();
        let monitor = Monitor::new(
            monitor_policy,
            vec![MonitorDevice::new(device("DELAYED-MQTT"), coordinator)],
        )
        .unwrap();

        let collection = tokio::spawn(async move {
            collect_status_with_rule_runtime(&monitor, &mut None)
                .await
                .unwrap()
        });
        settle_tasks().await;
        tokio::time::advance(Duration::from_secs(5)).await;
        settle_tasks().await;
        assert_eq!(requests.load(Ordering::SeqCst), 1);
        tokio::time::advance(Duration::from_secs(5)).await;
        settle_tasks().await;
        let snapshot = collection.await.unwrap();

        assert!(
            snapshot.devices[0]
                .telemetry
                .as_ref()
                .is_some_and(DeviceTelemetry::has_telemetry_fields)
        );
        assert_eq!(
            requests.load(Ordering::SeqCst),
            1,
            "a telemetry reply cached before the next retry must prevent a duplicate MQTT read"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cli_final_cut_waits_for_mqtt_pump_and_filters_events_by_callback_time() {
        let device_key = "CLI-PUMP-CUTOFF";
        let cache = Arc::new(MqttStatusCache::default());
        let published_ids = Arc::new(Mutex::new(VecDeque::new()));
        let published_watermark = Arc::new(AtomicU64::new(0));
        let published_floor = Arc::new(AtomicU64::new(0));
        cache.attach_published_arrival(
            published_watermark.clone(),
            published_ids.clone(),
            published_floor,
        );

        let (event_sender, event_receiver) = tokio::sync::broadcast::channel(8);
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        let (guidance, guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
        drop(guidance_receiver);
        let start_pump = Arc::new(tokio::sync::Notify::new());
        let pump_start = start_pump.clone();
        let pump_cache = cache.clone();
        let pump = tokio::spawn(async move {
            pump_start.notified().await;
            pump_cache
                .run_cloud_mqtt_arrivals(event_receiver, shutdown_receiver, guidance)
                .await;
        });

        let requests = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn StatusSource> = Arc::new(CountedMqttSubscriptionSource {
            subscription: cache.subscribe(),
            requests: requests.clone(),
        });
        let transport =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let coordinator =
            Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![source]).unwrap());
        let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
            .unwrap()
            .with_collection_window(Duration::from_secs(45), Duration::from_secs(10))
            .unwrap();
        let monitor = Monitor::new(
            policy,
            vec![MonitorDevice::new(device(device_key), coordinator)],
        )
        .unwrap();

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-pump-cutoff-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "predeadline pump action".into(),
            device_key: Some(device_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = Some(
            ManagedRuleRuntime::from_config(
                &config,
                executor.clone(),
                vec![RuleDevice::new(device_key, ["ac_switch_hm".to_owned()])],
            )
            .unwrap()
            .unwrap()
            .with_ordered_mqtt_cursor(cache.subscribe_ordered()),
        );
        let task = tokio::spawn(async move {
            collect_status_with_rule_runtime(&monitor, &mut runtime)
                .await
                .unwrap()
        });
        settle_tasks().await;

        for _ in 0..8 {
            tokio::time::advance(Duration::from_secs(5)).await;
            settle_tasks().await;
        }
        assert_eq!(requests.load(Ordering::SeqCst), 5);
        tokio::time::advance(Duration::from_secs(2)).await;
        settle_tasks().await;
        let cutoff = tokio::time::Instant::now() + Duration::from_secs(3);

        let before = crate::transport::selection::capture_ingress_stamp();
        let mut after = crate::transport::selection::capture_ingress_stamp();
        after.observed_at = cutoff + Duration::from_secs(2);
        after.unix_nanos = after.unix_nanos.saturating_add(2_000_000_000);
        for (stamp, battery, voltage) in [(&before, 20, 52), (&after, 95, 53)] {
            published_ids.lock().unwrap().push_back(stamp.arrival_id);
            published_watermark.store(stamp.arrival_id, Ordering::Release);
            let properties = json!({
                "battery_percentage": battery,
                "host_packet_data_jdb": {"host_packet_voltage": voltage},
                "battery_temp": 22,
            })
            .as_object()
            .unwrap()
            .clone();
            event_sender
                .send(crate::cloud::mqtt::CloudMqttIngressEvent {
                    event: CloudMqttEvent::Telemetry {
                        device_key: device_key.into(),
                        delta: properties.clone(),
                        accumulated: properties,
                    },
                    observed_at: stamp.observed_at,
                    observed_at_unix_nanos: stamp.unix_nanos,
                    observed_at_unix_ms: stamp.unix_nanos / 1_000_000,
                    local_time: stamp.local_time.clone(),
                    arrival_id: stamp.arrival_id,
                    mqtt_field_versions: std::collections::HashMap::new(),
                })
                .unwrap();
        }

        tokio::time::advance(Duration::from_secs(3)).await;
        start_pump.notify_one();
        settle_tasks().await;
        let snapshot = task.await.unwrap();
        let status = &snapshot.devices[0];
        assert_eq!(
            status
                .telemetry
                .as_ref()
                .and_then(|telemetry| telemetry.battery_percentage),
            Some(20),
            "the delayed cache commit must keep the accepted pre-cutoff state"
        );
        assert_eq!(requests.load(Ordering::SeqCst), 5);
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(device_key.into(), "ac_switch_hm".into(), false)]
        );

        let _ = shutdown.send(true);
        pump.await.unwrap();
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_terminal_rules_use_the_frozen_processed_cut_after_a_late_cache_commit() {
        let device_key = "CLI-TERMINAL-SNAPSHOT-CUT";
        let cache = Arc::new(MqttStatusCache::default());
        let published_ids = Arc::new(Mutex::new(VecDeque::new()));
        let published_watermark = Arc::new(AtomicU64::new(0));
        let published_floor = Arc::new(AtomicU64::new(0));
        cache.attach_published_arrival(
            published_watermark.clone(),
            published_ids.clone(),
            published_floor,
        );

        let (event_sender, event_receiver) = tokio::sync::broadcast::channel(8);
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        let (guidance, guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
        drop(guidance_receiver);
        let start_pump = Arc::new(tokio::sync::Notify::new());
        let pump_start = start_pump.clone();
        let pump_cache = cache.clone();
        let pump = tokio::spawn(async move {
            pump_start.notified().await;
            pump_cache
                .run_cloud_mqtt_arrivals(event_receiver, shutdown_receiver, guidance)
                .await;
        });

        let stamp = crate::transport::selection::capture_ingress_stamp();
        published_ids.lock().unwrap().push_back(stamp.arrival_id);
        published_watermark.store(stamp.arrival_id, Ordering::Release);
        let properties = json!({
            "battery_percentage": 20,
            "host_packet_data_jdb": {"host_packet_voltage": 52},
            "battery_temp": 22,
        })
        .as_object()
        .unwrap()
        .clone();
        let event_arrival_id = stamp.arrival_id;
        event_sender
            .send(crate::cloud::mqtt::CloudMqttIngressEvent {
                event: CloudMqttEvent::Telemetry {
                    device_key: device_key.into(),
                    delta: properties.clone(),
                    accumulated: properties,
                },
                observed_at: stamp.observed_at,
                observed_at_unix_nanos: stamp.unix_nanos,
                observed_at_unix_ms: stamp.unix_nanos / 1_000_000,
                local_time: stamp.local_time.clone(),
                arrival_id: stamp.arrival_id,
                mqtt_field_versions: std::collections::HashMap::new(),
            })
            .unwrap();

        let requests = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn StatusSource> = Arc::new(CountedMqttSubscriptionSource {
            subscription: cache.subscribe(),
            requests: requests.clone(),
        });
        let transport =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let coordinator =
            Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![source]).unwrap());
        let monitor_policy =
            MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap();
        let monitor = Monitor::new(
            monitor_policy,
            vec![MonitorDevice::new(device(device_key), coordinator)],
        )
        .unwrap();
        let cutoff_at = tokio::time::Instant::now();
        let cutoff = crate::transport::selection::source_event_cutoff(cutoff_at);
        let join_deadline = cutoff_at + crate::transport::selection::ONE_SHOT_MQTT_INGRESS_BUDGET;
        let terminal_poll = tokio::spawn(async move {
            monitor
                .poll_cached_mqtt_through(cutoff, join_deadline)
                .await
                .unwrap()
        });
        settle_tasks().await;
        tokio::time::advance(Duration::from_millis(850)).await;
        settle_tasks().await;
        let snapshot = terminal_poll.await.unwrap();
        assert_eq!(requests.load(Ordering::SeqCst), 0);
        assert!(snapshot.arrival_id_cutoff.unwrap() < event_arrival_id);
        assert!(snapshot.devices[0].telemetry.is_none());

        // The callback pump commits after the terminal display snapshot has
        // frozen its processed boundary.
        start_pump.notify_one();
        settle_tasks().await;
        let cached = cache
            .subscribe_ordered()
            .read_through(event_arrival_id)
            .await;
        assert_eq!(cached.packets.len(), 1);

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-terminal-snapshot-cut-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "terminal snapshot battery action".into(),
            device_key: Some(device_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });

        // A normal ordered read with the published (unfrozen) watermark would
        // see the late cache commit.
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut terminal_runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new(device_key, ["ac_switch_hm".to_owned()])],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        terminal_runtime
            .observe_snapshot(&snapshot, 1_800_000_000.0, "07:00")
            .await;
        assert!(
            executor.calls.lock().unwrap().is_empty(),
            "terminal rules must not observe data absent from returned status"
        );

        let mut published_snapshot = snapshot.clone();
        published_snapshot.arrival_id_cutoff = Some(event_arrival_id);
        let mut ordered_runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new(device_key, ["ac_switch_hm".to_owned()])],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        ordered_runtime
            .observe_snapshot(&published_snapshot, 1_800_000_000.0, "07:00")
            .await;
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(device_key.into(), "ac_switch_hm".into(), false)],
            "control run confirms the late cache commit would otherwise cross the status cut"
        );

        let _ = shutdown.send(true);
        pump.await.unwrap();
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_terminal_cut_preserves_partial_mqtt_progress_after_local_only_device() {
        let local_key = "CLI-TERMINAL-LOCAL-FIRST";
        let mqtt_key = "CLI-TERMINAL-MQTT-SECOND";
        let cache = Arc::new(MqttStatusCache::default());
        let published_ids = Arc::new(Mutex::new(VecDeque::new()));
        let published_watermark = Arc::new(AtomicU64::new(0));
        let published_floor = Arc::new(AtomicU64::new(0));
        cache.attach_published_arrival(
            published_watermark.clone(),
            published_ids.clone(),
            published_floor,
        );

        let first = crate::transport::selection::capture_ingress_stamp();
        let pending = crate::transport::selection::capture_ingress_stamp();
        {
            let mut ids = published_ids.lock().unwrap();
            ids.push_back(first.arrival_id);
            ids.push_back(pending.arrival_id);
        }
        published_watermark.store(pending.arrival_id, Ordering::Release);

        let (event_sender, event_receiver) = tokio::sync::broadcast::channel(8);
        let (shutdown, shutdown_receiver) = tokio::sync::watch::channel(false);
        let (guidance, guidance_receiver) = tokio::sync::mpsc::unbounded_channel();
        drop(guidance_receiver);
        let start_pump = Arc::new(tokio::sync::Notify::new());
        let pump_start = start_pump.clone();
        let pump_cache = cache.clone();
        let pump = tokio::spawn(async move {
            pump_start.notified().await;
            pump_cache
                .run_cloud_mqtt_arrivals(event_receiver, shutdown_receiver, guidance)
                .await;
        });

        let first_values = json!({"battery_percentage": 20, "host_packet_data_jdb": {"host_packet_voltage": 52}, "battery_temp": 22})
            .as_object()
            .unwrap()
            .clone();
        let first_event = crate::cloud::mqtt::CloudMqttIngressEvent {
            event: CloudMqttEvent::Telemetry {
                device_key: mqtt_key.into(),
                delta: first_values.clone(),
                accumulated: first_values,
            },
            observed_at: first.observed_at,
            observed_at_unix_nanos: first.unix_nanos,
            observed_at_unix_ms: first.unix_nanos / 1_000_000,
            local_time: first.local_time.clone(),
            arrival_id: first.arrival_id,
            mqtt_field_versions: std::collections::HashMap::new(),
        };
        let pending_values = json!({"battery_percentage": 80, "host_packet_data_jdb": {"host_packet_voltage": 53}, "battery_temp": 22})
            .as_object()
            .unwrap()
            .clone();
        let pending_event = crate::cloud::mqtt::CloudMqttIngressEvent {
            event: CloudMqttEvent::Telemetry {
                device_key: mqtt_key.into(),
                delta: pending_values.clone(),
                accumulated: pending_values,
            },
            observed_at: pending.observed_at,
            observed_at_unix_nanos: pending.unix_nanos,
            observed_at_unix_ms: pending.unix_nanos / 1_000_000,
            local_time: pending.local_time.clone(),
            arrival_id: pending.arrival_id,
            mqtt_field_versions: std::collections::HashMap::new(),
        };
        start_pump.notify_one();
        event_sender.send(first_event).unwrap();
        let committed = cache
            .subscribe_ordered()
            .read_through(first.arrival_id)
            .await;
        assert_eq!(committed.packets.len(), 1);

        let local_policy =
            TransportPolicy::new(TransportMode::LocalOnly, Duration::from_secs(70)).unwrap();
        let local_source: Arc<dyn StatusSource> = Arc::new(ScriptedStatusSource {
            reads: AtomicUsize::new(0),
            observations: Mutex::new(VecDeque::new()),
        });
        let local_coordinator = Arc::new(
            TransportCoordinator::new(local_policy, "E1000LFP", vec![local_source]).unwrap(),
        );
        let mqtt_policy =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let mqtt_source: Arc<dyn StatusSource> = Arc::new(CountedMqttSubscriptionSource {
            subscription: cache.subscribe(),
            requests: Arc::new(AtomicUsize::new(0)),
        });
        let mqtt_coordinator = Arc::new(
            TransportCoordinator::new(mqtt_policy, "E1000LFP", vec![mqtt_source]).unwrap(),
        );
        let monitor_policy =
            MonitorPolicy::new(Duration::from_secs(70), TransportMode::Automatic).unwrap();
        let monitor = Monitor::new(
            monitor_policy,
            vec![
                MonitorDevice::new(device(local_key), local_coordinator),
                MonitorDevice::new(device(mqtt_key), mqtt_coordinator),
            ],
        )
        .unwrap();
        let cutoff_at = tokio::time::Instant::now();
        let cutoff = crate::transport::selection::source_event_cutoff(cutoff_at);
        let join_deadline = cutoff_at + crate::transport::selection::ONE_SHOT_MQTT_INGRESS_BUDGET;
        let terminal_poll = tokio::spawn(async move {
            monitor
                .poll_cached_mqtt_through(cutoff, join_deadline)
                .await
                .unwrap()
        });

        // Packet one is committed, packet two is still published but pending.
        // The drain must leave time to read packet one from the display cache.
        tokio::time::advance(Duration::from_millis(850)).await;
        settle_tasks().await;
        let snapshot = terminal_poll.await.unwrap();
        assert_eq!(snapshot.arrival_id_cutoff, Some(first.arrival_id));
        assert_eq!(
            snapshot.devices[1]
                .telemetry
                .as_ref()
                .and_then(|telemetry| telemetry.battery_percentage),
            Some(20)
        );

        // Commit the later event after monitor collection but before rules.
        // Both display and ordered rules remain frozen through packet one.
        event_sender.send(pending_event).unwrap();
        let committed = cache
            .subscribe_ordered()
            .read_through(pending.arrival_id)
            .await;
        assert_eq!(committed.packets.len(), 2);

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-terminal-partial-cut-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "terminal packet one action".into(),
            device_key: Some(mqtt_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![
                RuleDevice::new(local_key, std::iter::empty()),
                RuleDevice::new(mqtt_key, ["ac_switch_hm".to_owned()]),
            ],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        runtime
            .observe_snapshot(&snapshot, 1_800_000_000.0, "07:00")
            .await;
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(mqtt_key.into(), "ac_switch_hm".into(), false)],
            "the accepted partial progress appears in status and rules, while packet two is outside their shared cut"
        );

        let _ = shutdown.send(true);
        pump.await.unwrap();
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_terminal_cut_reads_one_watermark_for_shared_mqtt_cache() {
        let first_key = "CLI-SHARED-CUT-FIRST";
        let second_key = "CLI-SHARED-CUT-SECOND";
        let cache = Arc::new(MqttStatusCache::default());
        let published_ids = Arc::new(Mutex::new(VecDeque::new()));
        let published_watermark = Arc::new(AtomicU64::new(0));
        let published_floor = Arc::new(AtomicU64::new(0));
        cache.attach_published_arrival(
            published_watermark.clone(),
            published_ids.clone(),
            published_floor,
        );

        let first_values = json!({"battery_percentage": 80, "host_packet_data_jdb": {"host_packet_voltage": 52}, "battery_temp": 22})
            .as_object()
            .unwrap()
            .clone();
        let first_stamp = crate::transport::selection::capture_ingress_stamp();
        let first_event = CloudMqttEvent::Telemetry {
            device_key: first_key.into(),
            delta: first_values.clone(),
            accumulated: first_values,
        };
        assert!(
            cache
                .record_event_with_stamp(&first_event, first_stamp.clone())
                .await
        );
        let first_arrival_id = first_stamp.arrival_id;

        let pending_stamp = crate::transport::selection::capture_ingress_stamp();
        published_ids
            .lock()
            .unwrap()
            .push_back(pending_stamp.arrival_id);
        published_watermark.store(pending_stamp.arrival_id, Ordering::Release);
        let pending_values = json!({"battery_percentage": 20, "host_packet_data_jdb": {"host_packet_voltage": 53}, "battery_temp": 22})
            .as_object()
            .unwrap()
            .clone();
        let pending_event = CloudMqttEvent::Telemetry {
            device_key: second_key.into(),
            delta: pending_values.clone(),
            accumulated: pending_values,
        };

        let watermark_reads = Arc::new(AtomicUsize::new(0));
        let first_watermark_read = Arc::new(tokio::sync::Notify::new());
        let release_first_watermark_read = Arc::new(tokio::sync::Notify::new());
        let source_for = |key: &str| -> Arc<dyn StatusSource> {
            let _ = key;
            Arc::new(GatedMqttWatermarkSource {
                subscription: cache.subscribe(),
                block_device_key: None,
                watermark_reads: watermark_reads.clone(),
                first_watermark_read: first_watermark_read.clone(),
                release_first_watermark_read: release_first_watermark_read.clone(),
            })
        };
        let transport =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let first_coordinator = Arc::new(
            TransportCoordinator::new(transport.clone(), "E1000LFP", vec![source_for(first_key)])
                .unwrap(),
        );
        let second_coordinator = Arc::new(
            TransportCoordinator::new(transport, "E1000LFP", vec![source_for(second_key)]).unwrap(),
        );
        let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap();
        let monitor = Monitor::new(
            policy,
            vec![
                MonitorDevice::new(device(first_key), first_coordinator),
                MonitorDevice::new(device(second_key), second_coordinator),
            ],
        )
        .unwrap();
        let cutoff_at = tokio::time::Instant::now();
        let cutoff = crate::transport::selection::source_event_cutoff(cutoff_at);
        let join_deadline = cutoff_at + crate::transport::selection::ONE_SHOT_MQTT_INGRESS_BUDGET;
        let terminal_poll = tokio::spawn(async move {
            monitor
                .poll_cached_mqtt_through(cutoff, join_deadline)
                .await
                .unwrap()
        });

        // Packet two commits after the shared cache watermark has been read
        // for packet one but before the monitor reads either device view.
        tokio::time::advance(Duration::from_millis(850)).await;
        first_watermark_read.notified().await;
        cache
            .record_event_with_stamp(&pending_event, pending_stamp.clone())
            .await;
        release_first_watermark_read.notify_one();
        let snapshot = terminal_poll.await.unwrap();
        assert_eq!(watermark_reads.load(Ordering::SeqCst), 1);
        assert_eq!(snapshot.arrival_id_cutoff, Some(first_arrival_id));
        assert_eq!(
            snapshot.devices[0]
                .telemetry
                .as_ref()
                .and_then(|telemetry| telemetry.battery_percentage),
            Some(80)
        );
        assert!(snapshot.devices[1].telemetry.is_none());

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-shared-watermark-cut-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "late second device action".into(),
            device_key: Some(second_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![
                RuleDevice::new(first_key, ["ac_switch_hm".to_owned()]),
                RuleDevice::new(second_key, ["ac_switch_hm".to_owned()]),
            ],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        runtime
            .observe_snapshot(&snapshot, 1_800_000_000.0, "07:00")
            .await;
        assert!(executor.calls.lock().unwrap().is_empty());

        let mut live_snapshot = snapshot.clone();
        live_snapshot.arrival_id_cutoff = Some(pending_stamp.arrival_id);
        let mut control_runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![
                RuleDevice::new(first_key, ["ac_switch_hm".to_owned()]),
                RuleDevice::new(second_key, ["ac_switch_hm".to_owned()]),
            ],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        control_runtime
            .observe_snapshot(&live_snapshot, 1_800_000_000.0, "07:00")
            .await;
        assert_eq!(executor.calls.lock().unwrap().len(), 1);
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_terminal_rules_skip_devices_missing_from_timed_out_status_reads() {
        let blocked_key = "CLI-TERMINAL-READ-TIMEOUT";
        let ready_key = "CLI-TERMINAL-READ-READY";
        let cache = Arc::new(MqttStatusCache::default());
        for (device_key, battery) in [(blocked_key, 20), (ready_key, 20)] {
            let values = json!({
                "battery_percentage": battery,
                "host_packet_data_jdb": {"host_packet_voltage": 52},
                "battery_temp": 22,
            })
            .as_object()
            .unwrap()
            .clone();
            assert!(
                cache
                    .record_event(&CloudMqttEvent::Telemetry {
                        device_key: device_key.into(),
                        delta: values.clone(),
                        accumulated: values,
                    })
                    .await
            );
        }

        let blocked_source: Arc<dyn StatusSource> = Arc::new(GatedMqttWatermarkSource {
            subscription: cache.subscribe(),
            block_device_key: Some(blocked_key.into()),
            watermark_reads: Arc::new(AtomicUsize::new(1)),
            first_watermark_read: Arc::new(tokio::sync::Notify::new()),
            release_first_watermark_read: Arc::new(tokio::sync::Notify::new()),
        });
        let ready_source: Arc<dyn StatusSource> = Arc::new(CountedMqttSubscriptionSource {
            subscription: cache.subscribe(),
            requests: Arc::new(AtomicUsize::new(0)),
        });
        let transport =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let blocked_coordinator = Arc::new(
            TransportCoordinator::new(transport.clone(), "E1000LFP", vec![blocked_source]).unwrap(),
        );
        let ready_coordinator =
            Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![ready_source]).unwrap());
        let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap();
        let monitor = Monitor::new(
            policy,
            vec![
                MonitorDevice::new(device(blocked_key), blocked_coordinator),
                MonitorDevice::new(device(ready_key), ready_coordinator),
            ],
        )
        .unwrap();
        let cutoff_at = tokio::time::Instant::now();
        let snapshot = monitor
            .poll_cached_mqtt_through(
                crate::transport::selection::source_event_cutoff(cutoff_at),
                cutoff_at + Duration::from_millis(100),
            )
            .await
            .unwrap();
        assert!(
            snapshot.devices[0]
                .source_outcomes
                .iter()
                .any(|outcome| outcome.source == TransportKind::CloudMqtt && outcome.timed_out)
        );
        assert!(snapshot.devices[0].telemetry.is_none());
        assert!(snapshot.devices[1].telemetry.is_some());

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-terminal-read-timeout-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules = [blocked_key, ready_key]
            .into_iter()
            .map(|device_key| RuleConfig {
                name: format!("action for {device_key}"),
                device_key: Some(device_key.into()),
                condition: json!({"battery_below": 30}),
                action: json!({"set_ac": false}),
                cooldown_minutes: Some(0),
            })
            .collect();
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![
                RuleDevice::new(blocked_key, ["ac_switch_hm".to_owned()]),
                RuleDevice::new(ready_key, ["ac_switch_hm".to_owned()]),
            ],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        runtime
            .observe_snapshot(&snapshot, 1_800_000_000.0, "07:00")
            .await;
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(ready_key.into(), "ac_switch_hm".into(), false)],
            "ordered events for a device omitted from the terminal status must not run rules"
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test]
    async fn cli_terminal_rules_keep_ordered_events_when_display_cache_resynchronizes() {
        let device_key = "CLI-TERMINAL-ORDERED-OVERFLOW";
        let cache = Arc::new(MqttStatusCache::default());
        for _ in 0..257 {
            let values = json!({
                "battery_percentage": 20,
                "host_packet_data_jdb": {"host_packet_voltage": 52},
                "battery_temp": 22,
            })
            .as_object()
            .unwrap()
            .clone();
            assert!(
                cache
                    .record_event(&CloudMqttEvent::Telemetry {
                        device_key: device_key.into(),
                        delta: values.clone(),
                        accumulated: values,
                    })
                    .await
            );
        }

        let source: Arc<dyn StatusSource> = Arc::new(cache.subscribe());
        let policy =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let coordinator =
            Arc::new(TransportCoordinator::new(policy, "E1000LFP", vec![source]).unwrap());
        let monitor_policy =
            MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly).unwrap();
        let monitor = Monitor::new(
            monitor_policy,
            vec![MonitorDevice::new(device(device_key), coordinator)],
        )
        .unwrap();
        let cutoff_at = tokio::time::Instant::now();
        let snapshot = monitor
            .poll_cached_mqtt_through(
                crate::transport::selection::source_event_cutoff(cutoff_at),
                cutoff_at + crate::transport::selection::ONE_SHOT_MQTT_INGRESS_BUDGET,
            )
            .await
            .unwrap();
        assert!(snapshot.devices[0].mqtt_resync.is_some());
        assert!(
            snapshot.devices[0]
                .fresh_observations
                .as_ref()
                .is_none_or(|observations| observations
                    .iter()
                    .all(|observation| observation.source != TransportKind::CloudMqtt))
        );

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-terminal-overflow-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "evaluate every ordered packet".into(),
            device_key: Some(device_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new(device_key, ["ac_switch_hm".to_owned()])],
        )
        .unwrap()
        .unwrap()
        .with_ordered_mqtt_cursor(cache.subscribe_ordered());
        runtime
            .observe_snapshot(&snapshot, 1_800_000_000.0, "07:00")
            .await;
        assert_eq!(
            executor.calls.lock().unwrap().len(),
            257,
            "the terminal managed cursor must retain all accepted packets even though the display cursor resynchronized"
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_one_shot_no_event_stops_at_deadline_without_rules() {
        let device_key = "CLI-NO-EVENT-CUTOFF";
        let cache = Arc::new(MqttStatusCache::default());
        let requests = Arc::new(AtomicUsize::new(0));
        let source: Arc<dyn StatusSource> = Arc::new(CountedMqttSubscriptionSource {
            subscription: cache.subscribe(),
            requests: requests.clone(),
        });
        let transport =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let coordinator =
            Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![source]).unwrap());
        let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
            .unwrap()
            .with_collection_window(Duration::from_secs(15), Duration::from_secs(10))
            .unwrap();
        let monitor = Monitor::new(
            policy,
            vec![MonitorDevice::new(device(device_key), coordinator)],
        )
        .unwrap();
        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-no-event-cutoff-{}.json",
            uuid::Uuid::new_v4()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "no late action".into(),
            device_key: Some(device_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = Some(
            ManagedRuleRuntime::from_config(
                &config,
                executor.clone(),
                vec![RuleDevice::new(device_key, ["ac_switch_hm".to_owned()])],
            )
            .unwrap()
            .unwrap()
            .with_ordered_mqtt_cursor(cache.subscribe_ordered()),
        );

        let task = tokio::spawn(async move {
            collect_status_with_rule_runtime(&monitor, &mut runtime)
                .await
                .unwrap()
        });
        settle_tasks().await;
        for _ in 0..3 {
            tokio::time::advance(Duration::from_secs(5)).await;
            settle_tasks().await;
        }
        assert!(
            task.is_finished(),
            "no-event collection must stop at its deadline"
        );
        let snapshot = task.await.unwrap();
        assert!(snapshot.devices[0].telemetry.is_none());
        assert_eq!(requests.load(Ordering::SeqCst), 2);
        assert!(executor.calls.lock().unwrap().is_empty());
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_status_collection_runs_one_rule_for_mqtt_arrival_before_deadline() {
        let device_key = "CLI-LATE-RULE";
        let requests = Arc::new(AtomicUsize::new(0));
        let observation = Arc::new(Mutex::new(None));
        let source: Arc<dyn StatusSource> = Arc::new(DelayedMqttStatusSource {
            requests: requests.clone(),
            observation,
            delay: Duration::from_secs(42),
            battery_percentage: 20,
        });
        let transport =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let coordinator =
            Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![source]).unwrap());
        let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
            .unwrap()
            .with_collection_window(Duration::from_secs(45), Duration::from_secs(10))
            .unwrap();
        let monitor = Monitor::new(
            policy,
            vec![MonitorDevice::new(device(device_key), coordinator)],
        )
        .unwrap();
        let mut config = AppConfig::default();
        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-one-shot-deadline-{}.json",
            uuid::Uuid::new_v4()
        ));
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "late battery action".into(),
            device_key: Some(device_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = Some(
            ManagedRuleRuntime::from_config(
                &config,
                executor.clone(),
                vec![RuleDevice::new(device_key, ["ac_switch_hm".to_owned()])],
            )
            .unwrap()
            .unwrap(),
        );

        let task = tokio::spawn(async move {
            collect_status_with_rule_runtime(&monitor, &mut runtime)
                .await
                .unwrap()
        });
        settle_tasks().await;
        for _ in 0..8 {
            tokio::time::advance(Duration::from_secs(5)).await;
            settle_tasks().await;
        }
        // Advance past the callback's own deadline first so its observation
        // timestamp is unambiguously before the collector cutoff.
        tokio::time::advance(Duration::from_secs(2)).await;
        settle_tasks().await;
        tokio::time::advance(Duration::from_secs(3)).await;
        settle_tasks().await;
        let snapshot = task.await.unwrap();
        assert!(
            snapshot.devices[0]
                .telemetry
                .as_ref()
                .is_some_and(DeviceTelemetry::has_telemetry_fields)
        );
        assert_eq!(requests.load(Ordering::SeqCst), 5);
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(device_key.into(), "ac_switch_hm".into(), false)]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[tokio::test(start_paused = true)]
    async fn cli_status_collection_ignores_mqtt_arrival_after_deadline_and_rules() {
        let device_key = "CLI-LATE-RULE-AFTER";
        let requests = Arc::new(AtomicUsize::new(0));
        let observation = Arc::new(Mutex::new(None));
        let source: Arc<dyn StatusSource> = Arc::new(DelayedMqttStatusSource {
            requests: requests.clone(),
            observation,
            delay: Duration::from_secs(47),
            battery_percentage: 20,
        });
        let transport =
            TransportPolicy::new(TransportMode::MqttOnly, Duration::from_secs(70)).unwrap();
        let coordinator =
            Arc::new(TransportCoordinator::new(transport, "E1000LFP", vec![source]).unwrap());
        let policy = MonitorPolicy::new(Duration::from_secs(70), TransportMode::MqttOnly)
            .unwrap()
            .with_collection_window(Duration::from_secs(45), Duration::from_secs(10))
            .unwrap();
        let monitor = Monitor::new(
            policy,
            vec![MonitorDevice::new(device(device_key), coordinator)],
        )
        .unwrap();
        let mut config = AppConfig::default();
        config.rules.push(RuleConfig {
            name: "post-deadline battery action".into(),
            device_key: Some(device_key.into()),
            condition: json!({"battery_below": 30}),
            action: json!({"set_ac": false}),
            cooldown_minutes: Some(0),
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = Some(
            ManagedRuleRuntime::from_config(
                &config,
                executor.clone(),
                vec![RuleDevice::new(device_key, ["ac_switch_hm".to_owned()])],
            )
            .unwrap()
            .unwrap(),
        );

        let task = tokio::spawn(async move {
            collect_status_with_rule_runtime(&monitor, &mut runtime)
                .await
                .unwrap()
        });
        settle_tasks().await;
        for _ in 0..9 {
            tokio::time::advance(Duration::from_secs(5)).await;
            settle_tasks().await;
        }
        let snapshot = task.await.unwrap();
        tokio::time::advance(Duration::from_secs(2)).await;
        settle_tasks().await;
        assert!(snapshot.devices[0].telemetry.is_none());
        assert_eq!(requests.load(Ordering::SeqCst), 5);
        assert!(executor.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cli_managed_rule_event_time_handler_uses_event_minute_and_ignores_stale_snapshots() {
        let (mut runtime, snapshot, executor, device_b, state_path) =
            managed_rule_event_time_fixture("cli").await;
        evaluate_managed_rules_at(&mut runtime, &snapshot, 1_700_000_001.0, "23:59").await;
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(device_b.clone(), "ac_switch_hm".into(), true)]
        );

        let mut cached = snapshot;
        for status in &mut cached.devices {
            status.fresh_observations = None;
        }
        evaluate_managed_rules_at(&mut runtime, &cached, 1_700_000_002.0, "07:00").await;
        assert_eq!(executor.calls.lock().unwrap().len(), 1);
        let _ = std::fs::remove_file(state_path);
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn tui_managed_rule_event_time_handler_uses_the_shared_ordered_snapshot_path() {
        let (mut runtime, snapshot, executor, device_b, state_path) =
            managed_rule_event_time_fixture("tui").await;
        evaluate_tui_managed_rules_at(&mut runtime, &snapshot, 1_700_000_001.0, "23:59").await;
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![(device_b, "ac_switch_hm".into(), true)]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test]
    async fn startup_mqtt_rules_run_in_order_without_consuming_monitor_packets() {
        let device_a = device("STARTUP-RULE-A");
        let device_b = device("STARTUP-RULE-B");
        let cache = crate::MqttStatusCache::default();
        for (device_key, battery_percentage) in
            [(&device_a.device_key, 85), (&device_b.device_key, 20)]
        {
            let packet = json!({
                "battery_percentage": battery_percentage,
                "host_packet_data_jdb": {"host_packet_voltage": 52.1}
            })
            .as_object()
            .unwrap()
            .clone();
            assert!(
                cache
                    .record_event(&crate::CloudMqttEvent::Telemetry {
                        device_key: device_key.clone(),
                        delta: packet.clone(),
                        accumulated: packet,
                    })
                    .await
            );
        }

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-startup-rule-order-{}.json",
            std::process::id()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rule_state.initial_state = json!({"mode": "normal"});
        config.rules = vec![
            RuleConfig {
                name: "arm shared state".into(),
                device_key: Some(device_a.device_key.clone()),
                condition: json!({"battery_above": 80, "state": {"mode": "normal"}}),
                action: json!({"set_state": {"mode": "ready"}}),
                cooldown_minutes: Some(0),
            },
            RuleConfig {
                name: "dependent telemetry rule".into(),
                device_key: Some(device_b.device_key.clone()),
                condition: json!({"battery_below": 30, "state": {"mode": "ready"}}),
                action: json!({"set_ac": true}),
                cooldown_minutes: Some(0),
            },
            RuleConfig {
                name: "init after mqtt state".into(),
                device_key: Some(device_b.device_key.clone()),
                condition: json!({"init": true, "state": {"mode": "ready"}}),
                action: json!({"set_dc": false}),
                cooldown_minutes: Some(0),
            },
        ];
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![
                RuleDevice::new(
                    device_a.device_key.clone(),
                    ["ac_switch_hm".to_owned(), "dc_switch_hm".to_owned()],
                ),
                RuleDevice::new(
                    device_b.device_key.clone(),
                    ["ac_switch_hm".to_owned(), "dc_switch_hm".to_owned()],
                ),
            ],
        )
        .unwrap()
        .unwrap();
        let rule_subscriptions = HashMap::from([
            (
                device_a.device_key.clone(),
                Arc::new(cache.subscribe()) as Arc<dyn StatusSource>,
            ),
            (
                device_b.device_key.clone(),
                Arc::new(cache.subscribe()) as Arc<dyn StatusSource>,
            ),
        ]);

        let (startup_telemetry, startup_outcomes) =
            runtime.catch_up_startup_mqtt(&rule_subscriptions).await;
        assert_eq!(startup_outcomes.len(), 2);
        assert_eq!(startup_telemetry.len(), 2);
        let (now, local_time) = crate::rules::managed_rule_clock();
        assert_eq!(
            runtime
                .initialize_with_telemetry(&startup_telemetry, now, &local_time)
                .await
                .len(),
            2
        );

        // The monitor uses independent cursors so HA still receives each
        // original packet. Rule sequence identities suppress duplicate rule
        // execution when that same snapshot reaches the runtime afterward.
        let transport_policy = TransportPolicy::new(
            TransportMode::MqttOnly,
            Duration::from_secs(crate::DEFAULT_CLOUD_POLL_INTERVAL.as_secs()),
        )
        .unwrap();
        let monitor_policy = MonitorPolicy::new(
            Duration::from_secs(crate::DEFAULT_CLOUD_POLL_INTERVAL.as_secs()),
            TransportMode::MqttOnly,
        )
        .unwrap();
        let monitor = Monitor::new(
            monitor_policy,
            vec![device_a.clone(), device_b.clone()]
                .into_iter()
                .map(|device| {
                    MonitorDevice::new(
                        device.clone(),
                        Arc::new(
                            TransportCoordinator::new(
                                transport_policy.clone(),
                                "E1000LFP",
                                vec![Arc::new(cache.subscribe())],
                            )
                            .unwrap(),
                        ),
                    )
                })
                .collect(),
        )
        .unwrap();
        let snapshot = monitor.poll_once().await.unwrap();
        assert!(
            snapshot
                .devices
                .iter()
                .all(|status| status.fresh_observations.as_ref().unwrap().len() == 1)
        );
        assert!(
            runtime
                .observe_snapshot(&snapshot, now, &local_time)
                .await
                .is_empty()
        );
        assert_eq!(
            *executor.calls.lock().unwrap(),
            vec![
                (device_b.device_key.clone(), "ac_switch_hm".into(), true),
                (device_b.device_key, "ac_switch_hm".into(), true),
                ("STARTUP-RULE-B".into(), "dc_switch_hm".into(), false),
            ]
        );
        let _ = std::fs::remove_file(state_path);
    }

    #[cfg(feature = "cloud-mqtt")]
    #[tokio::test]
    async fn startup_mqtt_resync_does_not_authorize_cached_soc_for_init_rules() {
        let device = device("STARTUP-GAP-RULE");
        let cache = crate::MqttStatusCache::default();
        let subscription: Arc<dyn StatusSource> = Arc::new(cache.subscribe());
        let subscriptions = HashMap::from([(device.device_key.clone(), subscription)]);
        for _ in 0..257 {
            let packet = json!({
                "battery_percentage": 20,
                "host_packet_data_jdb": {"host_packet_voltage": 52.1}
            })
            .as_object()
            .unwrap()
            .clone();
            assert!(
                cache
                    .record_event(&crate::CloudMqttEvent::Telemetry {
                        device_key: device.device_key.clone(),
                        delta: packet.clone(),
                        accumulated: packet,
                    })
                    .await
            );
        }

        let state_path = std::env::temp_dir().join(format!(
            "pecron-cli-startup-rule-gap-{}.json",
            std::process::id()
        ));
        let mut config = AppConfig::default();
        config.rule_state.path = Some(state_path.clone());
        config.rules.push(RuleConfig {
            name: "init requires current SOC".into(),
            condition: json!({"init": true, "battery_below": 30}),
            action: json!({"set_ac": true}),
            cooldown_minutes: Some(0),
            ..RuleConfig::default()
        });
        let executor = Arc::new(RecordingRuleExecutor::default());
        let mut runtime = ManagedRuleRuntime::from_config(
            &config,
            executor.clone(),
            vec![RuleDevice::new(
                device.device_key,
                ["ac_switch_hm".to_owned()],
            )],
        )
        .unwrap()
        .unwrap();

        let (startup_telemetry, startup_outcomes) =
            runtime.catch_up_startup_mqtt(&subscriptions).await;
        assert!(startup_outcomes.is_empty());
        assert_eq!(startup_telemetry.len(), 1);
        let (now, local_time) = crate::rules::managed_rule_clock();
        assert!(
            runtime
                .initialize_with_telemetry(&startup_telemetry, now, &local_time)
                .await
                .is_empty()
        );
        assert!(executor.calls.lock().unwrap().is_empty());
        let _ = std::fs::remove_file(state_path);
    }

    #[test]
    fn controls_catalog_enum_options_render_dynamic_and_upstream_labels() {
        // Rust renders usable live enum names before static fallbacks. The
        // original `pecron_monitor.py --controls` uses ENUM_LABELS only.
        // Upstream has no focused output test; test_tsl_gating covers
        // capability only.
        let properties = [
            TslProperty::from_api(&json!({
                "code": "dynamic_mode",
                "id": 801,
                "dataType": "ENUM",
                "subType": "R",
                "specs": [
                    {"value": 0, "name": "Silent"},
                    {"value": 1, "name": "Boost"}
                ]
            }))
            .unwrap(),
            TslProperty::from_api(&json!({
                "code": "machine_screen_light_as",
                "id": 802,
                "dataType": "ENUM",
                "subType": "RW"
            }))
            .unwrap(),
            TslProperty::from_api(&json!({
                "code": "ac_output_voltage_io",
                "id": 803,
                "dataType": "ENUM",
                "subType": "RW"
            }))
            .unwrap(),
            TslProperty::from_api(&json!({
                "code": "future_enum",
                "id": 804,
                "dataType": "ENUM",
                "subType": "R"
            }))
            .unwrap(),
            TslProperty::from_api(&json!({
                "code": "machine_screen_light_as",
                "id": 805,
                "dataType": "INT",
                "subType": "R"
            }))
            .unwrap(),
        ];
        let catalog = crate::ControlCatalog::from_tsl(&properties);
        let rendered = super::controls_catalog_text("Battery", "device-key", &catalog);

        assert!(rendered.contains("0=Silent  1=Boost"));
        assert!(rendered.contains("0=5%  1=20%  2=50%  3=80%  4=100%"));
        assert!(rendered.contains("0=100V  1=110V  2=120V  3=220V  4=230V  5=240V"));
        assert!(rendered.contains("future_enum"));
        let unknown_row = rendered
            .lines()
            .position(|line| line.contains("future_enum"))
            .unwrap();
        assert!(!rendered.lines().nth(unknown_row + 1).unwrap().contains('='));
        let integer_row = rendered
            .lines()
            .position(|line| line.contains("machine_screen_light_as") && line.contains("INT"))
            .unwrap();
        assert!(
            rendered
                .lines()
                .nth(integer_row + 1)
                .is_none_or(|line| !line.contains('='))
        );
        assert_eq!(
            catalog
                .properties
                .iter()
                .find(|property| property.code == "machine_screen_light_as")
                .unwrap()
                .enum_values
                .len(),
            0,
            "static display fallback does not change JSON/API TSL metadata"
        );
    }
}
