//! Baseline cloud API command-line interface. The binary owns its Tokio
//! runtime; library users continue to own their runtime.

use std::{
    fmt,
    io::{self, IsTerminal, Write},
    path::PathBuf,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use clap::{ArgAction, CommandFactory, Parser, Subcommand, ValueEnum};
use serde_json::{Map, Value, json};
use zeroize::Zeroize;

use crate::{
    AlertManager, AppConfig, CloudClient, CloudDiagnosticApi, ControlBackend, ControlProbePolicy,
    ControlRouter, Device, DeviceProperties, Monitor, MonitorDevice, MonitorPolicy,
    MonitorSnapshot, PecronError, PropertyValue, Region, Result, TransportCoordinator,
    TransportMode, TransportPolicy, TslProperty,
    config::{
        AuthenticatedWifiAddressDiscovery, ConfigDevice, ConfigRegion, ConfigStore, Ipv4Subnet,
        TcpDeviceAuthenticator, TcpLanScanner, detect_default_lan_subnet, discover_lan_devices,
    },
    controls::{CloudRestControlBackend, WifiControlBackend, control_datapoints_with_overrides},
    diagnostics::DiagnosticReport,
    transport::selection::{
        CloudRestStatusSource, MqttStatusCache, RecoveringWifiStatusSource, StatusSource,
        TcpWifiStatusSourceFactory,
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
    /// Filter by a case-insensitive device name or key substring.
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
    /// Confirm the exact displayed control write for noninteractive scripts.
    #[arg(long, global = true)]
    yes: bool,
    /// Emit machine-readable JSON.
    #[arg(long, global = true)]
    json: bool,
    /// Increase operation summaries written to stderr.
    #[arg(short, long, global = true, action = ArgAction::Count)]
    verbose: u8,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CliRegion {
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
    /// Dump raw business-attribute responses as JSON.
    Raw,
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

/// Filter bound devices by case-insensitive name or key substring.
pub fn filter_devices(devices: Vec<Device>, filter: Option<&str>) -> Result<Vec<Device>> {
    let Some(filter) = filter.map(str::trim).filter(|filter| !filter.is_empty()) else {
        return Ok(devices);
    };
    let needle = filter.to_ascii_lowercase();
    let matches: Vec<_> = devices
        .into_iter()
        .filter(|device| {
            device.device_name.to_ascii_lowercase().contains(&needle)
                || device.device_key.to_ascii_lowercase().contains(&needle)
        })
        .collect();
    if matches.is_empty() {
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
            let devices = client.get_devices().await?;
            if cli.json {
                print_json(&devices.iter().map(device_summary).collect::<Vec<_>>())?;
            } else if devices.is_empty() {
                println!("No devices found.");
            } else {
                println!("Found {} device(s):\n", devices.len());
                for device in devices {
                    println!(
                        "  {} ({}) [{}]  PK/DK: {}/{}",
                        device.device_name,
                        device.product_name,
                        if device.online { "Online" } else { "Offline" },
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
                let tsl = client.get_product_tsl(&device).await?;
                let definition = tsl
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
        Command::Raw => {
            let devices = filter_devices(client.get_devices().await?, cli.device.as_deref())?;
            let mut output = Map::new();
            for device in devices {
                output.insert(
                    device.device_name.clone(),
                    safe_raw_output(&client.get_device_business_attributes_raw(&device).await?),
                );
            }
            print_json(&Value::Object(output))?;
        }
        Command::Setup { .. }
        | Command::Config { .. }
        | Command::Diagnose
        | Command::Controls
        | Command::Probe { .. }
        | Command::Completion { .. }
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
    let store = config_store(cli)?;
    match std::fs::symlink_metadata(store.path()) {
        Ok(_) => store.load().map(Some),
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
    let (client, email, password) = connect_with_credentials(cli).await?;
    let account_devices = setup_account_devices(&client).await?;
    let keys = if auto {
        account_devices
            .iter()
            .map(|device| device.device_key.clone())
            .collect::<Vec<_>>()
    } else {
        println!("Bound Pecron devices:");
        for device in &account_devices {
            println!(
                "  {} — {} ({})",
                device.device_name, device.product_name, device.device_key
            );
        }
        let answer = prompt_line("Device keys to configure (comma-separated, Enter for all): ")?;
        setup_device_selection(&account_devices, &answer)
    };
    let existing = load_config_optional(cli)?.unwrap_or_default();
    let mut poll_interval = None;
    let mut low_battery_threshold = None;
    if !auto {
        let poll = prompt_line(&format!(
            "Poll interval in seconds [{}]: ",
            existing.poll_interval
        ))?;
        if !poll.trim().is_empty() {
            poll_interval = Some(poll.trim().parse().map_err(|_| {
                PecronError::InvalidInput("poll interval must be a whole number of seconds".into())
            })?);
        }
        let threshold = prompt_line("Low-battery warning threshold percent [20]: ")?;
        if !threshold.trim().is_empty() {
            low_battery_threshold = Some(threshold.trim().parse().map_err(|_| {
                PecronError::InvalidInput("battery threshold must be from 0 to 100".into())
            })?);
        }
    }
    let region = resolved_region(cli, Some(&existing));
    let mut setup_options = SetupConfigOptions {
        email,
        password,
        region,
        account_devices: &account_devices,
        selected_device_keys: &keys,
        poll_interval,
        low_battery_threshold,
        transport: resolved_mode(cli, Some(&existing)),
        allow_auth_key_regeneration: regenerate_auth_key,
    };
    let mut config = match prepare_setup_config(&client, existing.clone(), setup_options.clone())
        .await
    {
        Ok(config) => config,
        Err(SetupConfigError::AuthKey(error))
            if !setup_options.allow_auth_key_regeneration && !auto =>
        {
            let answer = prompt_line(
                "The read-only device auth-key lookup failed. Try the upstream regeneration fallback? This may invalidate keys cached by other local clients [y/N]: ",
            )?;
            if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
                return Err(error);
            }
            setup_options.allow_auth_key_regeneration = true;
            prepare_setup_config(&client, existing.clone(), setup_options)
                .await
                .map_err(PecronError::from)?
        }
        Err(error) => return Err(error.into()),
    };
    configure_setup_local_transports(cli, &mut config, auto || cli.json, false).await?;
    let store = save_setup_config(cli, &config)?;
    if cli.json {
        print_json(
            &json!({"saved": true, "path": store.path(), "device_count": config.devices.len()}),
        )?;
    } else {
        println!(
            "Saved {} configured device(s) to {}",
            config.devices.len(),
            store.path().display()
        );
        println!("Local auth keys and credentials are stored with owner-only permissions.");
    }
    Ok(())
}

async fn prepare_setup_config(
    client: &CloudClient,
    mut config: AppConfig,
    options: SetupConfigOptions<'_>,
) -> std::result::Result<AppConfig, SetupConfigError> {
    let selected = crate::config::select_bound_devices(
        options.account_devices,
        options.selected_device_keys,
        &config.devices,
    )?;
    let mut configured = Vec::with_capacity(selected.len());
    for selected_device in selected {
        let device = options
            .account_devices
            .iter()
            .find(|device| {
                device
                    .device_key
                    .eq_ignore_ascii_case(&selected_device.device_key)
            })
            .expect("selected device came from account list");
        let mut prepared = crate::config::prepare_config_device(client, device, false, false)
            .await
            .map_err(SetupConfigError::Preparation)?;
        if let Some(auth_key) = selected_device
            .auth_key
            .clone()
            .filter(|auth_key| !auth_key.is_empty())
        {
            // Keep a cached local key. Re-fetching through the cloud can rotate
            // it and disconnect already configured clients.
            prepared.auth_key = Some(auth_key);
        } else {
            prepared.auth_key = Some(
                client
                    .get_device_auth_key_with_optional_regeneration(
                        device,
                        options.allow_auth_key_regeneration,
                    )
                    .await
                    .map_err(SetupConfigError::AuthKey)?,
            );
        }
        prepared.lan_ip = selected_device.lan_ip;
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

#[derive(Clone)]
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

#[derive(Debug)]
enum SetupConfigError {
    Preparation(PecronError),
    AuthKey(PecronError),
}

impl From<PecronError> for SetupConfigError {
    fn from(error: PecronError) -> Self {
        Self::Preparation(error)
    }
}

impl From<SetupConfigError> for PecronError {
    fn from(error: SetupConfigError) -> Self {
        match error {
            SetupConfigError::Preparation(error) | SetupConfigError::AuthKey(error) => error,
        }
    }
}

async fn configure_setup_local_transports(
    cli: &Cli,
    config: &mut AppConfig,
    automatic: bool,
    tui_mode: bool,
) -> Result<()> {
    if mode_uses_wifi(config.transport) {
        let scan = if automatic || tui_mode {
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
                None if !automatic && !tui_mode => {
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
            if let Some(subnet) = subnet {
                if !tui_mode {
                    eprintln!("Scanning {subnet} for Pecron TCP/6607 endpoints...");
                }
                let scanner = TcpLanScanner {
                    subnet,
                    timeout_each: Duration::from_millis(350),
                };
                let authenticator = TcpDeviceAuthenticator {
                    timeout: Duration::from_secs(3),
                };
                match discover_lan_devices(&config.devices, &scanner, &authenticator).await {
                    Ok(found) => {
                        apply_lan_discoveries(config, found);
                    }
                    Err(error) if !tui_mode => {
                        eprintln!("Wi-Fi discovery was unavailable: {error}")
                    }
                    Err(_) => {}
                }
            } else if !tui_mode {
                eprintln!("No LAN subnet detected; skipping automatic Wi-Fi discovery.");
            }
        }

        if !automatic && !tui_mode {
            for device in &mut config.devices {
                if device.lan_ip.is_some() {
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
    if mode_uses_ble(config.transport) && !cli.no_ble {
        let scan = if tui_mode {
            true
        } else if automatic {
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
                Ok(advertisements) => {
                    apply_ble_discoveries(config, advertisements, !automatic && !tui_mode)?
                }
                Err(error) if !tui_mode => {
                    eprintln!("Bluetooth discovery was unavailable: {error}")
                }
                Err(_) => {}
            }
        }
        if config.transport == TransportMode::BleOnly {
            for device in &mut config.devices {
                device.ble_enabled = true;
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

fn apply_lan_discoveries(config: &mut AppConfig, found: Vec<(String, std::net::IpAddr)>) {
    for (device_key, address) in found {
        if let Some(device) = config
            .devices
            .iter_mut()
            .find(|device| device.device_key.eq_ignore_ascii_case(&device_key))
        {
            device.lan_ip = Some(address);
            device.auto_discover = true;
        }
    }
}

#[cfg(feature = "ble")]
fn apply_ble_discoveries(
    config: &mut AppConfig,
    advertisements: Vec<crate::transport::ble::BleAdvertisement>,
    allow_manual_address: bool,
) -> Result<()> {
    for device in &mut config.devices {
        match crate::config::match_ble_advertisement(&device.device_key, advertisements.clone()) {
            Ok(Some(advertisement)) => {
                device.ble_address = Some(advertisement.address);
                device.ble_enabled = true;
            }
            Ok(None) => {}
            Err(_) if allow_manual_address => {
                let answer = prompt_line(&format!(
                    "BLE address for {} (multiple matches found; Enter to skip): ",
                    device.device_key
                ))?;
                if !answer.trim().is_empty() {
                    device.ble_address = Some(answer.trim().to_owned());
                    device.ble_enabled = true;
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
            .map(|device| device.device_key.clone())
            .collect()
    } else {
        selected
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
                bound.iter().find(|device| {
                    device
                        .product_key
                        .eq_ignore_ascii_case(&configured.product_key)
                        && device
                            .device_key
                            .eq_ignore_ascii_case(&configured.device_key)
                })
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
        let needle = filter.to_ascii_lowercase();
        devices.retain(|selected| {
            selected
                .device
                .device_name
                .to_ascii_lowercase()
                .contains(&needle)
                || selected
                    .device
                    .device_key
                    .to_ascii_lowercase()
                    .contains(&needle)
        });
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
    if selected.account_bound {
        if let Some(cloud) = cloud {
            return cloud.get_product_tsl(&selected.device).await;
        }
    }
    if let Some(cached) = selected
        .configured
        .as_ref()
        .and_then(|configured| configured.tsl_cache.as_ref())
    {
        let properties = cached
            .iter()
            .filter_map(|value| serde_json::from_value::<TslProperty>(value.clone()).ok())
            .collect::<Vec<_>>();
        if !properties.is_empty() {
            return Ok(properties);
        }
    }
    Err(PecronError::InvalidInput(format!(
        "no cached TSL is available for {}; connect to the account or run `pecron setup`",
        selected.device.device_key
    )))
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
    for selected in selected {
        let properties = device_tsl(cloud.as_ref(), &selected).await?;
        let catalog = crate::ControlCatalog::from_tsl(&properties);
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
        for device in &output {
            println!(
                "{} ({}) — {} writable controls, {} read-only properties",
                device["device"].as_str().unwrap_or_default(),
                device["device_key"].as_str().unwrap_or_default(),
                device["writable_count"].as_u64().unwrap_or_default(),
                device["read_only_count"].as_u64().unwrap_or_default()
            );
            if let Some(properties) = device["properties"].as_array() {
                for property in properties {
                    println!(
                        "  {:30} {:16} {}",
                        property["code"].as_str().unwrap_or_default(),
                        property["data_type"].as_str().unwrap_or_default(),
                        if property["writable"] == true {
                            "writable"
                        } else {
                            "read-only"
                        }
                    );
                }
            }
        }
        Ok(())
    }
}

async fn run_diagnostics(cli: &Cli) -> Result<()> {
    let config = load_config_optional(cli)?.unwrap_or_default();
    let (cloud, cloud_error) = match cloud_for_cli(cli, Some(&config)).await {
        Ok(cloud) => (cloud, None),
        Err(error) => (None, Some(error)),
    };
    let snapshot = if cloud_error.is_none() {
        run_monitor_mode(cli, false, false, false, None)
            .await
            .ok()
            .and_then(|outcome| match outcome {
                MonitorRunOutcome::Complete(snapshot) => snapshot,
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
    cloud: Option<&Arc<CloudClient>>,
) -> Result<CliControlRuntime> {
    let mode = resolved_mode(cli, config);
    let configured = selected.configured.as_ref();
    let datapoints = control_datapoints_with_overrides(
        configured.and_then(|configured| configured.controls.as_ref()),
    )?;
    let mut backends: Vec<Arc<dyn ControlBackend>> = Vec::new();
    if mode_uses_wifi(mode) {
        if let Some(configured) = configured {
            if let (Some(ip), Some(auth_key)) = (configured.lan_ip, configured.auth_key.as_ref()) {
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
            if configured.ble_enabled || configured.ble_address.is_some() {
                if let Some(auth_key) = configured.auth_key.as_ref() {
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
            let mqtt = start_mqtt_runtime_for_account(
                cloud.region(),
                tokens,
                std::slice::from_ref(&selected.device),
                cache,
            )
            .await?;
            backends.push(Arc::new(crate::CloudMqttControlBackend::new(
                mqtt.handle.clone(),
                datapoints.clone(),
            )));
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

fn requested_writes(command: &Command) -> Result<Vec<(String, PropertyValue)>> {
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
        writes.push((
            "ac_switch_hm".into(),
            PropertyValue::Bool((*enabled).into()),
        ));
    }
    if let Some(enabled) = dc {
        writes.push((
            "dc_switch_hm".into(),
            PropertyValue::Bool((*enabled).into()),
        ));
    }
    if let Some(speed) = charge_speed {
        writes.push(("ac_charging_power_ios".into(), parse_property_value(speed)?));
    }
    if let Some(code) = property {
        writes.push((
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
    let mut rendered = Vec::with_capacity(writes.len());
    for (code, value) in &writes {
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
        rendered.push(format!("{}={value:?}", property.code));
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
    let runtime = control_runtime(cli, config.as_ref(), &selected, cloud.as_ref()).await?;
    let write_result = async {
        let mut results = Vec::with_capacity(writes.len());
        for (code, value) in writes {
            let property = properties
                .iter()
                .find(|property| property.code == code)
                .expect("property validated above");
            results.push(
                runtime
                    .router
                    .set(&selected.device, property, value, true)
                    .await?,
            );
        }
        Ok::<_, PecronError>(results)
    }
    .await;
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
        Ok(())
    }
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
    let runtime = control_runtime(cli, config.as_ref(), &selected, cloud.as_ref()).await?;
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
    let report = runtime
        .router
        .probe_values(&selected.device, property, &policy, &mut receiver)
        .await;
    let _ = cancellation.send(true);
    runtime.stop().await;
    let report = report?;
    print_json(&report)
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

fn mode_uses_cloud(mode: TransportMode) -> bool {
    matches!(
        mode,
        TransportMode::Automatic
            | TransportMode::CloudOnly
            | TransportMode::RestOnly
            | TransportMode::MqttOnly
    )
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

#[cfg(feature = "cloud-mqtt")]
struct CliMqttRuntime {
    shutdown: tokio::sync::watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
    handle: CloudMqttHandle,
}

#[cfg(feature = "cloud-mqtt")]
impl CliMqttRuntime {
    async fn stop(self) {
        let _ = self.shutdown.send(true);
        let _ = self.task.await;
    }
}

#[cfg(feature = "cloud-mqtt")]
async fn start_mqtt_runtime(
    client: &Arc<tokio::sync::Mutex<CloudClient>>,
    devices: &[Device],
    cache: Arc<MqttStatusCache>,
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
    start_mqtt_runtime_for_account(region, tokens, devices, cache).await
}

#[cfg(feature = "cloud-mqtt")]
async fn start_mqtt_runtime_for_account(
    region: Region,
    tokens: CloudTokens,
    devices: &[Device],
    cache: Arc<MqttStatusCache>,
) -> Result<CliMqttRuntime> {
    let config = CloudMqttConfig::from_tokens(region, &tokens, devices)?;
    let (session, handle) = CloudMqttSession::new(config);
    let mut events = handle.subscribe();
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let task = tokio::spawn(async move {
        let run = session.run(receiver);
        tokio::pin!(run);
        loop {
            tokio::select! {
                result = &mut run => return result,
                event = events.recv() => match event {
                    Ok(event) => { cache.record_event(&event).await; }
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => return Ok(()),
                }
            }
        }
    });
    Ok(CliMqttRuntime {
        shutdown,
        task,
        handle,
    })
}

async fn run_monitor(cli: &Cli, watch_mode: bool) -> Result<()> {
    run_monitor_mode(cli, watch_mode, true, false, None)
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
                let devices = setup_account_devices(&client).await?;
                Ok((client, devices))
            },
        )
        .await;
        let (client, account_devices) = match account_result {
            Ok(account) => account,
            Err(PecronError::DeviceNotFound(_)) => {
                if !crate::tui::show_setup_message(
                    "No bound devices found",
                    "This account has no Pecron devices to configure yet.",
                    "check again",
                )
                .await?
                {
                    return Ok(TuiSetupOutcome::Cancelled);
                }
                continue;
            }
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
        let Some(selected_device_keys) =
            crate::tui::run_setup_device_selection(account_devices.clone()).await?
        else {
            return Ok(TuiSetupOutcome::Cancelled);
        };
        let mut setup_options = SetupConfigOptions {
            email: credentials.email.clone(),
            password: credentials.password.clone(),
            region,
            account_devices: &account_devices,
            selected_device_keys: &selected_device_keys,
            poll_interval: None,
            low_battery_threshold: None,
            transport: resolved_mode(cli, Some(&existing)),
            allow_auth_key_regeneration: false,
        };
        let config_result = crate::tui::with_setup_progress(
            "Fetching device metadata and local access keys",
            prepare_setup_config(&client, existing.clone(), setup_options.clone()),
        )
        .await;
        let config_result = match config_result {
            Err(SetupConfigError::AuthKey(_)) if !setup_options.allow_auth_key_regeneration => {
                if !crate::tui::show_setup_message(
                    "Device auth key unavailable",
                    "The read-only key lookup failed. Trying the upstream regeneration fallback may invalidate keys cached by other local clients.",
                    "regenerate key",
                )
                .await?
                {
                    return Ok(TuiSetupOutcome::Cancelled);
                }
                setup_options.allow_auth_key_regeneration = true;
                crate::tui::with_setup_progress(
                    "Trying the explicitly approved auth-key regeneration fallback",
                    prepare_setup_config(&client, existing.clone(), setup_options),
                )
                .await
            }
            result => result,
        };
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
        crate::tui::with_setup_progress(
            "Searching for configured Pecron devices over local Wi-Fi and Bluetooth",
            configure_setup_local_transports(cli, &mut config, true, true),
        )
        .await?;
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
        let _ = crate::tui::show_setup_message(
            "Setup complete",
            &format!(
                "Saved {} device(s) to {}. The live dashboard will start next.",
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
    #[cfg(feature = "tui")]
    Reconfigure,
}

#[cfg(feature = "tui")]
async fn run_tui_command(cli: &Cli, force_setup: bool, refresh_seconds: Option<u64>) -> Result<()> {
    let mut setup_requested = force_setup;
    loop {
        let config = load_config_optional(cli)?;
        let has_configured_devices = config
            .as_ref()
            .is_some_and(|config| !config.devices.is_empty());
        if tui_setup_required(setup_requested, has_configured_devices)
            && !continue_to_dashboard_after_setup(run_tui_setup(cli).await?, has_configured_devices)
        {
            return Ok(());
        }
        match run_monitor_mode(cli, true, false, true, refresh_seconds).await? {
            MonitorRunOutcome::Complete(_) => return Ok(()),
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
) -> Result<MonitorRunOutcome> {
    let config = load_config_optional(cli)?;
    let mode = resolved_mode(cli, config.as_ref());
    let credentials_available = has_cloud_credentials(cli, config.as_ref());
    let must_connect =
        mode_uses_cloud(mode) && (mode != TransportMode::Automatic || credentials_available);
    let cloud = if must_connect {
        Some(Arc::new(tokio::sync::Mutex::new(connect(cli).await?)))
    } else {
        None
    };

    let account_devices = if let Some(client) = &cloud {
        Some(client.lock().await.get_devices().await?)
    } else {
        None
    };
    let mut selected = Vec::<(Device, Option<ConfigDevice>, bool)>::new();
    match (&config, &account_devices) {
        (Some(config), Some(account_devices)) if !config.devices.is_empty() => {
            for configured in &config.devices {
                let match_account = account_devices.iter().find(|device| {
                    device
                        .product_key
                        .eq_ignore_ascii_case(&configured.product_key)
                        && device
                            .device_key
                            .eq_ignore_ascii_case(&configured.device_key)
                });
                let device = match_account
                    .cloned()
                    .unwrap_or_else(|| config_device_as_device(configured));
                selected.push((device, Some(configured.clone()), match_account.is_some()));
            }
        }
        (_, Some(account_devices)) => {
            selected.extend(account_devices.iter().cloned().map(|device| {
                let configured = ConfigDevice::from_cloud(&device).ok();
                (device, configured, true)
            }));
        }
        (Some(config), None) => {
            selected.extend(config.devices.iter().map(|configured| {
                (
                    config_device_as_device(configured),
                    Some(configured.clone()),
                    false,
                )
            }));
        }
        (None, None) => {}
    }
    if let Some(filter) = cli
        .device
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let needle = filter.to_ascii_lowercase();
        selected.retain(|(device, _, _)| {
            device.device_name.to_ascii_lowercase().contains(&needle)
                || device.device_key.to_ascii_lowercase().contains(&needle)
        });
        if selected.is_empty() {
            return Err(PecronError::DeviceNotFound(format!(
                "no configured or bound device matches {filter:?}"
            )));
        }
    }
    if selected.is_empty() {
        return Err(PecronError::InvalidInput(
            "no devices are available; run `pecron setup` or select an account device".into(),
        ));
    }

    let mqtt_cache = Arc::new(MqttStatusCache::default());
    let cloud_availability = mqtt_cache.cloud_availability();
    for (device, _, account_bound) in &selected {
        if !account_bound {
            continue;
        }
        cloud_availability
            .record_account_status(&device.device_key, device.online)
            .await;
        if !device.online {
            if let Some(client) = &cloud {
                if let Ok(online) = client.lock().await.is_device_online(device).await {
                    cloud_availability
                        .record_rest_status(&device.device_key, online)
                        .await;
                }
            }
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
    let mqtt =
        if mode_uses_cloud(mode) && mode != TransportMode::RestOnly && !cloud_devices.is_empty() {
            if let Some(client) = &cloud {
                Some(start_mqtt_runtime(client, &cloud_devices, mqtt_cache.clone()).await?)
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

    let poll_seconds = refresh_seconds
        .or_else(|| config.as_ref().map(|config| config.poll_interval))
        .unwrap_or(70);
    let transport_policy = TransportPolicy::new(mode, Duration::from_secs(poll_seconds))?;
    let monitor_policy = MonitorPolicy::new(Duration::from_secs(poll_seconds), mode)?;
    let runtime_subnet = detect_default_lan_subnet();
    let lan_address_persister: Option<Arc<dyn crate::transport::selection::LanAddressPersister>> =
        if config.is_some() {
            config_store(cli).ok().map(|store| {
                Arc::new(store) as Arc<dyn crate::transport::selection::LanAddressPersister>
            })
        } else {
            None
        };
    let mut monitor_devices = Vec::with_capacity(selected.len());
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
    for (device, configured, account_bound) in selected {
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
        let mut sources: Vec<Arc<dyn StatusSource>> = Vec::new();
        if mode_uses_wifi(mode) {
            if let Some(configured) = configured.as_ref() {
                if let Some(key) = configured.auth_key.as_ref().filter(|key| !key.is_empty()) {
                    let discovery = runtime_subnet.map(|subnet| {
                        let scanner = Arc::new(TcpLanScanner {
                            subnet,
                            timeout_each: Duration::from_millis(350),
                        });
                        let authenticator = Arc::new(TcpDeviceAuthenticator {
                            timeout: Duration::from_secs(3),
                        });
                        Arc::new(AuthenticatedWifiAddressDiscovery::new(
                            configured.clone(),
                            scanner,
                            authenticator,
                        ))
                            as Arc<dyn crate::transport::selection::WifiAddressDiscovery>
                    });
                    let factory = Arc::new(TcpWifiStatusSourceFactory::new(
                        key.expose_secret(),
                        model.clone(),
                    ));
                    sources.push(Arc::new(RecoveringWifiStatusSource::new(
                        device.device_key.clone(),
                        configured.lan_ip,
                        configured.auto_discover,
                        discovery,
                        factory,
                        lan_address_persister.clone(),
                    )?));
                }
            }
        }
        #[cfg(feature = "ble")]
        if mode_uses_ble(mode) && !cli.no_ble {
            if let Some(configured) = configured.as_ref() {
                if configured.ble_enabled || configured.ble_address.is_some() {
                    if let Some(key) = configured.auth_key.as_ref() {
                        match crate::transport::ble::BleTransport::new(
                            key.expose_secret(),
                            configured.ble_address.clone(),
                            Some(device.device_key.clone()),
                        )
                        .await
                        {
                            Ok(transport) => {
                                sources.push(Arc::new(crate::BleStatusSource::new(transport)))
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
        if mode_uses_mqtt(mode) && mqtt.is_some() && account_bound {
            sources.push(mqtt_cache.clone());
        }
        if mode_uses_rest(mode) && account_bound {
            if let Some(client) = &cloud {
                sources.push(Arc::new(CloudRestStatusSource::new(
                    client.clone(),
                    device.clone(),
                    crate::CloudRetryPolicy::default(),
                )));
            }
        }
        if sources.is_empty() {
            return Err(PecronError::InvalidInput(format!(
                "no usable source is configured for device {} in the selected mode",
                device.device_key
            )));
        }
        let coordinator = Arc::new(
            TransportCoordinator::new(transport_policy.clone(), model.clone(), sources)?
                .with_cloud_availability(cloud_availability.clone()),
        );
        monitor_devices.push(MonitorDevice::new(device, coordinator).with_model(model));
    }
    let monitor = Monitor::new(monitor_policy, monitor_devices)?;
    #[cfg(feature = "cloud-mqtt")]
    let warmup = {
        let duration = config
            .as_ref()
            .map(|config| config.high_frequency_warmup_seconds)
            .unwrap_or(crate::DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS);
        if high_frequency_warmup_mode(mode) && mqtt.is_some() && duration > 0 {
            if let Some(client) = &cloud {
                // MQTT may need a short TLS/WebSocket handshake. Do not issue the
                // cloud write unless the event bridge has observed Connected.
                let connected = if cloud_availability.mqtt_connected().await == Some(true) {
                    true
                } else {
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
                if high_frequency_warmup_allowed(mode, connected) {
                    let control = Arc::new(CloudHighFrequencyReportingControl::new(client.clone()));
                    let session = HighFrequencyWarmupSession::start(
                        HighFrequencyWarmupPolicy {
                            enabled: true,
                            duration: Duration::from_secs(duration),
                            ..HighFrequencyWarmupPolicy::default()
                        },
                        warmup_targets,
                        control,
                    )
                    .await?;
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
    let mut alerts = AlertManager::new(
        config
            .as_ref()
            .map(|config| config.alerts.clone())
            .unwrap_or_default(),
    )?;

    let result = if tui_mode {
        #[cfg(feature = "tui")]
        {
            run_monitor_tui_stream(
                monitor,
                alerts,
                Duration::from_secs(poll_seconds),
                config
                    .as_ref()
                    .and_then(|config| config.alerts.low_battery_percent)
                    .unwrap_or(20),
                warmup,
                cloud_availability.clone(),
            )
            .await
            .map(|exit| match exit {
                crate::tui::TuiExit::Quit => MonitorRunOutcome::Complete(None),
                crate::tui::TuiExit::Reconfigure => MonitorRunOutcome::Reconfigure,
            })
        }
        #[cfg(not(feature = "tui"))]
        {
            let _ = (monitor, alerts, poll_seconds, warmup, cloud_availability);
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
            warmup,
            cloud_availability,
        )
        .await
        .map(|()| MonitorRunOutcome::Complete(None))
    } else {
        let status = run_monitor_status_once(monitor, warmup, cloud_availability).await;
        match status {
            Ok(snapshot) => {
                if emit_output {
                    deliver_snapshot_alerts(&mut alerts, &snapshot).await;
                    print_snapshot(&snapshot, cli.json)?;
                }
                Ok(MonitorRunOutcome::Complete(Some(snapshot)))
            }
            Err(error) => Err(error),
        }
    };
    #[cfg(feature = "cloud-mqtt")]
    if let Some(mqtt) = mqtt {
        mqtt.stop().await;
    }
    result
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

fn log_warmup_cleanup(report: crate::HighFrequencyWarmupReport) {
    if report.restored_devices > 0 || report.restore_failures > 0 {
        eprintln!(
            "Cloud MQTT reporting warm-up complete: {} device(s) restored, {} restore request(s) failed",
            report.restored_devices, report.restore_failures
        );
    }
}

async fn run_warmup_until_shutdown(
    warmup: HighFrequencyWarmupSession,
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
        }
    }
    log_warmup_cleanup(warmup.finish().await);
}

async fn run_monitor_status_once(
    monitor: Monitor,
    warmup: Option<HighFrequencyWarmupSession>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
) -> Result<MonitorSnapshot> {
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let warmup_task = warmup.map(|warmup| {
        tokio::spawn(run_warmup_until_shutdown(
            warmup,
            receiver,
            cloud_availability,
        ))
    });
    let status = monitor.status_once().await;
    let _ = shutdown.send(true);
    if let Some(task) = warmup_task {
        task.await
            .map_err(|_| PecronError::Transport("reporting warm-up task failed".into()))?;
    }
    status
}

async fn run_monitor_stream(
    monitor: Monitor,
    alerts: &mut AlertManager,
    json_output: bool,
    emit_output: bool,
    warmup: Option<HighFrequencyWarmupSession>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
) -> Result<()> {
    let (shutdown, receiver) = tokio::sync::watch::channel(false);
    let (snapshots, mut snapshot_receiver) = tokio::sync::mpsc::channel(2);
    let warmup_task = warmup.map(|warmup| {
        tokio::spawn(run_warmup_until_shutdown(
            warmup,
            receiver.clone(),
            cloud_availability,
        ))
    });
    let monitor_task =
        tokio::spawn(async move { monitor.run_to_channel(receiver, snapshots).await });
    if io::stdin().is_terminal() {
        eprintln!("Monitoring. Press Enter to stop; Ctrl-C exits immediately.");
    }
    let stop_input: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        if io::stdin().is_terminal() {
            Box::pin(async {
                let _ = tokio::task::spawn_blocking(|| {
                    let mut line = String::new();
                    let _ = io::stdin().read_line(&mut line);
                })
                .await;
            })
        } else {
            Box::pin(std::future::pending())
        };
    tokio::pin!(stop_input);
    let mut output_error = None;
    loop {
        tokio::select! {
            _ = &mut stop_input => {
                let _ = shutdown.send(true);
                break;
            }
            snapshot = snapshot_receiver.recv() => match snapshot {
                Some(snapshot) => {
                    if emit_output {
                        deliver_snapshot_alerts(alerts, &snapshot).await;
                        if let Err(error) = print_snapshot(&snapshot, json_output) {
                            output_error = Some(error);
                            break;
                        }
                    }
                }
                None => break,
            }
        }
    }
    let _ = shutdown.send(true);
    let monitor_result = monitor_task
        .await
        .map_err(|_| PecronError::Transport("monitor task failed".into()));
    let warmup_result = if let Some(task) = warmup_task {
        task.await
            .map_err(|_| PecronError::Transport("reporting warm-up task failed".into()))
    } else {
        Ok(())
    };
    if let Some(error) = output_error {
        return Err(error);
    }
    monitor_result??;
    warmup_result?;
    Ok(())
}

#[cfg(feature = "tui")]
async fn run_monitor_tui_stream(
    monitor: Monitor,
    alerts: AlertManager,
    refresh_interval: Duration,
    low_battery_threshold: u8,
    warmup: Option<HighFrequencyWarmupSession>,
    cloud_availability: Arc<crate::CloudAvailabilityCache>,
) -> Result<crate::tui::TuiExit> {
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
    let monitor_task = tokio::spawn(async move {
        monitor
            .run_to_channel_controlled(monitor_shutdown, monitor_sender, Some(control_receiver))
            .await
    });
    let (ui_sender, ui_receiver) = tokio::sync::mpsc::channel(2);
    let (notice_sender, notice_receiver) = tokio::sync::mpsc::channel(4);
    let alert_task = tokio::spawn(async move {
        let mut alerts = alerts;
        while let Some(snapshot) = monitor_receiver.recv().await {
            for notice in collect_snapshot_alerts(&mut alerts, &snapshot).await {
                if notice_sender.send(notice).await.is_err() {
                    break;
                }
            }
            if ui_sender.send(snapshot).await.is_err() {
                break;
            }
        }
    });

    let ui_result = crate::tui::run_terminal(
        ui_receiver,
        notice_receiver,
        controls,
        refresh_interval,
        low_battery_threshold,
    )
    .await;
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
    for notice in collect_snapshot_alerts(alerts, snapshot).await {
        eprintln!("{notice}");
    }
}

async fn collect_snapshot_alerts(
    alerts: &mut AlertManager,
    snapshot: &MonitorSnapshot,
) -> Vec<String> {
    let mut notices = Vec::new();
    let now = snapshot.collected_at_unix_ms as f64 / 1000.0;
    for device in &snapshot.devices {
        let Some(telemetry) = &device.telemetry else {
            continue;
        };
        let Some(battery) = telemetry.battery_percentage else {
            continue;
        };
        let voltage = telemetry.voltage;
        let remain = telemetry
            .remain_time
            .filter(|minutes| *minutes >= 0 && *minutes < 65_535);
        match alerts
            .observe_at(
                &device.device_key,
                Some(&device.device_name),
                f64::from(battery),
                voltage,
                remain,
                now,
            )
            .await
        {
            Ok(report) => {
                if let Some(notification) = report.notification {
                    notices.push(notification.message);
                }
                for delivery in report.deliveries {
                    if let Err(error) = delivery.result {
                        notices.push(error.to_string());
                    }
                }
            }
            Err(_) => notices.push("Alert sample ignored because telemetry was invalid".into()),
        }
    }
    notices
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
    let region = resolved_region(cli, config.as_ref());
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
        None if io::stdin().is_terminal() => prompt_line("Email: ")?,
        None => {
            return Err(PecronError::InvalidInput(
                "cloud credentials are required; use --email/--password, PECRON_EMAIL/PECRON_PASSWORD, or a config file"
                    .into(),
            ));
        }
    };
    let mut password = match &cli.password {
        Some(password) if !password.0.is_empty() => password.0.clone(),
        _ => {
            match config.as_ref().and_then(|config| config.password.as_ref()) {
                Some(password) if !password.is_empty() => password.expose_secret().to_owned(),
                _ if io::stdin().is_terminal() => rpassword::prompt_password("Password: ")
                    .map_err(|_| PecronError::Authentication {
                        message: "password prompt failed".into(),
                        code: None,
                    })?,
                _ => {
                    return Err(PecronError::InvalidInput(
                    "cloud credentials are required; use --email/--password, PECRON_EMAIL/PECRON_PASSWORD, or a config file"
                        .into(),
                ));
                }
            }
        }
    };
    if email.trim().is_empty() || password.is_empty() {
        password.zeroize();
        return Err(PecronError::InvalidInput(
            "email and password are required".into(),
        ));
    }
    let saved_password = crate::SecretString::new(password.clone());
    password.zeroize();
    let client = login_setup_account(region, email.trim(), &saved_password).await?;
    Ok((client, email, saved_password))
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

async fn setup_account_devices(client: &CloudClient) -> Result<Vec<Device>> {
    let devices = client.get_devices().await?;
    if devices.is_empty() {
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
        .map_err(|_| PecronError::InvalidInput("could not flush credential prompt".into()))?;
    let mut value = String::new();
    io::stdin()
        .read_line(&mut value)
        .map_err(|_| PecronError::InvalidInput("email prompt failed".into()))?;
    Ok(value.trim().to_owned())
}

fn device_summary(device: &Device) -> Value {
    json!({
        "name": device.device_name,
        "product": device.product_name,
        "product_key": device.product_key,
        "device_key": device.device_key,
        "online": device.online,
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
    use clap::Parser;

    use super::{
        Cli, Command, SecretArg, device_summary, filter_devices, parse_property_value,
        safe_raw_output, select_one_device, setup_device_selection, status_summary, validate_set,
    };
    use crate::{Device, DeviceProperties, PecronError, PropertyValue};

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

    #[test]
    fn setup_blank_device_selection_defaults_to_all_bound_devices() {
        let devices = vec![
            Device {
                device_key: "AA11".into(),
                ..Device::default()
            },
            Device {
                device_key: "BB22".into(),
                ..Device::default()
            },
        ];

        assert_eq!(
            setup_device_selection(&devices, ""),
            vec!["AA11".to_owned(), "BB22".to_owned()]
        );
        assert_eq!(
            setup_device_selection(&devices, " , "),
            vec!["AA11".to_owned(), "BB22".to_owned()]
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

        let listed = device_summary(&device);
        assert_eq!(listed["name"], "E1500");
        assert!(listed.get("auth_key").is_none());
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
mod setup_workflow_tests {
    use std::{fs, io, net::SocketAddr};

    use clap::Parser;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        task::JoinHandle,
    };
    use url::Url;

    use super::{
        Cli, SetupConfigOptions, apply_lan_discoveries, parse_ipv4_subnet, prepare_setup_config,
        save_setup_config, setup_account_devices,
    };
    use crate::{
        AppConfig, ConfigDevice, ConfigRegion, Device, Region, SecretString,
        cloud_auth::CloudClient,
    };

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
        assert!(config.devices[0].ble_enabled);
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

    #[tokio::test]
    async fn setup_workflow_reports_accounts_without_bound_devices() {
        let (endpoint, server) = mock_api(vec![r#"{"code":200,"data":[]}"#]).await;
        let mut client = CloudClient::with_test_endpoint(Region::US, endpoint);
        client.set_test_access_token("synthetic-access-token");
        let error = setup_account_devices(&client).await.unwrap_err();
        assert!(matches!(error, crate::PecronError::DeviceNotFound(_)));
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 1);
        assert!(
            String::from_utf8_lossy(&requests[0])
                .starts_with("GET /v2/binding/enduserapi/userDeviceList")
        );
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
                ble_enabled: true,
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
        assert!(device.ble_enabled);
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

        let config_dir =
            std::env::temp_dir().join(format!("pecron-setup-workflow-{}", std::process::id()));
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
}

#[cfg(all(test, feature = "cloud-mqtt"))]
mod high_frequency_warmup_tests {
    use std::{sync::Arc, time::Duration};

    use tokio::sync::mpsc;

    use super::{high_frequency_warmup_allowed, run_warmup_until_shutdown};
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
