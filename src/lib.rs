#![doc = include_str!("../README.md")]

pub mod addon;
pub mod alerts;
pub mod auth;
#[cfg(feature = "cli")]
pub mod cli;
pub mod cloud;
pub mod cloud_api;
pub mod cloud_auth;
pub mod config;
pub mod controls;
pub mod diagnostics;
pub mod energy;
pub mod error;
pub mod home_assistant;
pub mod model;
pub mod monitor;
pub mod output_state;
pub mod protocol;
pub mod restore;
pub mod rules;
pub mod telemetry;
pub mod transport;
#[cfg(feature = "tui")]
pub(crate) mod tui;
pub mod warmup;

#[cfg(feature = "tui")]
pub(crate) use monitor::MonitorControl;

/// Re-export of the async-trait attribute used by the crate's public adapter
/// traits, so consumers can implement those traits without adding a separate
/// macro dependency.
pub use async_trait::async_trait;

pub use addon::{AddonHealth, AddonOptions};
pub use alerts::{
    AlertChannel, AlertDeliveryError, AlertDeliveryReport, AlertFailureKind, AlertKind,
    AlertManager, AlertNotification, AlertReport, AlertSender, ReqwestAlertSender,
};
pub use cloud::fallback::{
    CloudPollMode, CloudPollPolicy, CloudRecoveryCooldown, CloudRetryPolicy,
    DEFAULT_CLOUD_POLL_INTERVAL, MIN_CLOUD_POLL_INTERVAL, RECOMMENDED_CLOUD_POLL_INTERVAL,
    should_fetch_rest,
};
#[cfg(feature = "cloud-mqtt")]
pub use cloud::mqtt::{
    CloudMqttConfig, CloudMqttEvent, CloudMqttHandle, CloudMqttSession, MqttConnection,
    MqttConnectionEvent, MqttConnector, MqttDevice, MqttReconnectPolicy,
};
pub use cloud_auth::{
    CloudClient, CloudCredentialSource, CloudCredentials, CloudTokens, RegionSettings,
    region_settings,
};
#[cfg(feature = "ble")]
pub use config::match_ble_advertisement;
pub use config::{
    AlertConfig, AlertEndpointConfig, AppConfig, AuthenticatedWifiAddressDiscovery, ConfigDevice,
    ConfigRegion, ConfigStore, DEFAULT_HIGH_FREQUENCY_WARMUP_SECONDS, DeviceAuthenticator,
    HomeAssistantConfig, Ipv4Subnet, LanScanner, RestoreOutputsConfig, RuleConfig, RuleStateConfig,
    TcpDeviceAuthenticator, TcpLanScanner, TelegramAlertConfig, discover_lan_devices,
    prepare_config_device, scan_lan_tcp, select_bound_devices, verify_lan_device,
};
#[cfg(feature = "ble")]
pub use controls::BleControlBackend;
#[cfg(feature = "cloud-mqtt")]
pub use controls::CloudMqttControlBackend;
pub use controls::{
    BackendWrite, CloudRestControlBackend, ControlAlias, ControlBackend, ControlProbePolicy,
    ControlProbeReport, ControlProbeStopReason, ControlResult, ControlRouter, ControlVerification,
    ProbeRestoration, WifiControlBackend, control_datapoints_with_overrides,
    default_control_datapoints, normalize_probe_integer, validate_control_value,
};
pub use diagnostics::{
    CloudDiagnosticApi, ControlCatalog, DiagnosticCheck, DiagnosticDevice, DiagnosticReport,
    DiagnosticState, RawField, RawInspection, SourceDiagnostic, inspect_controls,
    inspect_telemetry, redact_sensitive_value,
};
pub use energy::{DEFAULT_ENERGY_MAX_GAP, ENERGY_CHANNELS, EnergyClock, EnergyIntegrator};
pub use error::{PecronError, Result};
pub use home_assistant::{
    HaControlCommand, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge, HomeAssistantMqttConfig,
};
pub use model::{
    CommandResult, Device, DeviceProperties, PropertyValue, RawProperty, Region, SecretString,
    TslEnumValue, TslIntSpec, TslProperty,
};
pub use monitor::{
    ChargingPackStatus, DeviceStatus, Monitor, MonitorDevice, MonitorPolicy, MonitorQuality,
    MonitorSnapshot, battery_capacity_wh, format_duration_minutes,
};
pub use output_state::{OutputSnapshot, OutputStateStore};
pub use restore::{
    RestoreActionExecutor, RestoreManager, RestoreOutcome, RestorePlan, RestoreReport,
};
pub use rules::{
    AutomationEngine, InitialDeviceSnapshot, ProcessRuleCommandExecutor, RoutedRuleExecutor,
    RuleActionExecutor, RuleCommandExecutor, RuleCommandRequest, RuleDevice, RuleEvaluationContext,
    RuleExecution, RuleStateStore, parse_rule_command_argv, rule_time_window_matches,
};
pub use telemetry::{
    DeviceTelemetry, SENSOR_FIELD_MAPPINGS, SensorFieldMapping, supports_any_tsl_code,
};
pub use transport::selection::{
    CloudAvailabilityCache, CloudAvailabilitySnapshot, CloudRestStatusSource, CoordinatedStatus,
    LanAddressPersister, MqttStatusCache, RecoveringWifiStatusSource, SourceObservation,
    SourceOutcome, StatusSource, TcpWifiStatusSourceFactory, TelemetryQuality,
    TransportCoordinator, TransportKind, TransportMode, TransportPolicy, WifiAddressDiscovery,
    WifiRecoveryPolicy, WifiStatusSourceFactory, WifiTcpStatusSource,
};
pub use warmup::{
    CloudHighFrequencyReportingControl, HighFrequencyReportingControl, HighFrequencyWarmupPolicy,
    HighFrequencyWarmupReport, HighFrequencyWarmupSession, HighFrequencyWarmupTarget,
    high_frequency_reporting_effective,
};

#[cfg(feature = "ble")]
pub use transport::selection::BleStatusSource;

/// Common names for embedding a Pecron client in another async application.
/// The prelude deliberately excludes the optional CLI and TUI surfaces.
pub mod prelude {
    #[cfg(feature = "ble")]
    pub use crate::transport::selection::BleStatusSource;
    pub use crate::transport::selection::{
        CloudAvailabilityCache, SourceObservation, StatusSource,
    };
    pub use crate::{
        AppConfig, CloudClient, CloudCredentialSource, CloudCredentials, CloudTokens,
        CommandResult, ConfigDevice, ConfigStore, ControlBackend, ControlRouter, Device,
        DeviceProperties, DeviceStatus, EnergyClock, EnergyIntegrator, HaControlCommand,
        HomeAssistantBridge, HomeAssistantMqttConfig, Monitor, MonitorDevice, MonitorPolicy,
        MonitorSnapshot, PecronError, PropertyValue, Result, SecretString, TransportCoordinator,
        TransportKind, TransportMode, TransportPolicy, TslProperty, async_trait,
    };
    pub use crate::{
        AutomationEngine, InitialDeviceSnapshot, ProcessRuleCommandExecutor, RestoreActionExecutor,
        RestoreManager, RestorePlan, RuleActionExecutor, RuleDevice, RuleEvaluationContext,
    };
    #[cfg(feature = "cloud-mqtt")]
    pub use crate::{CloudMqttConfig, CloudMqttEvent, CloudMqttSession};
}
