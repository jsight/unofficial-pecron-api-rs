use std::{
    collections::HashMap,
    fs,
    path::Path,
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rumqttc::{AsyncClient, Event, Incoming, MqttOptions, Outgoing, QoS, Transport};
use tokio::sync::{Mutex, mpsc, watch};
use unofficial_pecron_api_rs::config::ConfigStore;
use unofficial_pecron_api_rs::{AddonHealth, AddonOptions};
use unofficial_pecron_api_rs::{
    AlertManager, AppConfig, CloudClient, CloudMqttConfig, CloudMqttHandle, CloudMqttSession,
    CloudRestControlBackend, CloudRestStatusSource, ConfigDevice, ControlBackend, ControlRouter,
    Device, HaControlCommand, HaMqttMessage, HaMqttPublisher, HomeAssistantBridge,
    HomeAssistantMqttConfig, Monitor, MonitorDevice, MonitorPolicy, MonitorSnapshot, PecronError,
    Result, TransportCoordinator, TransportMode, TransportPolicy, WifiControlBackend,
    WifiTcpStatusSource, control_datapoints_with_overrides,
};
#[cfg(feature = "ble")]
use unofficial_pecron_api_rs::{BleControlBackend, BleStatusSource};
use zeroize::Zeroizing;

const OPTIONS_PATH: &str = "/data/options.json";
const DATA_DIR: &str = "/data";
const HEALTH_PATH: &str = "/data/health.json";

static SHUTDOWN_REQUESTED: AtomicBool = AtomicBool::new(false);

struct SelectedDevice {
    device: Device,
    configured: ConfigDevice,
    account_bound: bool,
    tsl: Vec<unofficial_pecron_api_rs::TslProperty>,
}

struct CloudMqttRuntime {
    shutdown: watch::Sender<bool>,
    task: tokio::task::JoinHandle<Result<()>>,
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
    }
}

struct RumqttPublisher {
    client: AsyncClient,
}

#[unofficial_pecron_api_rs::async_trait]
impl HaMqttPublisher for RumqttPublisher {
    async fn publish(&self, message: HaMqttMessage) -> Result<()> {
        let qos = match message.qos {
            0 => QoS::AtMostOnce,
            1 => QoS::AtLeastOnce,
            _ => QoS::ExactlyOnce,
        };
        self.client
            .publish(message.topic, qos, message.retain, message.payload)
            .await
            .map_err(|_| {
                PecronError::Transport("Home Assistant MQTT publish queue is unavailable".into())
            })
    }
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
    let max_age = std::env::var("PECRON_ADDON_HEALTH_MAX_AGE_SECONDS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(300);
    let now = unix_time_ms();
    match AddonHealth::read_fresh(Path::new(HEALTH_PATH), now, Duration::from_secs(max_age)) {
        Ok(_) => ExitCode::SUCCESS,
        Err(_) => ExitCode::FAILURE,
    }
}

async fn run() -> Result<()> {
    let options =
        Zeroizing::new(fs::read(OPTIONS_PATH).map_err(|_| {
            PecronError::InvalidInput("Supervisor options file is unavailable".into())
        })?);
    let addon = AddonOptions::parse_json(&options)?;
    let private_config_path = addon.persist_private_config(Path::new(DATA_DIR))?;
    drop(addon);
    let config = ConfigStore::new(private_config_path).load()?;

    let mode = config.transport;
    let has_cloud_credentials = config.email.is_some() && config.password.is_some();
    let cloud = if mode_uses_cloud(mode) && has_cloud_credentials {
        match connect_cloud(&config).await {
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

    let selected = prepare_devices(&config, cloud.as_ref()).await?;
    let bound_devices = selected
        .iter()
        .filter(|selected| selected.account_bound)
        .map(|selected| selected.device.clone())
        .collect::<Vec<_>>();

    #[cfg(feature = "cloud-mqtt")]
    let mqtt_cache = Arc::new(unofficial_pecron_api_rs::MqttStatusCache::default());
    #[cfg(not(feature = "cloud-mqtt"))]
    let mqtt_cache = ();

    let mut cloud_mqtt = if mode_uses_cloud_mqtt(mode) && !bound_devices.is_empty() {
        if let Some(client) = cloud.as_ref() {
            Some(start_cloud_mqtt(client, &bound_devices, mqtt_cache.clone()).await?)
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

    let monitor = build_monitor(&config, &selected, cloud.as_ref(), &mqtt_cache).await?;
    let monitor = Arc::new(monitor);
    let data_devices = selected
        .iter()
        .map(|selected| selected.device.clone())
        .collect::<Vec<_>>();
    let control_routers = build_control_routers(
        &config,
        &selected,
        cloud_mqtt.as_ref().map(|mqtt| mqtt.handle.clone()),
    )
    .await?;

    let ha = &config.home_assistant;
    let mqtt_options = home_assistant_mqtt_options(ha, "pecron_ha_addon")?;
    let (ha_client, event_loop) = AsyncClient::new(mqtt_options, 4096);
    let publisher = Arc::new(RumqttPublisher {
        client: ha_client.clone(),
    });
    let bridge_config = HomeAssistantMqttConfig::from_app_config(ha)?;
    let mut bridge = HomeAssistantBridge::new(publisher, bridge_config)?;
    for selected in &selected {
        bridge
            .publish_discovery(&selected.device, &selected.tsl)
            .await?;
    }
    let bridge = Arc::new(Mutex::new(bridge));

    let (command_sender, mut command_receiver) = mpsc::channel::<(String, String)>(128);
    let (ha_shutdown, ha_shutdown_receiver) = watch::channel(false);
    let command_device_keys = data_devices
        .iter()
        .map(|device| device.device_key.clone())
        .collect::<Vec<_>>();
    let bridge_task = tokio::spawn(run_ha_mqtt(
        ha_client,
        event_loop,
        bridge.clone(),
        command_device_keys,
        command_sender,
        ha_shutdown_receiver,
        || {},
    ));

    let mut alerts = AlertManager::new(config.alerts.clone())?;
    let (monitor_shutdown, monitor_receiver) = watch::channel(false);
    let (snapshot_sender, mut snapshot_receiver) = mpsc::channel(2);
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
    loop {
        tokio::select! {
            _ = wait_for_shutdown_signal() => break,
            snapshot = snapshot_receiver.recv() => {
                let Some(snapshot) = snapshot else { break; };
                record_health(&snapshot);
                deliver_alerts(&mut alerts, &snapshot).await;
                if let Err(error) = bridge.lock().await.publish_snapshot(&snapshot, &data_devices).await {
                    log_safe("Home Assistant state publish failed", &error);
                }
                let unavailable = snapshot.devices.iter().filter(|device| {
                    !matches!(device.quality, unofficial_pecron_api_rs::MonitorQuality::Telemetry | unofficial_pecron_api_rs::MonitorQuality::Partial)
                }).count();
                eprintln!("pecron-addon: completed status cycle; devices={}, unavailable={unavailable}", snapshot.devices.len());
            }
            message = command_receiver.recv() => {
                let Some((topic, payload)) = message else { break; };
                execute_ha_command(&bridge, &control_routers, &selected, &topic, &payload).await;
            }
            joined = &mut monitor_task => {
                monitor_result = Some(joined);
                break;
            }
        }
    }

    let _ = monitor_shutdown.send(true);
    let monitor_result = match monitor_result {
        Some(result) => result,
        None => monitor_task.await,
    }
    .map_err(|_| PecronError::Transport("monitor task failed".into()))?;
    for selected in &selected {
        if let Err(error) = bridge.lock().await.mark_offline(&selected.device).await {
            log_safe("could not publish offline availability", &error);
        }
    }
    let _ = ha_shutdown.send(true);
    if bridge_task.await.is_err() {
        eprintln!("pecron-addon: Home Assistant MQTT task failed");
    }
    if let Some(mqtt) = cloud_mqtt.take() {
        mqtt.stop().await;
    }
    monitor_result
}

fn home_assistant_mqtt_options(
    ha: &unofficial_pecron_api_rs::HomeAssistantConfig,
    client_id: &str,
) -> Result<MqttOptions> {
    let host = ha
        .mqtt_host
        .as_deref()
        .ok_or_else(|| PecronError::InvalidInput("Home Assistant MQTT host is required".into()))?;
    let default_port = if ha.mqtt_tls { 8883 } else { 1883 };
    let mut options = MqttOptions::new(client_id, host, ha.mqtt_port.unwrap_or(default_port));
    options.set_keep_alive(Duration::from_secs(30));
    if ha.mqtt_tls {
        options.set_transport(Transport::tls_with_default_config());
    }
    if let (Some(username), Some(password)) = (&ha.mqtt_username, &ha.mqtt_password) {
        options.set_credentials(username, password.expose_secret());
    }
    Ok(options)
}

async fn connect_cloud(config: &AppConfig) -> Result<CloudClient> {
    let email = config
        .email
        .as_deref()
        .ok_or_else(|| PecronError::InvalidInput("Pecron cloud email is required".into()))?;
    let password = config
        .password
        .as_ref()
        .ok_or_else(|| PecronError::InvalidInput("Pecron cloud password is required".into()))?;
    let mut client = CloudClient::new(config.region.into())?;
    client.login(email, password.expose_secret()).await?;
    Ok(client)
}

async fn prepare_devices(
    config: &AppConfig,
    cloud: Option<&Arc<Mutex<CloudClient>>>,
) -> Result<Vec<SelectedDevice>> {
    let account_devices = if let Some(client) = cloud {
        match client.lock().await.get_devices().await {
            Ok(devices) => Some(devices),
            Err(error) if config.transport == TransportMode::Automatic => {
                log_safe(
                    "account device list is unavailable; automatic mode will try local sources",
                    &error,
                );
                None
            }
            Err(error) => return Err(error),
        }
    } else {
        None
    };
    let mut selected = Vec::with_capacity(config.devices.len());
    for configured in &config.devices {
        let bound = account_devices.as_ref().and_then(|devices| {
            devices.iter().find(|device| {
                device
                    .product_key
                    .eq_ignore_ascii_case(&configured.product_key)
                    && device
                        .device_key
                        .eq_ignore_ascii_case(&configured.device_key)
            })
        });
        if matches!(
            config.transport,
            TransportMode::CloudOnly | TransportMode::RestOnly | TransportMode::MqttOnly
        ) && bound.is_none()
        {
            return Err(PecronError::DeviceNotFound(format!(
                "configured device {} is not bound to this Pecron account",
                configured.device_key
            )));
        }
        let device = bound
            .cloned()
            .unwrap_or_else(|| config_device_as_device(configured));
        let tsl = if let (Some(client), Some(_)) = (cloud, bound) {
            match client.lock().await.get_product_tsl(&device).await {
                Ok(tsl) if !tsl.is_empty() => tsl,
                Ok(_) => cached_tsl(configured),
                Err(error) => {
                    log_safe(
                        "product TSL read failed; using the configured cache",
                        &error,
                    );
                    cached_tsl(configured)
                }
            }
        } else {
            cached_tsl(configured)
        };
        selected.push(SelectedDevice {
            device,
            configured: configured.clone(),
            account_bound: bound.is_some(),
            tsl,
        });
    }
    if selected.is_empty() {
        return Err(PecronError::InvalidInput(
            "no Pecron devices are configured".into(),
        ));
    }
    Ok(selected)
}

fn cached_tsl(configured: &ConfigDevice) -> Vec<unofficial_pecron_api_rs::TslProperty> {
    configured
        .tsl_cache
        .as_ref()
        .into_iter()
        .flatten()
        .filter_map(|value| serde_json::from_value(value.clone()).ok())
        .collect()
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

async fn build_monitor(
    config: &AppConfig,
    selected: &[SelectedDevice],
    cloud: Option<&Arc<Mutex<CloudClient>>>,
    mqtt_cache: &Arc<unofficial_pecron_api_rs::MqttStatusCache>,
) -> Result<Monitor> {
    let mode = config.transport;
    let poll_interval = Duration::from_secs(config.poll_interval);
    let transport_policy = TransportPolicy::new(mode, poll_interval)?;
    let monitor_policy = MonitorPolicy::new(poll_interval, mode)?;
    let mut monitor_devices = Vec::with_capacity(selected.len());
    for selected in selected {
        let model = selected
            .configured
            .model
            .as_deref()
            .or(selected.configured.product_name.as_deref())
            .unwrap_or(&selected.device.product_name)
            .to_owned();
        let mut sources: Vec<Arc<dyn unofficial_pecron_api_rs::StatusSource>> = Vec::new();
        if mode_uses_wifi(mode) {
            if let (Some(ip), Some(key)) = (
                selected.configured.lan_ip,
                selected.configured.auth_key.as_ref(),
            ) {
                sources.push(Arc::new(WifiTcpStatusSource::for_model(
                    ip.to_string(),
                    key.expose_secret(),
                    &model,
                )?));
            }
        }
        #[cfg(feature = "ble")]
        if mode_uses_ble(mode)
            && (selected.configured.ble_enabled || selected.configured.ble_address.is_some())
        {
            if let Some(key) = selected.configured.auth_key.as_ref() {
                match unofficial_pecron_api_rs::transport::ble::BleTransport::new(
                    key.expose_secret(),
                    selected.configured.ble_address.clone(),
                    Some(selected.device.device_key.clone()),
                )
                .await
                {
                    Ok(transport) => sources.push(Arc::new(BleStatusSource::new(transport))),
                    Err(error) if mode == TransportMode::BleOnly => return Err(error),
                    Err(error) => log_safe("BLE source is unavailable", &error),
                }
            }
        }
        #[cfg(feature = "cloud-mqtt")]
        if mode_uses_cloud_mqtt(mode) && selected.account_bound {
            sources.push(mqtt_cache.clone());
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
        let coordinator = Arc::new(TransportCoordinator::new(
            transport_policy.clone(),
            model.clone(),
            sources,
        )?);
        monitor_devices
            .push(MonitorDevice::new(selected.device.clone(), coordinator).with_model(model));
    }
    Monitor::new(monitor_policy, monitor_devices)
}

async fn build_control_routers(
    config: &AppConfig,
    selected: &[SelectedDevice],
    mqtt_handle: Option<CloudMqttHandle>,
) -> Result<HashMap<String, ControlRouter>> {
    let mode = config.transport;
    let needs_rest = mode_uses_rest(mode) && selected.iter().any(|device| device.account_bound);
    let cloud_control = if needs_rest {
        Some(Arc::new(connect_cloud(config).await?))
    } else {
        None
    };
    let mut routers = HashMap::new();
    for selected in selected {
        let mappings = control_datapoints_with_overrides(selected.configured.controls.as_ref())?;
        let mut backends: Vec<Arc<dyn ControlBackend>> = Vec::new();
        if mode_uses_wifi(mode) {
            if let (Some(ip), Some(key)) = (
                selected.configured.lan_ip,
                selected.configured.auth_key.as_ref(),
            ) {
                let transport = unofficial_pecron_api_rs::transport::tcp::LocalTcpTransport::new(
                    ip.to_string(),
                    key.expose_secret(),
                )?;
                backends.push(Arc::new(WifiControlBackend::new(
                    &selected.device,
                    transport,
                    mappings.clone(),
                )?));
            }
        }
        #[cfg(feature = "ble")]
        if mode_uses_ble(mode)
            && (selected.configured.ble_enabled || selected.configured.ble_address.is_some())
        {
            if let Some(key) = selected.configured.auth_key.as_ref() {
                match unofficial_pecron_api_rs::transport::ble::BleTransport::new(
                    key.expose_secret(),
                    selected.configured.ble_address.clone(),
                    Some(selected.device.device_key.clone()),
                )
                .await
                {
                    Ok(transport) => backends.push(Arc::new(BleControlBackend::new(
                        &selected.device,
                        transport,
                        mappings.clone(),
                    )?)),
                    Err(error) if mode == TransportMode::BleOnly => return Err(error),
                    Err(error) => log_safe("BLE control backend is unavailable", &error),
                }
            }
        }
        #[cfg(feature = "cloud-mqtt")]
        if mode_uses_cloud_mqtt(mode) && selected.account_bound {
            if let Some(handle) = mqtt_handle.as_ref() {
                backends.push(Arc::new(
                    unofficial_pecron_api_rs::CloudMqttControlBackend::new(
                        handle.clone(),
                        mappings.clone(),
                    ),
                ));
            }
        }
        if mode_uses_rest(mode) && selected.account_bound {
            if let Some(client) = cloud_control.as_ref() {
                backends.push(Arc::new(CloudRestControlBackend::new(client.clone())));
            }
        }
        routers.insert(
            selected.device.device_key.clone(),
            ControlRouter::new(backends),
        );
    }
    Ok(routers)
}

async fn start_cloud_mqtt(
    client: &Arc<Mutex<CloudClient>>,
    devices: &[Device],
    cache: Arc<unofficial_pecron_api_rs::MqttStatusCache>,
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
    let config = CloudMqttConfig::from_tokens(region, &tokens, devices)?;
    let (session, handle) = CloudMqttSession::new(config);
    let mut events = handle.subscribe();
    let (shutdown, receiver) = watch::channel(false);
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
    Ok(CloudMqttRuntime {
        shutdown,
        task,
        handle,
    })
}

async fn graceful_mqtt_disconnect(client: &AsyncClient, event_loop: &mut rumqttc::EventLoop) {
    let _ = client.disconnect().await;
    let _ = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match event_loop.poll().await {
                Ok(Event::Outgoing(Outgoing::Disconnect)) => break,
                Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                Ok(_) => {}
            }
        }
    })
    .await;
}

async fn run_ha_mqtt<F>(
    client: AsyncClient,
    mut event_loop: rumqttc::EventLoop,
    bridge: Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    device_keys: Vec<String>,
    commands: mpsc::Sender<(String, String)>,
    mut shutdown: watch::Receiver<bool>,
    mut on_disconnect_error: F,
) where
    F: FnMut() + Send + 'static,
{
    let mut last_connection_notice = None;
    loop {
        tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            event = event_loop.poll() => match event {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    last_connection_notice = None;
                    if let Err(error) = bridge.lock().await.on_connected().await {
                        log_safe("Home Assistant discovery replay failed", &error);
                    }
                    for device_key in &device_keys {
                        let topics = bridge.lock().await.command_topics(device_key);
                        for topic in topics {
                            if client.subscribe(topic, QoS::AtLeastOnce).await.is_err() {
                                eprintln!("pecron-addon: command subscription queue is unavailable");
                            }
                        }
                    }
                }
                Ok(Event::Incoming(Incoming::Publish(message))) => {
                    let payload = String::from_utf8_lossy(&message.payload).into_owned();
                    if commands.send((message.topic, payload)).await.is_err() { break; }
                }
                Ok(_) => {}
                Err(_) => {
                    on_disconnect_error();
                    let now = tokio::time::Instant::now();
                    if last_connection_notice
                        .is_none_or(|last: tokio::time::Instant| now.duration_since(last) >= Duration::from_secs(30))
                    {
                        eprintln!("pecron-addon: Home Assistant MQTT disconnected; reconnecting");
                        last_connection_notice = Some(now);
                    }
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {},
                        changed = shutdown.changed() => if changed.is_err() || *shutdown.borrow() { break; }
                    }
                }
            }
        }
    }
    graceful_mqtt_disconnect(&client, &mut event_loop).await;
}

async fn execute_ha_command(
    bridge: &Arc<Mutex<HomeAssistantBridge<RumqttPublisher>>>,
    routers: &HashMap<String, ControlRouter>,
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
        .set(&command.device, property, command.value, true)
        .await
    {
        Ok(result) => eprintln!(
            "pecron-addon: Home Assistant control accepted via {:?} ({:?})",
            result.transport, result.verification
        ),
        Err(error) => log_safe("Home Assistant control failed", &error),
    }
}

fn record_health(snapshot: &MonitorSnapshot) {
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
        device_count: snapshot.devices.len(),
        unavailable_count,
        error_class: None,
    };
    if health.write_private(Path::new(HEALTH_PATH)).is_err() {
        eprintln!("pecron-addon: health snapshot could not be written");
    }
}

async fn deliver_alerts(alerts: &mut AlertManager, snapshot: &MonitorSnapshot) {
    let now = snapshot.collected_at_unix_ms as f64 / 1000.0;
    for device in &snapshot.devices {
        let Some(telemetry) = &device.telemetry else {
            continue;
        };
        let Some(battery) = telemetry.battery_percentage else {
            continue;
        };
        let result = alerts
            .observe_at(
                &device.device_key,
                Some(&device.device_name),
                f64::from(battery),
                telemetry.voltage,
                telemetry.remain_time,
                now,
            )
            .await;
        match result {
            Ok(report) => {
                if let Some(notification) = report.notification {
                    eprintln!("pecron-addon: {}", notification.message);
                }
                for delivery in report.deliveries {
                    if delivery.result.is_err() {
                        eprintln!("pecron-addon: an alert channel delivery failed");
                    }
                }
            }
            Err(_) => eprintln!("pecron-addon: ignored an invalid alert telemetry sample"),
        }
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
        PecronError::Http(_) => "http",
        PecronError::Ttlv(_) | PecronError::Crypto => "protocol",
        PecronError::Json(_) => "serialization",
        PecronError::DeviceNotFound(_) => "device_selection",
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
    use std::{collections::HashSet, io};

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        sync::oneshot,
    };

    use super::*;

    async fn read_packet(stream: &mut TcpStream) -> io::Result<(u8, Vec<u8>)> {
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

    async fn write_packet(stream: &mut TcpStream, header: u8, body: &[u8]) -> io::Result<()> {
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

    async fn send_publish(stream: &mut TcpStream, topic: &str, payload: &str) -> io::Result<()> {
        let mut body = Vec::with_capacity(2 + topic.len() + payload.len());
        body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
        body.extend_from_slice(topic.as_bytes());
        body.extend_from_slice(payload.as_bytes());
        write_packet(stream, 0x30, &body).await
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
    ) -> io::Result<()> {
        let command_topic = "pecron/ADDON-TEST/ac/set";
        let mut replay_seen = Some(replay_seen);
        for connection_number in 1..=2 {
            let (mut stream, _) = listener.accept().await?;
            let mut discovery_seen = false;
            let mut command_subscribed = false;
            loop {
                let (header, body) = read_packet(&mut stream).await?;
                match header >> 4 {
                    1 => write_packet(&mut stream, 0x20, &[0, 0]).await?, // CONNACK
                    3 => {
                        let topic = mqtt_topic(&body).await?;
                        if topic.starts_with("homeassistant/") && topic.ends_with("/config") {
                            discovery_seen = true;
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
                            write_packet(
                                &mut stream,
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
                        write_packet(&mut stream, 0x90, &ack).await?; // SUBACK
                        if topics.contains(command_topic) {
                            command_subscribed = true;
                            if connection_number == 1 {
                                send_publish(&mut stream, command_topic, "ON").await?;
                            }
                        }
                    }
                    14 if connection_number == 2 => {
                        let _ = shutdown_seen.send(());
                        return Ok(());
                    }
                    _ => {}
                }
                if discovery_seen && command_subscribed {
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
            options.broker_address(),
            ("broker.example.test".into(), 8883)
        );
        assert!(matches!(options.transport(), Transport::Tls(_)));

        let explicit = unofficial_pecron_api_rs::HomeAssistantConfig {
            mqtt_port: Some(8884),
            ..config
        };
        assert_eq!(
            home_assistant_mqtt_options(&explicit, "test-client")
                .unwrap()
                .broker_address()
                .1,
            8884
        );
    }

    #[tokio::test]
    async fn mqtt_lifecycle_replays_discovery_resubscribes_dispatches_and_shuts_down() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (replay_sender, replay_receiver) = oneshot::channel();
            let (shutdown_sender, broker_shutdown_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker(listener, replay_sender, shutdown_sender));

            let device = Device {
                device_name: "E3800 test station".into(),
                product_key: "PRODUCT-ADDON-TEST".into(),
                device_key: "ADDON-TEST".into(),
                product_name: "E3800LFP".into(),
                ..Device::default()
            };
            let property = unofficial_pecron_api_rs::TslProperty {
                code: "ac_switch_hm".into(),
                name: "AC switch".into(),
                data_type: "BOOL".into(),
                sub_type: "RW".into(),
                writable: true,
                specs: None,
                enum_values: Vec::new(),
                int_spec: None,
            };
            let options = MqttOptions::new("addon-contract-test", "127.0.0.1", address.port());
            let (client, event_loop) = AsyncClient::new(options, 4096);
            let bridge = HomeAssistantBridge::new(
                Arc::new(RumqttPublisher {
                    client: client.clone(),
                }),
                HomeAssistantMqttConfig {
                    clear_discovery_on_connect: false,
                    ..HomeAssistantMqttConfig::default()
                },
            )
            .unwrap();
            let mut bridge = bridge;
            bridge
                .publish_discovery(&device, &[property])
                .await
                .unwrap();
            let bridge = Arc::new(Mutex::new(bridge));
            let (command_sender, mut command_receiver) = mpsc::channel(8);
            let (shutdown, shutdown_receiver) = watch::channel(false);
            let service = tokio::spawn(run_ha_mqtt(
                client,
                event_loop,
                bridge,
                vec![device.device_key],
                command_sender,
                shutdown_receiver,
                || {},
            ));

            let received = tokio::time::timeout(Duration::from_secs(5), command_receiver.recv())
                .await
                .expect("fake MQTT command is delivered")
                .expect("command receiver stays open");
            assert_eq!(received, ("pecron/ADDON-TEST/ac/set".into(), "ON".into()));
            tokio::time::timeout(Duration::from_secs(5), replay_receiver)
                .await
                .expect("reconnected session replays discovery and subscriptions")
                .expect("second broker connection observed");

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
    async fn mqtt_shutdown_during_reconnect_backoff_sends_graceful_disconnect() {
        tokio::time::timeout(Duration::from_secs(8), async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let (shutdown_sender, shutdown_receiver) = oneshot::channel();
            let broker = tokio::spawn(fake_mqtt_broker_during_shutdown_retry(
                listener,
                shutdown_sender,
            ));

            let options =
                MqttOptions::new("addon-shutdown-retry-test", "127.0.0.1", address.port());
            let (client, event_loop) = AsyncClient::new(options, 16);
            let bridge = HomeAssistantBridge::new(
                Arc::new(RumqttPublisher {
                    client: client.clone(),
                }),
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
                client,
                event_loop,
                Arc::new(Mutex::new(bridge)),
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
}
