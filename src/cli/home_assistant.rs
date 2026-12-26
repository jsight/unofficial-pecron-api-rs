use std::{collections::HashMap, sync::Arc};

use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
};

use crate::{
    AppConfig, Device, HomeAssistantConfig, MonitorSnapshot, Result, RoutedRuleExecutor,
    TslProperty, rules::ManagedControlCatalog,
};

use super::{
    ha_mqtt_runtime::{HaMqttService, refresh_recovered_discovery, stop_ha_mqtt},
    log_safe,
};

pub(super) fn monitoring_config(
    config: Option<&AppConfig>,
    opt_in: bool,
    continuous: bool,
) -> Option<HomeAssistantConfig> {
    if !continuous {
        return None;
    }
    let mut ha = config
        .map(|config| config.home_assistant.clone())
        .unwrap_or_default();
    if !ha.enabled && !opt_in {
        return None;
    }
    ha.enabled = true;
    ha.mqtt_host.get_or_insert_with(|| "localhost".into());
    Some(ha)
}

pub(super) fn discovery_tsl(
    catalog: &ManagedControlCatalog,
    controls: &RoutedRuleExecutor,
    device_key: &str,
) -> Option<Vec<TslProperty>> {
    let mut properties = catalog.properties_for(device_key)?;
    if !controls.has_home_assistant_route(device_key) {
        for property in &mut properties {
            property.writable = false;
        }
    }
    Some(properties)
}

pub(super) struct CliHomeAssistant {
    pub(super) snapshots: watch::Sender<Option<MonitorSnapshot>>,
    service: HaMqttService,
    stop_workers: watch::Sender<bool>,
    snapshot_worker: JoinHandle<()>,
    command_worker: JoinHandle<()>,
}

impl CliHomeAssistant {
    pub(super) fn start(
        config: &HomeAssistantConfig,
        devices: Vec<Device>,
        catalog: ManagedControlCatalog,
        controls: Arc<RoutedRuleExecutor>,
    ) -> Result<Self> {
        let mut properties: HashMap<_, _> = devices
            .iter()
            .filter_map(|device| {
                discovery_tsl(&catalog, &controls, &device.device_key)
                    .map(|properties| (device.device_key.clone(), properties))
            })
            .collect();
        let (commands, mut command_receiver) = mpsc::channel(128);
        let service = HaMqttService::start(
            config,
            "pecron_ha_cli",
            devices.iter().map(|device| {
                let tsl = properties
                    .get(&device.device_key)
                    .map(Vec::as_slice)
                    .unwrap_or_default();
                (device, tsl)
            }),
            commands,
        )?;
        let (snapshots, mut snapshot_receiver) = watch::channel::<Option<MonitorSnapshot>>(None);
        let (stop_workers, mut snapshot_stop) = watch::channel(false);
        let mut command_stop = snapshot_stop.clone();
        let bridge = service.bridge.clone();
        let client = service.client.clone();
        let snapshot_controls = controls.clone();
        let snapshot_worker = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = snapshot_stop.changed() => break,
                    changed = snapshot_receiver.changed() => {
                        if changed.is_err() {
                            break;
                        }
                        let Some(snapshot) = snapshot_receiver.borrow_and_update().clone() else {
                            continue;
                        };
                        let publish = async {
                            let mut refresh = Vec::new();
                            for device in &devices {
                                let Some(current) = discovery_tsl(&catalog, &snapshot_controls, &device.device_key) else {
                                    continue;
                                };
                                if properties.get(&device.device_key) != Some(&current) {
                                    properties.insert(device.device_key.clone(), current.clone());
                                    refresh.push((device.clone(), current));
                                }
                            }
                            if !refresh.is_empty() {
                                refresh_recovered_discovery(&bridge, &client, refresh).await;
                            }
                            if let Err(error) = bridge.lock().await.publish_snapshot(&snapshot, &devices).await {
                                log_safe("Home Assistant snapshot publish failed", &error);
                            }
                        };
                        tokio::select! {
                            biased;
                            _ = snapshot_stop.changed() => break,
                            _ = publish => {}
                        }
                    }
                }
            }
        });
        let bridge = service.bridge.clone();
        let command_worker = tokio::spawn(async move {
            loop {
                let (topic, payload) = tokio::select! {
                    biased;
                    _ = command_stop.changed() => break,
                    command = command_receiver.recv() => {
                        let Some(command) = command else { break };
                        command
                    }
                };
                let command = tokio::select! {
                    biased;
                    _ = command_stop.changed() => break,
                    bridge = bridge.lock() => bridge.parse_command(&topic, &payload),
                };
                match command {
                    Ok(command) => {
                        match controls
                            .set_home_assistant_property(
                                &command.device.device_key,
                                &command.property_code,
                                command.value,
                                &command_stop,
                            )
                            .await
                        {
                            Ok(Some(result)) => eprintln!(
                                "pecron: Home Assistant control accepted via {:?} ({:?})",
                                result.transport, result.verification,
                            ),
                            Ok(None) => break,
                            Err(error) => log_safe("Home Assistant control failed", &error),
                        }
                    }
                    Err(error) => log_safe("Home Assistant command was rejected", &error),
                }
            }
        });
        Ok(Self {
            snapshots,
            service,
            stop_workers,
            snapshot_worker,
            command_worker,
        })
    }

    pub(super) async fn stop(self) {
        self.stop_workers.send_replace(true);
        let _ = self.snapshot_worker.await;
        let _ = self.command_worker.await;
        let HaMqttService {
            bridge,
            stop_replay,
            shutdown,
            task,
            ..
        } = self.service;
        stop_ha_mqtt(&bridge, stop_replay, shutdown, task).await;
    }
}
