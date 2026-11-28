//! Minimal example of embedding the monitor in a host-owned Tokio runtime.

use std::{error::Error, sync::Arc, time::Duration};

use serde_json::{Map, json};
use tokio::sync::{mpsc, watch};
use unofficial_pecron_api_rs::prelude::*;

struct ExampleStatusSource;

#[async_trait]
impl StatusSource for ExampleStatusSource {
    fn kind(&self) -> TransportKind {
        TransportKind::Wifi
    }

    async fn read_status(&self, _device_key: &str) -> Result<Option<SourceObservation>> {
        let values = Map::from_iter([
            ("battery_percentage".into(), json!(75)),
            ("ac_input_power".into(), json!(240)),
            ("ac_output_power".into(), json!(120)),
        ]);
        Ok(Some(SourceObservation::now(values)))
    }
}

async fn run_example() -> std::result::Result<(), Box<dyn Error>> {
    let device = Device {
        device_key: "EXAMPLE_DEVICE".into(),
        product_key: "EXAMPLE_PRODUCT".into(),
        device_name: "Example Pecron".into(),
        product_name: "E1500LFP".into(),
        ..Device::default()
    };
    let transport_policy = TransportPolicy::new(TransportMode::WifiOnly, Duration::from_secs(1))?;
    let coordinator = Arc::new(TransportCoordinator::new(
        transport_policy,
        "E1500LFP",
        vec![Arc::new(ExampleStatusSource)],
    )?);
    let monitor_policy = MonitorPolicy::new(Duration::from_secs(1), TransportMode::WifiOnly)?;
    let monitor = Arc::new(Monitor::new(
        monitor_policy,
        vec![MonitorDevice::new(device, coordinator)],
    )?);

    // The host application owns runtime creation, task scheduling and stop signals.
    let (stop, stop_receiver) = watch::channel(false);
    let (state_sender, mut state_receiver) = mpsc::channel(4);
    let monitor_task =
        tokio::spawn(async move { monitor.run_to_channel(stop_receiver, state_sender).await });
    if let Some(snapshot) = state_receiver.recv().await {
        println!("{}", snapshot.to_json()?);
    }
    let _ = stop.send(true);
    monitor_task.await??;
    Ok(())
}

fn main() -> std::result::Result<(), Box<dyn Error>> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run_example())
}
