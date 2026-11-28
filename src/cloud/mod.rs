//! Cloud-facing public types and convenience re-exports.

pub mod fallback;
pub mod models;

#[cfg(feature = "cloud-mqtt")]
pub mod mqtt;

/// Cloud write result/value types; writes are explicit `CloudClient` methods.
pub mod commands {
    pub use crate::model::{CommandResult, PropertyValue};

    #[cfg(test)]
    mod tests {
        use serde_json::json;

        use super::CommandResult;

        #[test]
        fn command_results_are_scoped_to_the_requested_device() {
            let result = CommandResult::from_api(
                &json!({
                    "successList": [
                        {"data":{"productKey":"other","deviceKey":"device"},"ticket":"wrong"},
                        {"data":{"productKey":"product","deviceKey":"device"},"ticket":"right"}
                    ]
                }),
                "product",
                "device",
            );
            assert!(result.success);
            assert_eq!(result.ticket.as_deref(), Some("right"));
        }
    }
}

pub use crate::cloud_auth::{CloudClient, CloudTokens, RegionSettings, region_settings};
