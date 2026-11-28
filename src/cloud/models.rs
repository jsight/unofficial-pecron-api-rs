//! Typed cloud response models.

pub use crate::model::{
    CommandResult, Device, DeviceProperties, PropertyValue, RawProperty, Region, SecretString,
    TslEnumValue, TslIntSpec, TslProperty,
};

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{Device, DeviceProperties, TslProperty};

    #[test]
    fn cloud_model_namespace_preserves_supported_cloud_contracts() {
        let device: Device = serde_json::from_value(json!({
            "deviceName":"E1500LFP",
            "productKey":"product",
            "deviceKey":"device",
            "onlineStatus":"1"
        }))
        .unwrap();
        assert!(device.online);

        let properties = DeviceProperties::from_api(&[
            json!({"resourceCode":"battery_percentage","resourceValce":"73"}),
            json!({"resourceCode":"future_vendor_field","resourceValce":"preserved"}),
        ]);
        assert_eq!(properties.battery_percentage, Some(73));
        assert_eq!(properties.raw.len(), 2);
        assert_eq!(
            properties.get_by_code("future_vendor_field"),
            Some(&json!("preserved"))
        );

        let tsl = TslProperty::from_api(&json!({
            "code":"ac_switch_hm",
            "dataType":"BOOL",
            "subType":"RW"
        }))
        .unwrap();
        assert!(tsl.writable);
    }
}
