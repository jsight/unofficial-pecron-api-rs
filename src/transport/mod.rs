//! Local device transports.

pub mod selection;
pub mod tcp;

#[cfg(feature = "ble")]
pub mod ble;

pub use tcp::{AuthKey, ControlValue, READ_ONLY_LOCAL_COMMANDS, ReadOnlyCommandGuard};
