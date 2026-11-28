//! TTLV wire codec shared by the local TCP and BLE transports.
//!
//! Frames use `AA AA`, a big-endian length, an additive checksum, a packet ID,
//! a command, and an optional payload. Local frames apply AA/55 byte stuffing;
//! legacy cloud-independent request helpers can emit unstuffed frames.

use std::collections::HashMap;

use serde_json::{Map, Number, Value};
use thiserror::Error;

const MAGIC: [u8; 2] = [0xaa, 0xaa];
const MIN_DECLARED_LENGTH: usize = 5; // checksum + packet ID + command
const MAX_FIELDS: usize = 16_384;
const TSL_TOP: &[(u16, &str)] = &[
    (1, "battery_percentage"),
    (2, "remain_time"),
    (3, "remain_charging_time"),
    (4, "total_input_power"),
    (5, "total_output_power"),
    (27, "ups_status_hm"),
    (28, "dc_data_input_hm"),
    (29, "ac_data_input_hm"),
    (30, "dc_data_output_hm"),
    (31, "ac_data_output_hm"),
    (32, "ac_output_voltage_io"),
    (33, "ac_output_frequency_io"),
    (34, "noastime_io"),
    (35, "host_packet_data_jdb"),
    (36, "charging_pack_data_jdb"),
    (37, "device_status_hm"),
    (38, "dc_switch_hm"),
    (39, "add_bat_status_hm"),
    (40, "ac_switch_hm"),
    (41, "device_mode_info"),
    (42, "device_touch_locking_as"),
    (43, "auto_light_flag_as"),
    (44, "eco_quite_mode_as"),
    (45, "machine_screen_light_as"),
    (46, "ups_start_charge_value_as"),
    (47, "battery_temp"),
    (48, "charging_plate_temp"),
    (49, "inverter_temp"),
    (50, "ac_charging_power_ios"),
    (51, "device_standy_times_as"),
    (52, "device_manual"),
    (55, "dc_charging_power_enable"),
    (56, "bypass_enable"),
    (86, "battery_coding_us"),
    (87, "beep_voice_us"),
    (89, "battery_indicator_us"),
    (90, "FAULT_ALARM_ENUM"),
    (91, "battery_heating_mode"),
    (92, "charging_limit_voltage"),
    (93, "discharge_limiting_voltage"),
    (94, "charging_current_limit"),
    (95, "discharge_limiting_current"),
    (100, "high_frequency_reporting"),
];

/// Maximum frame size representable by the wire length field.
pub const MAX_FRAME_SIZE: usize = u16::MAX as usize + 4;

/// TTLV framing and field parsing errors.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TtlvError {
    #[error("invalid TTLV magic bytes")]
    InvalidMagic,
    #[error("TTLV frame is truncated: expected {expected} bytes, got {actual}")]
    TruncatedFrame { expected: usize, actual: usize },
    #[error("TTLV frame length {declared} does not match actual length {actual}")]
    LengthMismatch { declared: usize, actual: usize },
    #[error("TTLV frame exceeds maximum size {MAX_FRAME_SIZE}")]
    FrameTooLarge,
    #[error("invalid TTLV length {0}; header and packet fields are incomplete")]
    InvalidLength(usize),
    #[error("TTLV checksum mismatch: expected 0x{expected:02x}, computed 0x{actual:02x}")]
    ChecksumMismatch { expected: u8, actual: u8 },
    #[error("TTLV packet ID, command, or data-point ID is out of range")]
    ValueOutOfRange,
    #[error("TTLV field count exceeds maximum {MAX_FIELDS}")]
    TooManyFields,
    #[error("truncated TTLV field at payload offset {offset}")]
    TruncatedField { offset: usize },
    #[error("unsupported TTLV field type {0}")]
    UnknownFieldType(u8),
    #[error("TTLV struct at field {field_id} declares {count} children beyond its parent")]
    InvalidStructCount { field_id: u16, count: usize },
    #[error("TTLV array field {field_id} contains a non-struct item")]
    InvalidArrayItem { field_id: u16 },
}

/// Parsed packet with its unencrypted application payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TtlvPacket {
    pub packet_id: u16,
    pub command: u16,
    pub payload: Vec<u8>,
}

/// Parsed field value. Struct values carry the count of their immediate child fields.
#[derive(Debug, Clone, PartialEq)]
pub enum TtlvValue {
    Bool(bool),
    Number(f64),
    Bytes(Vec<u8>),
    Struct { count: usize },
}

/// Parsed TTLV field.
#[derive(Debug, Clone, PartialEq)]
pub struct TtlvField {
    pub id: u16,
    pub value: TtlvValue,
}

/// Encode an unsigned integer as a minimal big-endian byte sequence.
pub fn encode_varint(mut value: u64) -> Vec<u8> {
    if value == 0 {
        return vec![0];
    }
    let mut output = Vec::new();
    while value != 0 {
        output.push((value & 0xff) as u8);
        value >>= 8;
    }
    output.reverse();
    output
}

/// Build an unstuffed TTLV frame, matching `protocol._build_packet`.
pub fn build_packet(packet_id: u16, command: u16, payload: &[u8]) -> Result<Vec<u8>, TtlvError> {
    let inner_len = 4_usize
        .checked_add(payload.len())
        .ok_or(TtlvError::FrameTooLarge)?;
    let declared = inner_len + 1;
    if declared > u16::MAX as usize || declared < MIN_DECLARED_LENGTH {
        return Err(TtlvError::FrameTooLarge);
    }
    let mut inner = Vec::with_capacity(inner_len);
    inner.extend_from_slice(&packet_id.to_be_bytes());
    inner.extend_from_slice(&command.to_be_bytes());
    inner.extend_from_slice(payload);
    let checksum = checksum(&inner);

    let mut frame = Vec::with_capacity(inner_len + 5);
    frame.extend_from_slice(&MAGIC);
    frame.extend_from_slice(&(declared as u16).to_be_bytes());
    frame.push(checksum);
    frame.extend_from_slice(&inner);
    Ok(frame)
}

/// Build a byte-stuffed local TCP/BLE TTLV frame.
pub fn build_local_packet(
    packet_id: u16,
    command: u16,
    payload: &[u8],
) -> Result<Vec<u8>, TtlvError> {
    Ok(byte_stuff(&build_packet(packet_id, command, payload)?))
}

/// Build the standard status request (`cmd=0x0011`).
pub fn build_read_request(packet_id: u16) -> Result<Vec<u8>, TtlvError> {
    build_packet(packet_id, 0x0011, &[])
}

/// Build a one-property boolean write (`cmd=0x0013`, unstuffed).
pub fn build_write_bool(
    packet_id: u16,
    data_point_id: u16,
    value: bool,
) -> Result<Vec<u8>, TtlvError> {
    let tag = field_tag(data_point_id, u8::from(value))?;
    build_packet(packet_id, 0x0013, &encode_varint(tag as u64))
}

/// Build a one-property enum/integer write (`cmd=0x0013`, unstuffed).
pub fn build_write_enum(
    packet_id: u16,
    data_point_id: u16,
    value: u64,
) -> Result<Vec<u8>, TtlvError> {
    let tag = field_tag(data_point_id, 2)?;
    let mut payload = encode_varint(tag as u64);
    payload.extend_from_slice(&encode_varint(value));
    build_packet(packet_id, 0x0013, &payload)
}

/// Encode a byte string field using a fixed 16-bit tag and length.
pub fn encode_bytes_field(data_point_id: u16, data: &[u8]) -> Result<Vec<u8>, TtlvError> {
    if data.len() > u16::MAX as usize || data_point_id > 0x1fff {
        return Err(TtlvError::ValueOutOfRange);
    }
    let tag = field_tag(data_point_id, 3)?;
    let mut field = Vec::with_capacity(data.len() + 4);
    field.extend_from_slice(&tag.to_be_bytes());
    field.extend_from_slice(&(data.len() as u16).to_be_bytes());
    field.extend_from_slice(data);
    Ok(field)
}

/// Insert the escape byte required after AA followed by AA or 55.
pub fn byte_stuff(raw: &[u8]) -> Vec<u8> {
    if raw.len() <= 2 {
        return raw.to_vec();
    }
    let mut output = Vec::with_capacity(raw.len());
    output.extend_from_slice(&raw[..2]);
    for index in 2..raw.len() {
        output.push(raw[index]);
        if raw[index] == 0xaa
            && raw
                .get(index + 1)
                .is_some_and(|next| *next == 0xaa || *next == 0x55)
        {
            output.push(0x55);
        }
    }
    output
}

/// Remove AA/55 stuffing from one frame.
pub fn byte_unstuff(raw: &[u8]) -> Vec<u8> {
    if raw.len() <= 2 {
        return raw.to_vec();
    }
    let mut output = Vec::with_capacity(raw.len());
    output.extend_from_slice(&raw[..2]);
    let mut index = 2;
    while index < raw.len() {
        if raw[index] == 0xaa && raw.get(index + 1) == Some(&0x55) {
            output.push(0xaa);
            index += 2;
        } else {
            output.push(raw[index]);
            index += 1;
        }
    }
    output
}

/// Parse exactly one stuffed or unstuffed TTLV frame, validating size and checksum.
pub fn parse_packet(raw: &[u8]) -> Result<TtlvPacket, TtlvError> {
    let unstuffed = byte_unstuff(raw);
    if unstuffed.len() > MAX_FRAME_SIZE {
        return Err(TtlvError::FrameTooLarge);
    }
    parse_unstuffed_packet(&unstuffed)
}

/// Parse one frame whose AA/55 byte stuffing has already been removed.
///
/// This is useful for transports that receive multiple frames in one stream:
/// they can unstuff the complete byte stream once, split by declared length,
/// and avoid unstuffing field bytes a second time.
pub fn parse_unstuffed_packet(raw: &[u8]) -> Result<TtlvPacket, TtlvError> {
    if raw.len() > MAX_FRAME_SIZE {
        return Err(TtlvError::FrameTooLarge);
    }
    if raw.len() < 4 {
        return Err(TtlvError::TruncatedFrame {
            expected: 4,
            actual: raw.len(),
        });
    }
    if raw[..2] != MAGIC {
        return Err(TtlvError::InvalidMagic);
    }
    let declared = u16::from_be_bytes([raw[2], raw[3]]) as usize;
    if declared < MIN_DECLARED_LENGTH {
        return Err(TtlvError::InvalidLength(declared));
    }
    let expected = 4 + declared;
    if expected > MAX_FRAME_SIZE {
        return Err(TtlvError::FrameTooLarge);
    }
    if raw.len() < expected {
        return Err(TtlvError::TruncatedFrame {
            expected,
            actual: raw.len(),
        });
    }
    if raw.len() != expected {
        return Err(TtlvError::LengthMismatch {
            declared: expected,
            actual: raw.len(),
        });
    }
    let expected_checksum = raw[4];
    let actual_checksum = checksum(&raw[5..]);
    if expected_checksum != actual_checksum {
        return Err(TtlvError::ChecksumMismatch {
            expected: expected_checksum,
            actual: actual_checksum,
        });
    }
    let packet_id = u16::from_be_bytes([raw[5], raw[6]]);
    let command = u16::from_be_bytes([raw[7], raw[8]]);
    Ok(TtlvPacket {
        packet_id,
        command,
        payload: raw[9..].to_vec(),
    })
}

/// Parse concatenated stuffed packets, ignoring bytes before the next AA AA magic.
pub fn parse_concatenated_frames(raw: &[u8]) -> Result<Vec<TtlvPacket>, TtlvError> {
    let mut packets = Vec::new();
    let mut cursor = 0;
    while cursor < raw.len() {
        let Some(start) = find_magic(raw, cursor) else {
            break;
        };
        let (packet, end) = parse_stream_frame(raw, start)?;
        packets.push(packet);
        cursor = end;
    }
    Ok(packets)
}

fn parse_stream_frame(raw: &[u8], start: usize) -> Result<(TtlvPacket, usize), TtlvError> {
    let mut frame = Vec::with_capacity(16);
    frame.extend_from_slice(&MAGIC);
    let mut cursor = start + 2;
    let mut expected_size = None;
    while cursor < raw.len() {
        if raw[cursor] == 0xaa && raw.get(cursor + 1) == Some(&0x55) {
            frame.push(0xaa);
            cursor += 2;
        } else {
            frame.push(raw[cursor]);
            cursor += 1;
        }
        if frame.len() == 4 {
            let declared = u16::from_be_bytes([frame[2], frame[3]]) as usize;
            if declared < MIN_DECLARED_LENGTH {
                return Err(TtlvError::InvalidLength(declared));
            }
            let size = 4 + declared;
            if size > MAX_FRAME_SIZE {
                return Err(TtlvError::FrameTooLarge);
            }
            expected_size = Some(size);
        }
        if expected_size == Some(frame.len()) {
            return Ok((parse_unstuffed_packet(&frame)?, cursor));
        }
        if expected_size.is_some_and(|size| frame.len() > size) {
            return Err(TtlvError::LengthMismatch {
                declared: expected_size.unwrap_or_default(),
                actual: frame.len(),
            });
        }
    }
    Err(TtlvError::TruncatedFrame {
        expected: expected_size.unwrap_or(4),
        actual: frame.len(),
    })
}

fn find_magic(raw: &[u8], start: usize) -> Option<usize> {
    raw.get(start..)?
        .windows(2)
        .position(|window| window == MAGIC)
        .map(|offset| start + offset)
}

/// Parse the flat TTLV field stream from a decrypted payload.
pub fn parse_fields(payload: &[u8]) -> Result<Vec<TtlvField>, TtlvError> {
    let mut fields = Vec::new();
    let mut offset = 0;
    while offset < payload.len() {
        if fields.len() >= MAX_FIELDS {
            return Err(TtlvError::TooManyFields);
        }
        if payload.len() - offset < 2 {
            return Err(TtlvError::TruncatedField { offset });
        }
        let tag = u16::from_be_bytes([payload[offset], payload[offset + 1]]);
        let id = (tag >> 3) & 0x1fff;
        let kind = (tag & 0x07) as u8;
        offset += 2;
        let value = match kind {
            0 => TtlvValue::Bool(false),
            1 => TtlvValue::Bool(true),
            2 => {
                if offset >= payload.len() {
                    return Err(TtlvError::TruncatedField { offset });
                }
                let meta = payload[offset];
                offset += 1;
                let negative = meta & 0x80 != 0;
                let decimals = ((meta >> 3) & 0x0f) as i32;
                let count = ((meta & 0x07) + 1) as usize;
                if payload.len() - offset < count {
                    return Err(TtlvError::TruncatedField { offset });
                }
                let mut number = 0_u64;
                for byte in &payload[offset..offset + count] {
                    number = number.wrapping_shl(8) | u64::from(*byte);
                }
                offset += count;
                let sign = if negative { -1.0 } else { 1.0 };
                TtlvValue::Number(sign * number as f64 / 10_f64.powi(decimals))
            }
            3 | 5 => {
                if payload.len() - offset < 2 {
                    return Err(TtlvError::TruncatedField { offset });
                }
                let length = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                offset += 2;
                if payload.len() - offset < length {
                    return Err(TtlvError::TruncatedField { offset });
                }
                let bytes = payload[offset..offset + length].to_vec();
                offset += length;
                TtlvValue::Bytes(bytes)
            }
            4 => {
                if payload.len() - offset < 2 {
                    return Err(TtlvError::TruncatedField { offset });
                }
                let count = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                offset += 2;
                TtlvValue::Struct { count }
            }
            other => return Err(TtlvError::UnknownFieldType(other)),
        };
        fields.push(TtlvField { id, value });
    }
    Ok(fields)
}

/// Translate parsed fields to the nested property map shared with cloud telemetry.
///
/// Unknown top-level and nested IDs are retained under `field_<id>` keys. The
/// optional control map overrides built-in top-level IDs and maps ID to TSL code.
pub fn fields_to_map(
    fields: &[TtlvField],
    controls: Option<&HashMap<u16, String>>,
) -> Result<Map<String, Value>, TtlvError> {
    if fields.len() > MAX_FIELDS {
        return Err(TtlvError::TooManyFields);
    }
    let mut cursor = 0;
    parse_scope(fields, &mut cursor, None, controls, None)
}

fn parse_scope(
    fields: &[TtlvField],
    cursor: &mut usize,
    parent: Option<&str>,
    controls: Option<&HashMap<u16, String>>,
    child_count: Option<(u16, usize)>,
) -> Result<Map<String, Value>, TtlvError> {
    let mut output = Map::new();
    let mut remaining = child_count.map(|(_, count)| count);
    loop {
        if remaining == Some(0) {
            break;
        }
        if *cursor >= fields.len() {
            if let Some((field_id, count)) = child_count {
                return Err(TtlvError::InvalidStructCount { field_id, count });
            }
            break;
        }
        let field = &fields[*cursor];
        *cursor += 1;
        if let Some(count) = remaining.as_mut() {
            *count -= 1;
        }
        let code = field_code(field.id, parent, controls);
        let value = match &field.value {
            TtlvValue::Bool(value) => Value::Bool(*value),
            TtlvValue::Number(value) => number_value(*value),
            TtlvValue::Bytes(value) => Value::String(bytes_text(value)),
            TtlvValue::Struct { count } => {
                if parent.is_none() && code == "charging_pack_data_jdb" {
                    Value::Array(parse_struct_array(
                        fields, cursor, *count, field.id, controls,
                    )?)
                } else {
                    Value::Object(parse_scope(
                        fields,
                        cursor,
                        Some(&code),
                        controls,
                        Some((field.id, *count)),
                    )?)
                }
            }
        };
        output.insert(code, value);
    }
    Ok(output)
}

fn parse_struct_array(
    fields: &[TtlvField],
    cursor: &mut usize,
    count: usize,
    parent_id: u16,
    controls: Option<&HashMap<u16, String>>,
) -> Result<Vec<Value>, TtlvError> {
    let mut items = Vec::with_capacity(count);
    for _ in 0..count {
        let Some(TtlvField {
            id: item_id,
            value: TtlvValue::Struct { count: item_count },
        }) = fields.get(*cursor)
        else {
            if *cursor >= fields.len() {
                return Err(TtlvError::InvalidStructCount {
                    field_id: parent_id,
                    count,
                });
            }
            return Err(TtlvError::InvalidArrayItem {
                field_id: parent_id,
            });
        };
        let item_id = *item_id;
        let item_count = *item_count;
        *cursor += 1;
        items.push(Value::Object(parse_scope(
            fields,
            cursor,
            Some("charging_pack_data_jdb"),
            controls,
            Some((item_id, item_count)),
        )?));
    }
    Ok(items)
}

fn field_code(id: u16, parent: Option<&str>, controls: Option<&HashMap<u16, String>>) -> String {
    if let Some(parent) = parent {
        return struct_code(parent, id).unwrap_or_else(|| format!("field_{id}"));
    }
    controls
        .and_then(|map| map.get(&id).cloned())
        .or_else(|| {
            TSL_TOP
                .iter()
                .find_map(|(known, code)| (*known == id).then(|| (*code).to_owned()))
        })
        .unwrap_or_else(|| format!("field_{id}"))
}

fn struct_code(parent: &str, id: u16) -> Option<String> {
    let code = match (parent, id) {
        ("host_packet_data_jdb", 1) => "host_packet_electric_percentage",
        ("host_packet_data_jdb", 2) => "host_packet_voltage",
        ("host_packet_data_jdb", 3) => "host_packet_current",
        ("host_packet_data_jdb", 4) => "host_packet_temp",
        ("host_packet_data_jdb", 5) => "host_packet_status",
        ("ac_data_output_hm", 1) => "ac_output_hz",
        ("ac_data_output_hm", 2) => "ac_output_voltage",
        ("ac_data_output_hm", 3) => "ac_output_pf",
        ("ac_data_output_hm", 4) => "ac_output_power",
        ("dc_data_output_hm", 1) => "dc_output_power",
        ("ac_data_input_hm", 1) => "ac_power",
        ("dc_data_input_hm", 1) => "dc_input_power",
        ("charging_pack_data_jdb", 1) => "charging_pack_num",
        ("charging_pack_data_jdb", 2) => "charging_pack_battery",
        ("charging_pack_data_jdb", 3) => "charging_pack_voltage",
        ("charging_pack_data_jdb", 4) => "charging_pack_current",
        ("charging_pack_data_jdb", 5) => "charging_pack_temp",
        ("charging_pack_data_jdb", 6) => "charging_pack_status",
        _ => return None,
    };
    Some(code.to_owned())
}

fn number_value(value: f64) -> Value {
    if value.fract() == 0.0 && value >= i64::MIN as f64 && value <= i64::MAX as f64 {
        Value::Number(Number::from(value as i64))
    } else {
        Number::from_f64(value)
            .map(Value::Number)
            .unwrap_or(Value::Null)
    }
}

fn bytes_text(value: &[u8]) -> String {
    std::str::from_utf8(value)
        .map(str::to_owned)
        .unwrap_or_else(|_| hex::encode(value))
}

fn field_tag(id: u16, kind: u8) -> Result<u16, TtlvError> {
    if id > 0x1fff || kind > 7 {
        return Err(TtlvError::ValueOutOfRange);
    }
    Ok((id << 3) | u16::from(kind))
}

fn checksum(data: &[u8]) -> u8 {
    data.iter().fold(0_u8, |sum, byte| sum.wrapping_add(*byte))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{
        MAX_FRAME_SIZE, TtlvError, TtlvField, TtlvValue, build_local_packet, build_packet,
        build_read_request, build_write_bool, build_write_enum, byte_stuff, byte_unstuff,
        encode_bytes_field, encode_varint, fields_to_map, parse_concatenated_frames, parse_fields,
        parse_packet,
    };

    fn number_field(id: u16, meta: u8, bytes: &[u8]) -> Vec<u8> {
        let mut result = (((id << 3) | 2).to_be_bytes()).to_vec();
        result.push(meta);
        result.extend_from_slice(bytes);
        result
    }

    fn struct_field(id: u16, count: u16) -> Vec<u8> {
        let mut result = (((id << 3) | 4).to_be_bytes()).to_vec();
        result.extend_from_slice(&count.to_be_bytes());
        result
    }

    #[test]
    fn varint_matches_upstream_big_endian_vectors() {
        for (value, expected) in [
            (0, vec![0]),
            (1, vec![1]),
            (127, vec![127]),
            (128, vec![128]),
            (255, vec![255]),
            (256, vec![1, 0]),
            (0xabcd, vec![0xab, 0xcd]),
            (0xff00ff, vec![0xff, 0, 0xff]),
        ] {
            assert_eq!(encode_varint(value), expected);
        }
    }

    #[test]
    fn read_bool_and_enum_requests_match_upstream_wire_vectors() {
        assert_eq!(build_read_request(1).unwrap(), bytes("aaaa00051200010011"));
        assert_eq!(
            build_write_bool(1, 40, true).unwrap(),
            bytes("aaaa000756000100130141")
        );
        assert_eq!(
            build_write_bool(1, 40, false).unwrap(),
            bytes("aaaa000755000100130140")
        );
        assert_eq!(
            build_write_enum(1, 45, 3).unwrap(),
            bytes("aaaa00088200010013016a03")
        );
    }

    #[test]
    fn packet_builder_and_parser_round_trip_exact_golden_bytes() {
        let frame = build_packet(1, 0x0011, &[]).unwrap();
        assert_eq!(frame, bytes("aaaa00051200010011"));
        let packet = parse_packet(&frame).unwrap();
        assert_eq!(packet.packet_id, 1);
        assert_eq!(packet.command, 0x0011);
        assert!(packet.payload.is_empty());

        let payload = [0xaa, 0xaa, 0xaa, 0x55];
        let local = build_local_packet(0x1234, 0x0013, &payload).unwrap();
        let parsed = parse_packet(&local).unwrap();
        assert_eq!(parsed.packet_id, 0x1234);
        assert_eq!(parsed.command, 0x0013);
        assert_eq!(parsed.payload, payload);
    }

    #[test]
    fn byte_stuffing_matches_upstream_and_is_reversible() {
        let raw = bytes("aaaaaaaaaa55");
        let stuffed = bytes("aaaaaa55aa55aa5555");
        assert_eq!(byte_stuff(&raw), stuffed);
        assert_eq!(byte_unstuff(&stuffed), raw);
        assert_eq!(byte_unstuff(&byte_stuff(&raw)), raw);
    }

    #[test]
    fn bytes_fields_have_exact_tag_length_and_binary_data() {
        assert_eq!(
            encode_bytes_field(0x123, &[0, 0xaa, 0xff]).unwrap(),
            bytes("091b000300aaff")
        );
    }

    #[test]
    fn parser_decodes_bool_scaled_signed_bytes_and_struct_fields() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&8_u16.to_be_bytes()); // id=1, false
        payload.extend_from_slice(&17_u16.to_be_bytes()); // id=2, true
        payload.extend_from_slice(&number_field(3, 0x11, &[0x30, 0x39])); // 123.45
        payload.extend_from_slice(&number_field(4, 0x81, &[1, 2])); // -258
        payload.extend_from_slice(&bytes("002b000200ff"));
        payload.extend_from_slice(&bytes("00350002c3a9"));
        payload.extend_from_slice(&struct_field(7, 2));
        assert_eq!(
            parse_fields(&payload).unwrap(),
            vec![
                TtlvField {
                    id: 1,
                    value: TtlvValue::Bool(false)
                },
                TtlvField {
                    id: 2,
                    value: TtlvValue::Bool(true)
                },
                TtlvField {
                    id: 3,
                    value: TtlvValue::Number(123.45)
                },
                TtlvField {
                    id: 4,
                    value: TtlvValue::Number(-258.0)
                },
                TtlvField {
                    id: 5,
                    value: TtlvValue::Bytes(vec![0, 0xff])
                },
                TtlvField {
                    id: 6,
                    value: TtlvValue::Bytes(vec![0xc3, 0xa9])
                },
                TtlvField {
                    id: 7,
                    value: TtlvValue::Struct { count: 2 }
                },
            ]
        );
    }

    #[test]
    fn parser_rejects_truncated_fields_and_unknown_types_safely() {
        for payload in [
            bytes("00"),
            bytes("000a"),
            bytes("000a01ff"),
            bytes("000b00"),
            bytes("000c00"),
        ] {
            assert!(matches!(
                parse_fields(&payload),
                Err(TtlvError::TruncatedField { .. })
            ));
        }
        assert!(matches!(
            parse_fields(&bytes("000b0004dead")),
            Err(TtlvError::TruncatedField { .. })
        ));
        assert_eq!(
            parse_fields(&bytes("000e")).unwrap_err(),
            TtlvError::UnknownFieldType(6)
        );
    }

    #[test]
    fn malformed_packets_are_rejected_for_magic_length_checksum_and_size() {
        assert_eq!(
            parse_packet(&bytes("0000000000")).unwrap_err(),
            TtlvError::InvalidMagic
        );
        assert!(matches!(
            parse_packet(&bytes("aaaa000512")),
            Err(TtlvError::TruncatedFrame { .. })
        ));
        assert!(matches!(
            parse_packet(&bytes("aaaa0004")),
            Err(TtlvError::InvalidLength(4))
        ));

        let mut corrupt = build_packet(1, 0x0011, &[]).unwrap();
        corrupt[4] ^= 0xff;
        assert!(matches!(
            parse_packet(&corrupt),
            Err(TtlvError::ChecksumMismatch { .. })
        ));

        let mut too_long = bytes("aaaaffff");
        too_long.extend(std::iter::repeat_n(0, MAX_FRAME_SIZE));
        assert_eq!(
            parse_packet(&too_long).unwrap_err(),
            TtlvError::FrameTooLarge
        );

        for len in 0..build_packet(7, 0x0014, b"response").unwrap().len() {
            let valid = build_packet(7, 0x0014, b"response").unwrap();
            assert!(parse_packet(&valid[..len]).is_err(), "prefix length {len}");
        }
        assert_eq!(
            build_packet(1, 0x0013, &vec![0; u16::MAX as usize - 4]).unwrap_err(),
            TtlvError::FrameTooLarge
        );
    }

    #[test]
    fn concatenated_ble_frames_parse_independently_and_skip_leading_noise() {
        let first = build_local_packet(7, 0x7035, b"first").unwrap();
        let second = build_local_packet(8, 0x0014, b"second").unwrap();
        let mut stream = b"noise".to_vec();
        stream.extend_from_slice(&first);
        stream.extend_from_slice(&second);
        let parsed = parse_concatenated_frames(&stream).unwrap();
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].payload, b"first");
        assert_eq!(parsed[1].payload, b"second");

        let mut truncated_stream = first;
        truncated_stream.extend_from_slice(&second[..5]);
        assert!(matches!(
            parse_concatenated_frames(&truncated_stream),
            Err(TtlvError::TruncatedFrame { .. })
        ));
    }

    #[test]
    fn telemetry_mapping_handles_dynamic_ids_structs_arrays_and_unknown_ids() {
        let fields = vec![
            TtlvField {
                id: 999,
                value: TtlvValue::Number(7.0),
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Number(25.0),
            },
            TtlvField {
                id: 998,
                value: TtlvValue::Bool(true),
            },
        ];
        let controls = HashMap::from([
            (999, "custom_limit".to_owned()),
            (1, "renamed_battery".to_owned()),
        ]);
        let mapped = fields_to_map(&fields, Some(&controls)).unwrap();
        assert_eq!(mapped["custom_limit"], 7);
        assert_eq!(mapped["renamed_battery"], 25);
        assert_eq!(mapped["field_998"], true);

        let host = vec![
            TtlvField {
                id: 35,
                value: TtlvValue::Struct { count: 6 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Number(81.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Number(51.2),
            },
            TtlvField {
                id: 3,
                value: TtlvValue::Number(-4.5),
            },
            TtlvField {
                id: 4,
                value: TtlvValue::Number(23.0),
            },
            TtlvField {
                id: 5,
                value: TtlvValue::Number(3.0),
            },
            TtlvField {
                id: 99,
                value: TtlvValue::Bool(true),
            },
        ];
        let mapped = fields_to_map(&host, None).unwrap();
        assert_eq!(mapped["host_packet_data_jdb"]["host_packet_voltage"], 51.2);
        assert_eq!(mapped["host_packet_data_jdb"]["field_99"], true);

        let packs = vec![
            TtlvField {
                id: 36,
                value: TtlvValue::Struct { count: 2 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Struct { count: 2 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Number(1.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Number(76.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Struct { count: 2 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Number(2.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Number(64.0),
            },
        ];
        let mapped = fields_to_map(&packs, None).unwrap();
        assert_eq!(mapped["charging_pack_data_jdb"][0]["charging_pack_num"], 1);
        assert_eq!(
            mapped["charging_pack_data_jdb"][1]["charging_pack_battery"],
            64
        );
    }

    #[test]
    fn struct_counts_cannot_escape_parent_scope() {
        let fields = vec![TtlvField {
            id: 35,
            value: TtlvValue::Struct { count: 2 },
        }];
        assert!(matches!(
            fields_to_map(&fields, None),
            Err(TtlvError::InvalidStructCount { field_id: 35, .. })
        ));
    }

    fn bytes(hex_value: &str) -> Vec<u8> {
        hex::decode(hex_value).unwrap()
    }
}
