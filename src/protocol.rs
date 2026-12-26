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
const MAX_STRUCT_DEPTH: usize = 16;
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
    #[error("TTLV integer cannot be represented by the JSON number backend")]
    IntegerOutOfRange,
    #[error(
        "TTLV numeric field requires a magnitude of at most eight bytes and a scale from 0 to 15"
    )]
    NumericFieldOutOfRange,
    #[error("TTLV field count exceeds maximum {MAX_FIELDS}")]
    TooManyFields,
    #[error("truncated TTLV field at payload offset {offset}")]
    TruncatedField { offset: usize },
    #[error("unsupported TTLV field type {0}")]
    UnknownFieldType(u8),
    #[error("TTLV struct at field {field_id} declares {count} children beyond its parent")]
    InvalidStructCount { field_id: u16, count: usize },
    #[error("TTLV struct at field {field_id} exceeds maximum nesting depth {MAX_STRUCT_DEPTH}")]
    StructDepthExceeded { field_id: u16 },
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
    /// Exact signed value for a TTLV number with no decimal scale.
    ///
    /// `i128` covers the full wire magnitude of an eight-byte unsigned value
    /// and its signed counterpart without converting through floating point.
    Integer(i128),
    /// Scaled TTLV number, represented as binary floating point like upstream.
    Number(f64),
    Bytes(Vec<u8>),
    Struct {
        count: usize,
    },
}

/// Parsed TTLV field.
#[derive(Debug, Clone, PartialEq)]
pub struct TtlvField {
    pub id: u16,
    pub value: TtlvValue,
}

/// Find the last matching root-level field without confusing a nested struct
/// child with a top-level datapoint that happens to use the same numeric ID.
/// The parser stores fields as a flat stream, so this walks each struct's
/// declared immediate-child counts while keeping the enclosing scope stack.
pub(crate) fn find_top_level_field(fields: &[TtlvField], id: u16) -> Option<&TtlvField> {
    let mut remaining_children = Vec::<usize>::new();
    let mut matched = None;
    for field in fields {
        while remaining_children.last() == Some(&0) {
            remaining_children.pop();
        }
        let is_top_level = remaining_children.is_empty();
        if is_top_level && field.id == id {
            matched = Some(field);
        }
        if let Some(remaining) = remaining_children.last_mut() {
            *remaining = remaining.checked_sub(1)?;
        }
        if let TtlvValue::Struct { count } = &field.value {
            if *count > 0 {
                remaining_children.push(*count);
            }
        }
    }
    while remaining_children.last() == Some(&0) {
        remaining_children.pop();
    }
    remaining_children.is_empty().then_some(matched).flatten()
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

/// Encode a signed local TTLV number using a fixed tag and a scale byte.
/// `value` is the unscaled integer. Scale 2 encodes 125 as 1.25.
pub fn encode_local_number_field(
    data_point_id: u16,
    value: i128,
    decimals: u8,
) -> Result<Vec<u8>, TtlvError> {
    let tag = field_tag(data_point_id, 2)?;
    let magnitude =
        u64::try_from(value.unsigned_abs()).map_err(|_| TtlvError::NumericFieldOutOfRange)?;
    if decimals > 15 {
        return Err(TtlvError::NumericFieldOutOfRange);
    }
    let bytes = magnitude.to_be_bytes();
    let start = bytes.iter().position(|byte| *byte != 0).unwrap_or(7);
    let meta = (u8::from(value < 0) << 7) | (decimals << 3) | (7 - start as u8);
    let mut field = Vec::with_capacity(3 + bytes.len() - start);
    field.extend_from_slice(&tag.to_be_bytes());
    field.push(meta);
    field.extend_from_slice(&bytes[start..]);
    Ok(field)
}

/// Classify a plaintext local write result. Field 1 is the sole numeric
/// result code. Zero confirms the write and a nonzero code rejects it.
pub(crate) fn local_write_result(payload: &[u8]) -> Option<bool> {
    if payload.len() != 4 + usize::from(*payload.get(2)? & 0x07) {
        return None;
    }
    match parse_fields(payload).ok()?.as_slice() {
        [
            TtlvField {
                id: 1,
                value: TtlvValue::Integer(code),
            },
        ] => Some(*code == 0),
        [
            TtlvField {
                id: 1,
                value: TtlvValue::Number(code),
            },
        ] => Some(*code == 0.0),
        _ => None,
    }
}

/// Decode a write result with the current local session when the response
/// contains encrypted blocks. A complete plaintext result is at most 11 bytes.
pub(crate) fn decode_local_write_result(
    payload: &[u8],
    decrypt: impl FnOnce(&[u8]) -> crate::Result<Vec<u8>>,
) -> Option<bool> {
    if !payload.is_empty() && payload.len() % 16 == 0 {
        local_write_result(&decrypt(payload).ok()?)
    } else {
        local_write_result(payload)
    }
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

/// Parse one stuffed or unstuffed TTLV frame for callers without a known encoding.
///
/// The stuffed interpretation is preferred when both validate. Call
/// [`parse_stuffed_packet`] for local wire bytes and [`parse_unstuffed_packet`]
/// for cloud builder output or an already-decoded frame.
pub fn parse_packet(raw: &[u8]) -> Result<TtlvPacket, TtlvError> {
    parse_stuffed_packet(raw)
        .or_else(|stuffed_error| parse_unstuffed_packet(raw).map_err(|_| stuffed_error))
}

/// Parse exactly one local AA/55-stuffed TTLV frame.
///
/// This applies unstuffing once, then validates the exact decoded length
/// and checksum. Input from [`build_packet`] needs the unstuffed parser.
pub fn parse_stuffed_packet(raw: &[u8]) -> Result<TtlvPacket, TtlvError> {
    if raw.len() > MAX_FRAME_SIZE * 2 - 2 {
        return Err(TtlvError::FrameTooLarge);
    }
    parse_unstuffed_packet(&byte_unstuff(raw))
}

/// Parse exactly one unstuffed frame, as produced by [`build_packet`].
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
        let (packet, end) = parse_stuffed_frame_at(raw, start)?;
        packets.push(packet);
        cursor = end;
    }
    Ok(packets)
}

/// Parse one stuffed frame starting at its raw `AA AA` magic and return the
/// first byte after that frame. The initial magic is not subject to stuffing;
/// unstuffing starts immediately after it, so callers can safely scan a
/// concatenated or noisy wire stream before decoding each candidate.
pub(crate) fn parse_stuffed_frame_at(
    raw: &[u8],
    start: usize,
) -> Result<(TtlvPacket, usize), TtlvError> {
    if raw.get(start..start + 2) != Some(&MAGIC) {
        return Err(TtlvError::InvalidMagic);
    }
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
                if decimals == 0 {
                    let integer = i128::from(number);
                    TtlvValue::Integer(if negative { -integer } else { integer })
                } else {
                    // Parsing the exact decimal value performs one correctly
                    // rounded conversion, matching Python's int / (10**n).
                    // Casting `number` first can round twice for 64-bit values.
                    let scaled = format!("{number}e-{decimals}")
                        .parse::<f64>()
                        .expect("a scaled eight-byte TTLV integer is finite decimal text");
                    TtlvValue::Number(if negative && number != 0 {
                        -scaled
                    } else {
                        scaled
                    })
                }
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
/// Nesting is limited to 16 containers below the root, counting a charging-pack
/// array and each pack object as separate containers.
/// Byte fields become strings at every depth. Valid UTF-8 is decoded as
/// text, and other bytes use lowercase hex. Use [`parse_fields`] and
/// [`TtlvValue::Bytes`] to retain the exact bytes.
pub fn fields_to_map(
    fields: &[TtlvField],
    controls: Option<&HashMap<u16, String>>,
) -> Result<Map<String, Value>, TtlvError> {
    if fields.len() > MAX_FIELDS {
        return Err(TtlvError::TooManyFields);
    }
    let mut cursor = 0;
    parse_scope(fields, &mut cursor, None, controls, None, 0)
}

fn child_struct_depth(parent_depth: usize, field_id: u16) -> Result<usize, TtlvError> {
    if parent_depth >= MAX_STRUCT_DEPTH {
        return Err(TtlvError::StructDepthExceeded { field_id });
    }
    Ok(parent_depth + 1)
}

fn parse_scope(
    fields: &[TtlvField],
    cursor: &mut usize,
    parent: Option<&str>,
    controls: Option<&HashMap<u16, String>>,
    child_count: Option<(u16, usize)>,
    depth: usize,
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
        let pack_parent = parent.is_none() && code == "charging_pack_data_jdb";
        let value = match &field.value {
            TtlvValue::Struct { count } => {
                let child_depth = child_struct_depth(depth, field.id)?;
                if pack_parent {
                    parse_charging_pack_struct(
                        fields,
                        cursor,
                        *count,
                        field.id,
                        controls,
                        child_depth,
                    )?
                } else {
                    Value::Object(parse_scope(
                        fields,
                        cursor,
                        Some(&code),
                        controls,
                        Some((field.id, *count)),
                        child_depth,
                    )?)
                }
            }
            _ => scalar_field_value(field)?,
        };
        match value {
            Value::Array(mut incoming) if pack_parent => {
                if let Some(Value::Array(existing)) = output.get_mut(&code) {
                    existing.append(&mut incoming);
                } else {
                    output.insert(code, Value::Array(incoming));
                }
            }
            // A flat pack occurrence does not erase nested packs already
            // collected from an earlier packet in this status response.
            Value::Object(_) if pack_parent && output.get(&code).is_some_and(Value::is_array) => {}
            value => {
                output.insert(code, value);
            }
        }
    }
    Ok(output)
}

fn parse_charging_pack_struct(
    fields: &[TtlvField],
    cursor: &mut usize,
    count: usize,
    parent_id: u16,
    controls: Option<&HashMap<u16, String>>,
    depth: usize,
) -> Result<Value, TtlvError> {
    let mut items = Vec::new();
    let mut flat = Map::new();
    for _ in 0..count {
        let field = fields.get(*cursor).ok_or(TtlvError::InvalidStructCount {
            field_id: parent_id,
            count,
        })?;
        *cursor += 1;
        if let TtlvValue::Struct { count: item_count } = &field.value {
            let item_depth = child_struct_depth(depth, field.id)?;
            items.push(Value::Object(parse_scope(
                fields,
                cursor,
                Some("charging_pack_data_jdb"),
                controls,
                Some((field.id, *item_count)),
                item_depth,
            )?));
        } else {
            let code = field_code(field.id, Some("charging_pack_data_jdb"), controls);
            flat.insert(code, scalar_field_value(field)?);
        }
    }
    if items.is_empty() {
        Ok(Value::Object(flat))
    } else {
        Ok(Value::Array(items))
    }
}

fn scalar_field_value(field: &TtlvField) -> Result<Value, TtlvError> {
    let value = match &field.value {
        TtlvValue::Bool(value) => Value::Bool(*value),
        TtlvValue::Integer(value) => {
            Value::Number(Number::from_i128(*value).ok_or(TtlvError::IntegerOutOfRange)?)
        }
        TtlvValue::Number(value) => number_value(*value),
        TtlvValue::Bytes(value) => Value::String(bytes_text(value)),
        TtlvValue::Struct { .. } => {
            return Err(TtlvError::InvalidArrayItem { field_id: field.id });
        }
    };
    Ok(value)
}

fn field_code(id: u16, parent: Option<&str>, controls: Option<&HashMap<u16, String>>) -> String {
    if let Some(parent) = parent {
        return struct_code(parent, id).unwrap_or_else(|| format!("field_{id}"));
    }
    if let Some(controls) = controls {
        if let Some(code) = controls.get(&id) {
            return code.clone();
        }
        if let Some((_, static_code)) = TSL_TOP.iter().find(|(known, _)| *known == id) {
            // A selected TSL or explicit override may move a known property to
            // another datapoint ID. Do not map the old built-in ID back to the
            // same code: local control verification must observe the selected
            // write ID instead of accepting stale state from the old ID.
            if controls.values().any(|code| code == static_code) {
                return format!("field_{id}");
            }
            return (*static_code).to_owned();
        }
        return format!("field_{id}");
    }
    TSL_TOP
        .iter()
        .find_map(|(known, code)| (*known == id).then(|| (*code).to_owned()))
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
        ("charging_pack_data_jdb", 2) => "charging_pack_status",
        ("charging_pack_data_jdb", 3) => "charging_pack_voltage",
        ("charging_pack_data_jdb", 4) => "charging_pack_current",
        ("charging_pack_data_jdb", 5) => "charging_pack_temp",
        ("charging_pack_data_jdb", 6) => "charging_pack_battery",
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

    use serde_json::{Map, Value};

    use super::{
        MAX_FRAME_SIZE, MAX_STRUCT_DEPTH, TtlvError, TtlvField, TtlvValue, build_local_packet,
        build_packet, build_read_request, build_write_bool, build_write_enum, byte_stuff,
        byte_unstuff, encode_bytes_field, encode_varint, fields_to_map, find_top_level_field,
        parse_concatenated_frames, parse_fields, parse_packet, parse_stuffed_packet,
        parse_unstuffed_packet,
    };

    fn number_field(id: u16, meta: u8, bytes: &[u8]) -> Vec<u8> {
        let mut result = (((id << 3) | 2).to_be_bytes()).to_vec();
        result.push(meta);
        result.extend_from_slice(bytes);
        result
    }

    #[test]
    fn local_number_field_matches_upstream_bounds_and_wire_vectors() {
        for (value, expected) in [
            (0, &[0x00, 0x00][..]),
            (3, &[0x00, 0x03]),
            (25, &[0x00, 0x19]),
            (255, &[0x00, 0xff]),
            (256, &[0x01, 0x01, 0x00]),
            (0xabcd, &[0x01, 0xab, 0xcd]),
            (-5, &[0x80, 0x05]),
            (
                i128::from(u64::MAX),
                &[0x07, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff],
            ),
        ] {
            let payload = super::encode_local_number_field(51, value, 0).unwrap();
            assert_eq!(&payload[..2], &[0x01, 0x9a]);
            assert_eq!(&payload[2..], expected);
            assert_eq!(
                parse_fields(&payload).unwrap(),
                [TtlvField {
                    id: 51,
                    value: TtlvValue::Integer(value)
                }]
            );
        }
        let payload = super::encode_local_number_field(2, 528, 1).unwrap();
        assert_eq!(payload, [0x00, 0x12, 0x09, 0x02, 0x10]);
        assert_eq!(
            parse_fields(&payload).unwrap()[0].value,
            TtlvValue::Number(52.8)
        );
        assert!(super::encode_local_number_field(2, 1, 16).is_err());
        assert!(super::encode_local_number_field(2, 1 << 64, 0).is_err());
        assert!(super::encode_local_number_field(2, i128::MIN, 0).is_err());
        assert!(super::encode_local_number_field(8192, 1, 0).is_err());
    }

    #[test]
    fn local_write_result_requires_one_complete_numeric_code_field() {
        for success in [
            &[0x00, 0x0a, 0x00, 0x00][..],
            &[0x00, 0x0a, 0x01, 0x00, 0x00],
        ] {
            assert_eq!(super::local_write_result(success), Some(true));
        }
        assert_eq!(
            super::local_write_result(&[0x00, 0x0a, 0x00, 0x01]),
            Some(false)
        );
        for malformed in [
            &[][..],
            &[0x00, 0x12, 0x00, 0x00],
            &[0x00, 0x08],
            &[0x00, 0x0a, 0x00],
            &[0x00, 0x0a, 0x00, 0x00, 0xff],
            &[0x00, 0x0a, 0x00, 0x00, 0x00, 0x12, 0x00, 0x00],
        ] {
            assert_eq!(super::local_write_result(malformed), None);
        }
    }

    #[test]
    fn local_write_result_uses_session_decoder_only_for_encrypted_blocks() {
        let plain = [0x00, 0x0a, 0x00, 0x00];
        assert_eq!(
            super::decode_local_write_result(&plain, |_| panic!(
                "plaintext must not enter the decoder"
            )),
            Some(true)
        );
        assert_eq!(
            super::decode_local_write_result(&[0; 16], |_| Ok(vec![0x00, 0x0a, 0x00, 0x01])),
            Some(false)
        );
        assert_eq!(
            super::decode_local_write_result(&[0; 16], |_| Err(crate::PecronError::Crypto)),
            None
        );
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
    fn packet_writers_cover_upstream_roundtrip_matrix_and_boundaries() {
        for packet_id in [1, 2, 100, 0xfffe] {
            let packet = parse_unstuffed_packet(&build_read_request(packet_id).unwrap()).unwrap();
            assert_eq!(packet.packet_id, packet_id);
            assert_eq!(packet.command, 0x0011);
            assert!(packet.payload.is_empty());
        }

        for (packet_id, data_point_id, value) in [
            (1, 27, true),
            (1, 27, false),
            (42, 38, true),
            (100, 40, false),
            (0xabcd, 91, true),
        ] {
            let packet =
                parse_unstuffed_packet(&build_write_bool(packet_id, data_point_id, value).unwrap())
                    .unwrap();
            assert_eq!(packet.packet_id, packet_id);
            assert_eq!(packet.command, 0x0013);
            let tag_bytes = encode_varint(((data_point_id << 3) | u16::from(value)) as u64);
            assert_eq!(packet.payload, tag_bytes);
            let tag = packet
                .payload
                .iter()
                .fold(0_u64, |tag, byte| (tag << 8) | u64::from(*byte));
            assert_eq!(tag >> 3, u64::from(data_point_id));
            assert_eq!(tag & 0x07, u64::from(value));
        }

        for (packet_id, data_point_id, value) in [
            (1, 45, 0),
            (1, 45, 3),
            (1, 50, 100),
            (42, 91, 0xabcd),
            (1, 50, 0xabcd),
            (1, 40, 5),
        ] {
            let packet =
                parse_unstuffed_packet(&build_write_enum(packet_id, data_point_id, value).unwrap())
                    .unwrap();
            assert_eq!(packet.packet_id, packet_id);
            assert_eq!(packet.command, 0x0013);
            let tag_bytes = encode_varint(((data_point_id << 3) | 2) as u64);
            assert_eq!(
                packet.payload,
                [tag_bytes.as_slice(), encode_varint(value).as_slice()].concat()
            );
            let (tag, encoded_value) = packet.payload.split_at(tag_bytes.len());
            assert_eq!(
                tag.iter()
                    .fold(0_u64, |tag, byte| (tag << 8) | u64::from(*byte))
                    >> 3,
                u64::from(data_point_id)
            );
            assert_eq!(
                tag.iter()
                    .fold(0_u64, |tag, byte| (tag << 8) | u64::from(*byte))
                    & 0x07,
                2
            );
            assert_eq!(
                encoded_value
                    .iter()
                    .fold(0_u64, |value, byte| (value << 8) | u64::from(*byte)),
                value
            );
        }

        let varint_lengths: Vec<_> = (0..=32)
            .step_by(4)
            .map(|power| encode_varint(1_u64 << power).len())
            .collect();
        assert!(varint_lengths.windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(encode_varint(0), [0]);
        assert_eq!(encode_varint(0xabcd), [0xab, 0xcd]);

        for (data_point_id, value, expected_payload) in [
            (45, 0, &[0x01, 0x6a, 0x00][..]),
            (50, 0xabcd, &[0x01, 0x92, 0xab, 0xcd][..]),
            (40, 5, &[0x01, 0x42, 0x05][..]),
        ] {
            let packet =
                parse_unstuffed_packet(&build_write_enum(1, data_point_id, value).unwrap())
                    .unwrap();
            assert_eq!(packet.payload.as_slice(), expected_payload);
        }

        let max_id_bool =
            parse_unstuffed_packet(&build_write_bool(1, 0x1fff, true).unwrap()).unwrap();
        assert_eq!(
            max_id_bool.payload,
            encode_varint(((0x1fff_u16 << 3) | 1) as u64)
        );
        let max_id_and_value =
            parse_unstuffed_packet(&build_write_enum(1, 0x1fff, u64::MAX).unwrap()).unwrap();
        let tag = encode_varint(((0x1fff_u16 << 3) | 2) as u64);
        assert_eq!(&max_id_and_value.payload[..tag.len()], tag.as_slice());
        assert_eq!(
            &max_id_and_value.payload[tag.len()..],
            u64::MAX.to_be_bytes()
        );
        assert_eq!(
            build_write_bool(1, 0x2000, true).unwrap_err(),
            TtlvError::ValueOutOfRange
        );
        assert_eq!(
            build_write_enum(1, 0x2000, 1).unwrap_err(),
            TtlvError::ValueOutOfRange
        );
    }

    #[test]
    fn cloud_bool_writer_keeps_minimal_tag_width_for_low_datapoint_ids() {
        let packet = build_write_bool(1, 31, true).unwrap();
        assert_eq!(packet, build_packet(1, 0x0013, &[0xf9]).unwrap());
    }

    #[test]
    fn packet_builder_and_parser_round_trip_exact_golden_bytes() {
        let frame = build_packet(1, 0x0011, &[]).unwrap();
        assert_eq!(frame, bytes("aaaa00051200010011"));
        let packet = parse_unstuffed_packet(&frame).unwrap();
        assert_eq!(packet.packet_id, 1);
        assert_eq!(packet.command, 0x0011);
        assert!(packet.payload.is_empty());

        let payload = [0xaa, 0xaa, 0xaa, 0x55];
        let local = build_local_packet(0x1234, 0x0013, &payload).unwrap();
        let parsed = parse_stuffed_packet(&local).unwrap();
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
                    value: TtlvValue::Integer(-258)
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
    fn unscaled_integer_fields_preserve_full_u64_precision() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&number_field(
            1,
            0x07,
            &9_007_199_254_740_993_u64.to_be_bytes(),
        ));
        payload.extend_from_slice(&number_field(2, 0x07, &u64::MAX.to_be_bytes()));
        payload.extend_from_slice(&number_field(3, 0x87, &u64::MAX.to_be_bytes()));
        payload.extend_from_slice(&number_field(4, 0x11, &[0x30, 0x39])); // 123.45

        let fields = parse_fields(&payload).unwrap();
        assert_eq!(fields[0].value, TtlvValue::Integer(9_007_199_254_740_993));
        assert_eq!(fields[1].value, TtlvValue::Integer(i128::from(u64::MAX)));
        assert_eq!(fields[2].value, TtlvValue::Integer(-i128::from(u64::MAX)));
        assert_eq!(fields[3].value, TtlvValue::Number(123.45));

        let mapped = fields_to_map(&fields, None).unwrap();
        assert_eq!(
            mapped["battery_percentage"]
                .as_number()
                .and_then(|n| n.as_i128()),
            Some(9_007_199_254_740_993)
        );
        assert_eq!(mapped["remain_time"].as_u64(), Some(u64::MAX));
        assert_eq!(
            mapped["remain_charging_time"]
                .as_number()
                .and_then(|n| n.as_i128()),
            Some(-i128::from(u64::MAX))
        );
        assert_eq!(mapped["total_input_power"].as_f64(), Some(123.45));

        assert_eq!(
            serde_json::to_string(&mapped["battery_percentage"]).unwrap(),
            "9007199254740993"
        );
        assert_eq!(
            serde_json::to_string(&mapped["remain_time"]).unwrap(),
            u64::MAX.to_string()
        );
        assert_eq!(
            serde_json::to_string(&mapped["remain_charging_time"]).unwrap(),
            format!("-{}", u64::MAX)
        );
    }

    #[test]
    fn scaled_numbers_match_python_integer_division_rounding() {
        let magnitude = 9_007_199_254_740_993_u64;
        let mut payload = number_field(1, 0x17, &magnitude.to_be_bytes()); // +n / 100
        payload.extend_from_slice(&number_field(2, 0x97, &magnitude.to_be_bytes())); // -n / 100
        payload.extend_from_slice(&number_field(3, 0x90, &[0])); // signed integer zero / 100

        let fields = parse_fields(&payload).unwrap();
        let expected = 90_071_992_547_409.94_f64;
        assert_eq!(fields[0].value, TtlvValue::Number(expected));
        assert_eq!(fields[1].value, TtlvValue::Number(-expected));
        match &fields[2].value {
            TtlvValue::Number(value) => assert_eq!(value.to_bits(), 0.0_f64.to_bits()),
            other => panic!("expected scaled numeric zero, got {other:?}"),
        }

        let mapped = fields_to_map(&fields, None).unwrap();
        assert_eq!(
            mapped["battery_percentage"].as_f64().unwrap().to_bits(),
            expected.to_bits()
        );
        assert_eq!(
            mapped["remain_time"].as_f64().unwrap().to_bits(),
            (-expected).to_bits()
        );
        assert_eq!(
            serde_json::to_string(&mapped["battery_percentage"]).unwrap(),
            "90071992547409.94"
        );
        assert_eq!(
            serde_json::to_string(&mapped["remain_time"]).unwrap(),
            "-90071992547409.94"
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
            parse_unstuffed_packet(&bytes("0000000000")).unwrap_err(),
            TtlvError::InvalidMagic
        );
        assert!(matches!(
            parse_unstuffed_packet(&bytes("aaaa000512")),
            Err(TtlvError::TruncatedFrame { .. })
        ));
        assert!(matches!(
            parse_unstuffed_packet(&bytes("aaaa0004")),
            Err(TtlvError::InvalidLength(4))
        ));

        let mut corrupt = build_packet(1, 0x0011, &[]).unwrap();
        corrupt[4] ^= 0xff;
        assert!(matches!(
            parse_unstuffed_packet(&corrupt),
            Err(TtlvError::ChecksumMismatch { .. })
        ));

        let mut too_long = bytes("aaaaffff");
        too_long.extend(std::iter::repeat_n(0, MAX_FRAME_SIZE));
        assert_eq!(
            parse_unstuffed_packet(&too_long).unwrap_err(),
            TtlvError::FrameTooLarge
        );

        for len in 0..build_packet(7, 0x0014, b"response").unwrap().len() {
            let valid = build_packet(7, 0x0014, b"response").unwrap();
            assert!(
                parse_unstuffed_packet(&valid[..len]).is_err(),
                "prefix length {len}"
            );
        }
        assert_eq!(
            build_packet(1, 0x0013, &vec![0; u16::MAX as usize - 4]).unwrap_err(),
            TtlvError::FrameTooLarge
        );
    }

    #[test]
    fn ttlv_frame_representation_preserves_literal_escape_pairs() {
        assert_eq!(
            build_local_packet(1, 0x0011, &[]).unwrap(),
            bytes("aaaa00051200010011")
        );
        assert_eq!(
            encode_bytes_field(0x123, &[0, 0xaa, 0xff]).unwrap(),
            bytes("091b000300aaff")
        );
        let upstream_payload = bytes("aaaaaa55");
        let upstream_unstuffed = bytes("aaaa0009ac12340013aaaaaa55");
        let upstream_stuffed = bytes("aaaa0009ac12340013aa55aa55aa5555");
        assert_eq!(
            build_packet(0x1234, 0x0013, &upstream_payload).unwrap(),
            upstream_unstuffed
        );
        assert_eq!(
            build_local_packet(0x1234, 0x0013, &upstream_payload).unwrap(),
            upstream_stuffed
        );
        assert_eq!(byte_unstuff(&upstream_stuffed), upstream_unstuffed);

        let payload = bytes("031b0003aa55ff");
        let unstuffed = bytes("aaaa000c32aa550014031b0003aa55ff");
        let stuffed = bytes("aaaa000c32aa55550014031b0003aa5555ff");
        assert_eq!(build_packet(0xaa55, 0x0014, &payload).unwrap(), unstuffed);
        assert_eq!(
            build_local_packet(0xaa55, 0x0014, &payload).unwrap(),
            stuffed
        );

        let cloud = parse_unstuffed_packet(&unstuffed).unwrap();
        let local = parse_stuffed_packet(&stuffed).unwrap();
        assert_eq!(cloud, local);
        assert_eq!(cloud.packet_id, 0xaa55);
        assert_eq!(cloud.command, 0x0014);
        assert_eq!(cloud.payload, payload);
        assert_eq!(
            parse_fields(&cloud.payload).unwrap()[0],
            TtlvField {
                id: 99,
                value: TtlvValue::Bytes(vec![0xaa, 0x55, 0xff])
            }
        );
        assert_eq!(parse_packet(&unstuffed).unwrap(), cloud);
        assert_eq!(parse_packet(&stuffed).unwrap(), local);
        assert!(parse_stuffed_packet(&unstuffed).is_err());
        assert!(parse_unstuffed_packet(&stuffed).is_err());
    }

    #[test]
    fn ttlv_frame_representation_rejects_corrupt_or_non_exact_frames() {
        let valid = build_packet(0xaa55, 0x0014, &bytes("aa5501")).unwrap();
        let mut bad_checksum = valid.clone();
        bad_checksum[4] ^= 1;
        let mut trailing = valid.clone();
        trailing.push(0);
        for malformed in [&bad_checksum[..], &trailing[..], &valid[..valid.len() - 1]] {
            let stuffed = byte_stuff(malformed);
            assert!(parse_unstuffed_packet(malformed).is_err());
            assert!(parse_stuffed_packet(&stuffed).is_err());
            assert!(parse_packet(malformed).is_err());
            assert!(parse_packet(&stuffed).is_err());
        }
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
    fn nested_ttlv_mapping_matches_upstream_host_and_pack_fixtures() {
        use serde_json::json;

        let host = parse_fields(&bytes(concat!(
            "011c0006",   // Host struct with six children
            "000a0051",   // Charge level 81
            "0012090200", // Voltage 51.2
            "001a882d",   // Current -4.5
            "00220017",   // Temperature 23
            "002a0003",   // Status 3
            "0319",       // Unknown bool 99
        )))
        .unwrap();
        assert_eq!(
            fields_to_map(&host, None).unwrap()["host_packet_data_jdb"],
            json!({
                "host_packet_electric_percentage": 81,
                "host_packet_voltage": 51.2,
                "host_packet_current": -4.5,
                "host_packet_temp": 23,
                "host_packet_status": 3,
                "field_99": true,
            })
        );

        let packs = parse_fields(&bytes(concat!(
            "01240002", // Charging-pack array with two items
            "000c0003",
            "000a0001",
            "0032004c",
            "001a0901e6",
            "00140003",
            "000a0002",
            "00120003",
            "031b00020102",
        )))
        .unwrap();
        assert_eq!(
            packs[8],
            TtlvField {
                id: 99,
                value: TtlvValue::Bytes(vec![0x01, 0x02])
            }
        );
        assert_eq!(
            fields_to_map(&packs, None).unwrap()["charging_pack_data_jdb"],
            json!([
                {
                    "charging_pack_num": 1,
                    "charging_pack_battery": 76,
                    "charging_pack_voltage": 48.6,
                },
                {
                    "charging_pack_num": 2,
                    "charging_pack_status": 3,
                    "field_99": "\x01\x02",
                },
            ])
        );
    }

    #[test]
    fn nested_ttlv_mapping_preserves_utf8_or_hex_in_pack_and_ordinary_struct() {
        use serde_json::json;

        let fields = parse_fields(&bytes(concat!(
            "01240001",
            "000c0002",
            "031b0002c3a9",
            "03230002ff00",
            "011c0002",
            "031b0002c3a9",
            "03230002ff00",
        )))
        .unwrap();
        for (index, bytes) in [
            (2, [0xc3, 0xa9]),
            (3, [0xff, 0]),
            (5, [0xc3, 0xa9]),
            (6, [0xff, 0]),
        ] {
            assert_eq!(fields[index].value, TtlvValue::Bytes(bytes.to_vec()));
        }
        let mapped = fields_to_map(&fields, None).unwrap();
        let expected = json!({"field_99": "é", "field_100": "ff00"});
        assert_eq!(mapped["charging_pack_data_jdb"][0], expected);
        assert_eq!(mapped["host_packet_data_jdb"], expected);
    }

    #[test]
    fn telemetry_mapping_handles_dynamic_ids_structs_charging_packs_and_unknown_ids() {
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
                value: TtlvValue::Struct { count: 5 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Number(1.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Number(3.0),
            },
            TtlvField {
                id: 6,
                value: TtlvValue::Number(76.0),
            },
            TtlvField {
                id: 3,
                value: TtlvValue::Number(48.6),
            },
            TtlvField {
                id: 99,
                value: TtlvValue::Number(123.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Struct { count: 3 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Number(2.0),
            },
            TtlvField {
                id: 2,
                value: TtlvValue::Number(4.0),
            },
            TtlvField {
                id: 6,
                value: TtlvValue::Number(64.0),
            },
        ];
        let mapped = fields_to_map(&packs, None).unwrap();
        assert_eq!(mapped["charging_pack_data_jdb"][0]["charging_pack_num"], 1);
        assert_eq!(
            mapped["charging_pack_data_jdb"][0]["charging_pack_status"],
            3
        );
        assert_eq!(
            mapped["charging_pack_data_jdb"][0]["charging_pack_battery"],
            76
        );
        assert_eq!(
            mapped["charging_pack_data_jdb"][0]["charging_pack_voltage"],
            48.6
        );
        assert_eq!(mapped["charging_pack_data_jdb"][0]["field_99"], 123);
        assert_eq!(
            mapped["charging_pack_data_jdb"][1]["charging_pack_status"],
            4
        );
        assert_eq!(
            mapped["charging_pack_data_jdb"][1]["charging_pack_battery"],
            64
        );
    }

    #[test]
    fn all_upstream_top_level_ids_translate_to_tsl_codes() {
        // Copy of pecron-monitor/protocol.py::TSL_TOP. Upstream tests cover
        // only samples of this catalog, so pin every ID/code pair here.
        const EXPECTED: &[(u16, &str)] = &[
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

        let fields: Vec<_> = EXPECTED
            .iter()
            .map(|(id, _)| TtlvField {
                id: *id,
                value: match id {
                    28..=31 | 35 | 36 => TtlvValue::Struct { count: 0 },
                    _ => TtlvValue::Integer(i128::from(*id)),
                },
            })
            .collect();
        let mapped = fields_to_map(&fields, None).unwrap();
        assert_eq!(mapped.len(), EXPECTED.len());
        for (id, code) in EXPECTED {
            match id {
                28..=31 | 35 | 36 => {
                    assert_eq!(mapped[*code], Value::Object(Map::new()), "ID {id}")
                }
                _ => assert_eq!(mapped[*code], Value::from(u64::from(*id)), "ID {id}"),
            }
        }

        // Upstream skips unknown top-level IDs; Rust deliberately retains
        // them for forward-compatible telemetry diagnostics.
        let unknown = fields_to_map(
            &[TtlvField {
                id: 4095,
                value: TtlvValue::Integer(12),
            }],
            None,
        )
        .unwrap();
        assert_eq!(unknown["field_4095"], 12);
    }

    #[test]
    fn byte_fields_map_utf8_and_binary_as_upstream() {
        let mut payload = encode_bytes_field(52, "用户手册".as_bytes()).unwrap();
        let binary_field_tag = ((100_u16 << 3) | 5).to_be_bytes();
        payload.extend_from_slice(&binary_field_tag);
        payload.extend_from_slice(&3_u16.to_be_bytes());
        payload.extend_from_slice(&[0xff, 0x00, 0xfe]);

        let fields = parse_fields(&payload).unwrap();
        let mapped = fields_to_map(&fields, None).unwrap();
        assert_eq!(mapped["device_manual"], "用户手册");
        assert_eq!(mapped["high_frequency_reporting"], "ff00fe");
    }

    #[test]
    fn repeated_pack_array_fields_append_in_wire_order() {
        let mut first_payload = number_field(1, 0x00, &[10]); // battery=10
        first_payload.extend_from_slice(&struct_field(36, 1)); // one array item
        first_payload.extend_from_slice(&struct_field(1, 3)); // pack 1, three fields
        first_payload.extend_from_slice(&number_field(1, 0x00, &[1])); // pack number
        first_payload.extend_from_slice(&number_field(2, 0x00, &[0])); // status
        first_payload.extend_from_slice(&number_field(6, 0x00, &[80])); // battery

        let mut second_payload = number_field(1, 0x00, &[20]); // last scalar wins
        second_payload.extend_from_slice(&struct_field(36, 1));
        second_payload.extend_from_slice(&struct_field(2, 3)); // pack 2
        second_payload.extend_from_slice(&number_field(1, 0x00, &[2]));
        second_payload.extend_from_slice(&number_field(2, 0x00, &[1]));
        second_payload.extend_from_slice(&number_field(6, 0x00, &[75]));

        // TCP and BLE aggregate parsed fields from successive status packets
        // before translating the complete stream, as their upstream paths do.
        let first_frame = build_local_packet(1, 0x0014, &first_payload).unwrap();
        let second_frame = build_local_packet(2, 0x0014, &second_payload).unwrap();
        let first_packet = parse_stuffed_packet(&first_frame).unwrap();
        let second_packet = parse_stuffed_packet(&second_frame).unwrap();
        let mut fields = parse_fields(&first_packet.payload).unwrap();
        fields.extend(parse_fields(&second_packet.payload).unwrap());

        let mapped = fields_to_map(&fields, None).unwrap();
        assert_eq!(mapped["battery_percentage"], 20);
        let packs = mapped["charging_pack_data_jdb"].as_array().unwrap();
        assert_eq!(packs.len(), 2);
        assert_eq!(packs[0]["charging_pack_num"], 1);
        assert_eq!(packs[0]["charging_pack_status"], 0);
        assert_eq!(packs[0]["charging_pack_battery"], 80);
        assert_eq!(packs[1]["charging_pack_num"], 2);
        assert_eq!(packs[1]["charging_pack_status"], 1);
        assert_eq!(packs[1]["charging_pack_battery"], 75);
    }

    #[test]
    fn local_ttlv_pack_struct_forms_allow_empty_flat_and_mixed_parents() {
        let empty = struct_field(36, 0);
        assert_eq!(
            fields_to_map(&parse_fields(&empty).unwrap(), None).unwrap()["charging_pack_data_jdb"],
            serde_json::json!({}),
        );

        let mut flat = struct_field(36, 1);
        flat.extend_from_slice(&number_field(6, 0, &[80]));
        flat.extend_from_slice(&number_field(1, 0, &[54]));
        let mapped = fields_to_map(&parse_fields(&flat).unwrap(), None).unwrap();
        assert_eq!(
            mapped["charging_pack_data_jdb"]["charging_pack_battery"],
            80
        );
        assert_eq!(mapped["battery_percentage"], 54);

        let mut mixed = struct_field(36, 3);
        mixed.extend_from_slice(&number_field(6, 0, &[60]));
        mixed.extend_from_slice(&struct_field(1, 1));
        mixed.extend_from_slice(&number_field(6, 0, &[76]));
        mixed.extend_from_slice(&number_field(2, 0, &[3]));
        mixed.extend_from_slice(&number_field(1, 0, &[65]));
        let mapped = fields_to_map(&parse_fields(&mixed).unwrap(), None).unwrap();
        assert_eq!(
            mapped["charging_pack_data_jdb"],
            serde_json::json!([{"charging_pack_battery": 76}])
        );
        assert_eq!(mapped["battery_percentage"], 65);
    }

    #[test]
    fn local_ttlv_pack_struct_forms_preserve_arrays_across_aggregated_status_packets() {
        let mut array = struct_field(36, 1);
        array.extend_from_slice(&struct_field(1, 1));
        array.extend_from_slice(&number_field(6, 0, &[76]));
        let mut flat = struct_field(36, 1);
        flat.extend_from_slice(&number_field(6, 0, &[60]));
        flat.extend_from_slice(&number_field(1, 0, &[54]));
        let empty = struct_field(36, 0);

        for payloads in [[&array, &flat, &empty], [&flat, &empty, &array]] {
            let mut fields = Vec::new();
            for (index, payload) in payloads.into_iter().enumerate() {
                let wire = build_local_packet(index as u16, 0x0014, payload).unwrap();
                let packet = parse_stuffed_packet(&wire).unwrap();
                fields.extend(parse_fields(&packet.payload).unwrap());
            }
            let mapped = fields_to_map(&fields, None).unwrap();
            assert_eq!(mapped["battery_percentage"], 54);
            let telemetry = crate::DeviceTelemetry::from_kv(&mapped);
            let packs = telemetry.sensor("charging_packs").unwrap();
            assert_eq!(*packs, serde_json::json!([{"charging_pack_battery": 76}]));
        }
    }

    #[test]
    fn local_ttlv_pack_struct_forms_reject_truncated_parent_and_item_counts() {
        let mut parent = struct_field(36, 2);
        parent.extend_from_slice(&number_field(6, 0, &[80]));
        let mut item = struct_field(36, 1);
        item.extend_from_slice(&struct_field(5, 2));
        item.extend_from_slice(&number_field(6, 0, &[80]));
        for (payload, field_id) in [(&parent, 36), (&item, 5)] {
            let fields = parse_fields(payload).unwrap();
            assert_eq!(
                fields_to_map(&fields, None).unwrap_err(),
                TtlvError::InvalidStructCount { field_id, count: 2 },
            );
        }
    }

    #[test]
    fn local_power_structs_match_upstream_tsl_struct_mapping() {
        // Source-derived from pecron-monitor/protocol.py::TSL_TOP and
        // TSL_STRUCT. Upstream has direct nested translation tests for host
        // packets and charging packs, but none for these AC/DC structs.
        let mut payload = Vec::new();

        payload.extend_from_slice(&struct_field(31, 5));
        payload.extend_from_slice(&number_field(1, 0x00, &[60])); // 60 Hz
        payload.extend_from_slice(&number_field(2, 0x00, &[120])); // 120 V
        payload.extend_from_slice(&number_field(3, 0x10, &[95])); // 0.95 PF
        payload.extend_from_slice(&number_field(4, 0x01, &750_u16.to_be_bytes())); // 750 W
        payload.extend_from_slice(&number_field(99, 0x00, &[9])); // unknown child

        payload.extend_from_slice(&struct_field(30, 1));
        payload.extend_from_slice(&number_field(1, 0x00, &[35])); // 35 W

        payload.extend_from_slice(&struct_field(29, 1));
        payload.extend_from_slice(&number_field(1, 0x01, &800_u16.to_be_bytes())); // 800 W

        payload.extend_from_slice(&struct_field(28, 1));
        payload.extend_from_slice(&number_field(1, 0x00, &[100])); // 100 W

        let raw_frame = build_packet(7, 0x0011, &payload).unwrap();
        let packet = parse_unstuffed_packet(&raw_frame).unwrap();
        assert_eq!(packet.packet_id, 7);
        assert_eq!(packet.command, 0x0011);
        assert_eq!(packet.payload, payload);

        let fields = parse_fields(&packet.payload).unwrap();
        assert_eq!(fields.len(), 12);
        let mapped = fields_to_map(&fields, None).unwrap();

        assert_eq!(mapped["ac_data_output_hm"]["ac_output_hz"], 60);
        assert_eq!(mapped["ac_data_output_hm"]["ac_output_voltage"], 120);
        assert_eq!(mapped["ac_data_output_hm"]["ac_output_pf"], 0.95);
        assert_eq!(mapped["ac_data_output_hm"]["ac_output_power"], 750);
        assert_eq!(mapped["ac_data_output_hm"]["field_99"], 9);
        assert_eq!(mapped["dc_data_output_hm"]["dc_output_power"], 35);
        assert_eq!(mapped["ac_data_input_hm"]["ac_power"], 800);
        assert_eq!(mapped["dc_data_input_hm"]["dc_input_power"], 100);
    }

    #[test]
    fn top_level_lookup_ignores_nested_duplicate_datapoint_ids() {
        let fields = vec![
            TtlvField {
                id: 1,
                value: TtlvValue::Bool(true),
            },
            TtlvField {
                id: 35,
                value: TtlvValue::Struct { count: 2 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Bool(false),
            },
            TtlvField {
                id: 36,
                value: TtlvValue::Struct { count: 1 },
            },
            TtlvField {
                id: 1,
                value: TtlvValue::Bool(false),
            },
        ];
        assert_eq!(find_top_level_field(&fields, 1), fields.first());
        assert!(find_top_level_field(&fields, 2).is_none());

        let malformed = [TtlvField {
            id: 35,
            value: TtlvValue::Struct { count: 2 },
        }];
        assert!(find_top_level_field(&malformed, 1).is_none());
    }

    #[test]
    fn selected_tsl_id_suppresses_the_reassigned_builtin_id_for_verification() {
        let controls = HashMap::from([(731, "ac_switch_hm".to_owned())]);
        let stale_only = [TtlvField {
            id: 40,
            value: TtlvValue::Bool(false),
        }];
        let stale = fields_to_map(&stale_only, Some(&controls)).unwrap();
        assert_eq!(stale["field_40"], false);
        assert!(!stale.contains_key("ac_switch_hm"));

        let both = [
            TtlvField {
                id: 40,
                value: TtlvValue::Bool(false),
            },
            TtlvField {
                id: 731,
                value: TtlvValue::Bool(true),
            },
        ];
        let mapped = fields_to_map(&both, Some(&controls)).unwrap();
        assert_eq!(mapped["field_40"], false);
        assert_eq!(mapped["ac_switch_hm"], true);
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

    const TEST_STRUCT_ID: u16 = 4000;

    fn nested_fields(container_count: usize) -> Vec<TtlvField> {
        (0..container_count)
            .map(|offset| TtlvField {
                id: TEST_STRUCT_ID + offset as u16,
                value: TtlvValue::Struct { count: 1 },
            })
            .chain([TtlvField {
                id: 99,
                value: TtlvValue::Integer(42),
            }])
            .collect()
    }

    #[test]
    fn ttlv_nesting_limit_bounds_ordinary_structs() {
        let mapped = fields_to_map(&nested_fields(MAX_STRUCT_DEPTH), None).unwrap();
        let mut current = &mapped[&format!("field_{TEST_STRUCT_ID}")];
        for offset in 1..MAX_STRUCT_DEPTH {
            current = &current[format!("field_{}", TEST_STRUCT_ID as usize + offset)];
        }
        assert_eq!(current["field_99"], 42);
        assert_eq!(
            fields_to_map(&nested_fields(MAX_STRUCT_DEPTH + 1), None).unwrap_err(),
            TtlvError::StructDepthExceeded {
                field_id: TEST_STRUCT_ID + MAX_STRUCT_DEPTH as u16,
            }
        );
    }

    #[test]
    fn ttlv_nesting_limit_counts_the_pack_array_and_item() {
        let pack_with_nested_fields = |count| {
            let mut fields = vec![
                TtlvField {
                    id: 36,
                    value: TtlvValue::Struct { count: 1 },
                },
                TtlvField {
                    id: 1,
                    value: TtlvValue::Struct { count: 1 },
                },
            ];
            fields.extend(nested_fields(count));
            fields
        };
        let allowed = MAX_STRUCT_DEPTH - 2;
        let mapped = fields_to_map(&pack_with_nested_fields(allowed), None).unwrap();
        let mut current = &mapped["charging_pack_data_jdb"][0];
        for offset in 0..allowed {
            current = &current[format!("field_{}", TEST_STRUCT_ID as usize + offset)];
        }
        assert_eq!(current["field_99"], 42);
        assert_eq!(
            fields_to_map(&pack_with_nested_fields(allowed + 1), None).unwrap_err(),
            TtlvError::StructDepthExceeded {
                field_id: TEST_STRUCT_ID + allowed as u16,
            }
        );
    }

    fn bytes(hex_value: &str) -> Vec<u8> {
        hex::decode(hex_value).unwrap()
    }
}
