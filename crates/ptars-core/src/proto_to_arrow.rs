use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::ArrayData;
use arrow::buffer::Buffer;
use arrow_array::builder::ArrayBuilder;
use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, LargeBinaryBuilder, LargeStringBuilder, PrimitiveBuilder,
    StringBuilder,
};
use arrow_array::types::{
    Date32Type, Float32Type, Float64Type, Int32Type, Int64Type, UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrowPrimitiveType, BinaryArray, BinaryArrayType, MapArray, RecordBatch, StructArray,
};
use arrow_schema::{DataType, Field, TimeUnit};
use chrono::Datelike;

use prost_reflect::{EnumDescriptor, FieldDescriptor, Kind, MessageDescriptor};

use crate::config::{ConfluentWirePolicy, EnumRepr, PtarsConfig};

// ---------------------------------------------------------------------------
// Wire format decoding primitives
// ---------------------------------------------------------------------------

#[allow(deprecated)]
fn decode_error(msg: &str) -> prost::DecodeError {
    prost::DecodeError::new(msg.to_string())
}

fn decode_varint(buf: &[u8]) -> Result<(u64, usize), prost::DecodeError> {
    let mut result: u64 = 0;
    let mut shift = 0u32;
    for (i, &byte) in buf.iter().enumerate() {
        result |= ((byte & 0x7F) as u64) << shift;
        if byte & 0x80 == 0 {
            return Ok((result, i + 1));
        }
        shift += 7;
        if shift >= 64 {
            return Err(decode_error("varint too large"));
        }
    }
    Err(decode_error("unexpected EOF in varint"))
}

fn decode_tag(buf: &[u8]) -> Result<(u32, u8, usize), prost::DecodeError> {
    let (key, n) = decode_varint(buf)?;
    let wire_type = (key & 0x07) as u8;
    let field_number = (key >> 3) as u32;
    if field_number == 0 {
        return Err(decode_error("invalid field number 0"));
    }
    Ok((field_number, wire_type, n))
}

fn skip_field(wire_type: u8, buf: &[u8]) -> Result<usize, prost::DecodeError> {
    match wire_type {
        0 => {
            let (_, n) = decode_varint(buf)?;
            Ok(n)
        }
        1 => {
            if buf.len() < 8 {
                return Err(decode_error("unexpected EOF"));
            }
            Ok(8)
        }
        2 => {
            let (len, n) = decode_varint(buf)?;
            let total = n + len as usize;
            if buf.len() < total {
                return Err(decode_error("unexpected EOF"));
            }
            Ok(total)
        }
        5 => {
            if buf.len() < 4 {
                return Err(decode_error("unexpected EOF"));
            }
            Ok(4)
        }
        3 => skip_group(buf),
        4 => Err(decode_error("unexpected end-group tag")),
        _ => Err(decode_error("unsupported wire type")),
    }
}

/// Skip a group (wire type 3) whose start tag has already been consumed: read fields until
/// the matching end-group tag (wire type 4), recursing into nested groups. Groups are legal
/// on the wire (proto2 `group`, or any proto2 producer) and an unknown one must be skipped
/// like any other unknown field instead of failing the record.
fn skip_group(buf: &[u8]) -> Result<usize, prost::DecodeError> {
    let mut pos = 0;
    loop {
        if pos >= buf.len() {
            return Err(decode_error("unexpected EOF inside group"));
        }
        let (_, wire_type, n) = decode_tag(&buf[pos..])?;
        pos += n;
        if wire_type == 4 {
            return Ok(pos);
        }
        pos += skip_field(wire_type, &buf[pos..])?;
    }
}

/// Read a length-delimited field, returning (data_slice, bytes_consumed).
fn read_length_delimited(buf: &[u8]) -> Result<(&[u8], usize), prost::DecodeError> {
    let (len, n) = decode_varint(buf)?;
    let len = len as usize;
    let total = n + len;
    if buf.len() < total {
        return Err(decode_error("unexpected EOF"));
    }
    Ok((&buf[n..total], total))
}

/// Strip the Confluent Schema Registry wire format prefix from a message.
fn strip_confluent_prefix(
    buf: &[u8],
    policy: ConfluentWirePolicy,
) -> Result<&[u8], prost::DecodeError> {
    match policy {
        ConfluentWirePolicy::Raw => Ok(buf),
        ConfluentWirePolicy::Standard => {
            if buf.len() < 5 {
                return Err(decode_error(
                    "message too short for Confluent wire format header",
                ));
            }
            Ok(&buf[5..])
        }
        ConfluentWirePolicy::Protobuf => {
            if buf.len() < 5 {
                return Err(decode_error(
                    "message too short for Confluent wire format header",
                ));
            }
            let remaining = &buf[5..];
            // Read varint-encoded count of message indexes
            let (count, mut offset) = decode_varint(remaining)?;
            // Skip `count` varints (the message indexes themselves)
            for _ in 0..count {
                let (_, n) = decode_varint(&remaining[offset..])?;
                offset += n;
            }
            Ok(&remaining[offset..])
        }
    }
}

#[inline]
fn decode_zigzag32(v: u64) -> i32 {
    let v = v as u32;
    ((v >> 1) as i32) ^ (-((v & 1) as i32))
}

#[inline]
fn decode_zigzag64(v: u64) -> i64 {
    ((v >> 1) as i64) ^ (-((v & 1) as i64))
}

/// Convert a `(seconds, nanos)` pair into a single `i64` in `unit`.
///
/// Saturates instead of panicking when the value does not fit. `google.protobuf.Timestamp`
/// spans years 0001..=9999 but Arrow `Timestamp(Nanosecond)` only 1677..=2262, and both ends
/// occur in real feeds: a far-future "never expires" sentinel (9999-12-31) and the far-past
/// null-date sentinel some producers emit (0001-01-01). The old `panic!("… overflow")` aborted
/// the decode of a whole batch over one such record. Clamping keeps the sentinel's ordering
/// (a clamped 9999-12-31 still sorts after every real timestamp), which a null would not.
fn convert_seconds_nanos_to_unit(seconds: i64, nanos: i32, unit: TimeUnit) -> i64 {
    let (mul, div): (i128, i128) = match unit {
        TimeUnit::Second => (1, 1_000_000_000),
        TimeUnit::Millisecond => (1_000, 1_000_000),
        TimeUnit::Microsecond => (1_000_000, 1_000),
        TimeUnit::Nanosecond => (1_000_000_000, 1),
    };
    let v = i128::from(seconds) * mul + i128::from(nanos) / div;
    v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

static CE_OFFSET: i32 = 719163;

/// `google.type.Date` → days since 1970-01-01 (Arrow `Date32`).
///
/// The type deliberately allows partial dates: year 0 means "no year", month 0 "no month and
/// day", day 0 "whole month". Unspecified month/day are normalised to 1, so "2026, month
/// unspecified" becomes 2026-01-01. A triple that still is not a calendar date (no year,
/// 2026-02-30, month 13) falls back to 0 — the epoch — where the all-zero date already went.
/// The previous `from_ymd_opt(...).unwrap()` panicked on every one of these and took the batch
/// down with it.
fn date_to_days_from_epoch(year: i32, month: i32, day: i32) -> i32 {
    if year == 0 {
        return 0;
    }
    let month = if month == 0 { 1 } else { month };
    let day = if day == 0 { 1 } else { day };
    match (u32::try_from(month), u32::try_from(day)) {
        (Ok(m), Ok(d)) => chrono::NaiveDate::from_ymd_opt(year, m, d)
            .map(|date| date.num_days_from_ce() - CE_OFFSET)
            .unwrap_or(0),
        _ => 0,
    }
}

/// Precomputed number → name table for one enum, built once when the field decoder is
/// constructed.
///
/// Looking the name up through `EnumDescriptor::get_value` and allocating a fresh `String` for
/// every decoded value was the hot path of string-represented enums on busy topics. The table
/// returns a borrowed `&str` for declared values; numbers outside the declared set — which
/// protobuf permits — are formatted on the fly, as before.
struct EnumNames {
    by_number: HashMap<i32, String>,
}

impl EnumNames {
    fn new(descriptor: &EnumDescriptor) -> Self {
        let by_number = descriptor
            .values()
            .map(|v| (v.number(), v.name().to_string()))
            .collect();
        Self { by_number }
    }

    fn name(&self, number: i32) -> Cow<'_, str> {
        match self.by_number.get(&number) {
            Some(name) => Cow::Borrowed(name.as_str()),
            None => Cow::Owned(number.to_string()),
        }
    }
}

// ---------------------------------------------------------------------------
// String/Binary builder inner enums
// ---------------------------------------------------------------------------

enum StringBuilderInner {
    Regular(StringBuilder),
    Large(LargeStringBuilder),
}

impl StringBuilderInner {
    fn new(use_large: bool) -> Self {
        if use_large {
            Self::Large(LargeStringBuilder::new())
        } else {
            Self::Regular(StringBuilder::new())
        }
    }
    fn append_value(&mut self, v: &str) {
        match self {
            Self::Regular(b) => b.append_value(v),
            Self::Large(b) => b.append_value(v),
        }
    }
    fn append_null(&mut self) {
        match self {
            Self::Regular(b) => b.append_null(),
            Self::Large(b) => b.append_null(),
        }
    }
    fn append_default(&mut self) {
        self.append_value("");
    }
    fn finish(&mut self) -> Arc<dyn Array> {
        match self {
            Self::Regular(b) => Arc::new(std::mem::take(b).finish()),
            Self::Large(b) => Arc::new(std::mem::take(b).finish()),
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Regular(b) => ArrayBuilder::len(b),
            Self::Large(b) => ArrayBuilder::len(b),
        }
    }
}

enum BinaryBuilderInner {
    Regular(BinaryBuilder),
    Large(LargeBinaryBuilder),
}

impl BinaryBuilderInner {
    fn new(use_large: bool) -> Self {
        if use_large {
            Self::Large(LargeBinaryBuilder::new())
        } else {
            Self::Regular(BinaryBuilder::new())
        }
    }
    fn append_value(&mut self, v: &[u8]) {
        match self {
            Self::Regular(b) => b.append_value(v),
            Self::Large(b) => b.append_value(v),
        }
    }
    fn append_null(&mut self) {
        match self {
            Self::Regular(b) => b.append_null(),
            Self::Large(b) => b.append_null(),
        }
    }
    fn append_default(&mut self) {
        self.append_value(b"");
    }
    fn finish(&mut self) -> Arc<dyn Array> {
        match self {
            Self::Regular(b) => Arc::new(std::mem::take(b).finish()),
            Self::Large(b) => Arc::new(std::mem::take(b).finish()),
        }
    }
    fn len(&self) -> usize {
        match self {
            Self::Regular(b) => ArrayBuilder::len(b),
            Self::Large(b) => ArrayBuilder::len(b),
        }
    }
}

// ---------------------------------------------------------------------------
// ListOffsets
// ---------------------------------------------------------------------------

enum ListOffsets {
    Regular(Vec<i32>),
    Large(Vec<i64>),
}

impl ListOffsets {
    fn new(use_large: bool) -> Self {
        if use_large {
            Self::Large(vec![0])
        } else {
            Self::Regular(vec![0])
        }
    }
    fn push(&mut self, value: usize) {
        match self {
            Self::Regular(v) => v.push(value as i32),
            Self::Large(v) => v.push(value as i64),
        }
    }
    fn finish(self, values: Arc<dyn Array>, name: &str, nullable: bool) -> Arc<dyn Array> {
        let field = Arc::new(Field::new(name, values.data_type().clone(), nullable));
        match self {
            Self::Regular(offsets) => {
                let buf = Buffer::from_vec(offsets);
                let data = ArrayData::builder(DataType::List(field))
                    .len(buf.len() / 4 - 1)
                    .add_buffer(buf)
                    .add_child_data(values.to_data())
                    .build()
                    .unwrap();
                Arc::new(arrow_array::ListArray::from(data))
            }
            Self::Large(offsets) => {
                let buf = Buffer::from_vec(offsets);
                let data = ArrayData::builder(DataType::LargeList(field))
                    .len(buf.len() / 8 - 1)
                    .add_buffer(buf)
                    .add_child_data(values.to_data())
                    .build()
                    .unwrap();
                Arc::new(arrow_array::LargeListArray::from(data))
            }
        }
    }
}

// ---------------------------------------------------------------------------
// RepeatedInner enum — repeated field value storage
// ---------------------------------------------------------------------------

enum RepeatedInner {
    Int32 {
        values_builder: PrimitiveBuilder<Int32Type>,
    },
    Int64 {
        values_builder: PrimitiveBuilder<Int64Type>,
    },
    UInt32 {
        values_builder: PrimitiveBuilder<UInt32Type>,
    },
    UInt64 {
        values_builder: PrimitiveBuilder<UInt64Type>,
    },
    Float {
        values_builder: PrimitiveBuilder<Float32Type>,
    },
    Double {
        values_builder: PrimitiveBuilder<Float64Type>,
    },
    Bool {
        values_builder: BooleanBuilder,
    },
    String {
        values_builder: StringBuilderInner,
    },
    Bytes {
        values_builder: BinaryBuilderInner,
    },
    Sint32 {
        values_builder: PrimitiveBuilder<Int32Type>,
    },
    Sint64 {
        values_builder: PrimitiveBuilder<Int64Type>,
    },
    Sfixed32 {
        values_builder: PrimitiveBuilder<Int32Type>,
    },
    Sfixed64 {
        values_builder: PrimitiveBuilder<Int64Type>,
    },
    Fixed32 {
        values_builder: PrimitiveBuilder<UInt32Type>,
    },
    Fixed64 {
        values_builder: PrimitiveBuilder<UInt64Type>,
    },
    EnumInt32 {
        values_builder: PrimitiveBuilder<Int32Type>,
    },
    EnumString {
        values_builder: StringBuilderInner,
        enum_names: EnumNames,
    },
    EnumBinary {
        values_builder: BinaryBuilderInner,
        enum_names: EnumNames,
    },
    Message {
        sub_decoder: MessageDecoder,
    },
    Timestamp {
        values_builder: PrimitiveBuilder<Int64Type>,
        unit: TimeUnit,
        tz: Option<Arc<str>>,
    },
    Duration {
        values_builder: PrimitiveBuilder<Int64Type>,
        unit: TimeUnit,
    },
    Date {
        values_builder: PrimitiveBuilder<Date32Type>,
    },
    TimeOfDay {
        values_builder: PrimitiveBuilder<Int64Type>,
        unit: TimeUnit,
    },
    WrapperDouble {
        values_builder: PrimitiveBuilder<Float64Type>,
    },
    WrapperFloat {
        values_builder: PrimitiveBuilder<Float32Type>,
    },
    WrapperInt64 {
        values_builder: PrimitiveBuilder<Int64Type>,
    },
    WrapperUInt64 {
        values_builder: PrimitiveBuilder<UInt64Type>,
    },
    WrapperInt32 {
        values_builder: PrimitiveBuilder<Int32Type>,
    },
    WrapperUInt32 {
        values_builder: PrimitiveBuilder<UInt32Type>,
    },
    WrapperBool {
        values_builder: BooleanBuilder,
    },
    WrapperString {
        values_builder: StringBuilderInner,
    },
    WrapperBytes {
        values_builder: BinaryBuilderInner,
    },
}

impl RepeatedInner {
    fn decode(&mut self, wire_type: u8, buf: &[u8]) -> Result<usize, prost::DecodeError> {
        match self {
            Self::Int32 { values_builder, .. } => {
                decode_repeated_varint(wire_type, buf, values_builder, |v| v as i32)
            }
            Self::Int64 { values_builder, .. } => {
                decode_repeated_varint(wire_type, buf, values_builder, |v| v as i64)
            }
            Self::UInt32 { values_builder, .. } => {
                decode_repeated_varint(wire_type, buf, values_builder, |v| v as u32)
            }
            Self::UInt64 { values_builder, .. } => {
                decode_repeated_varint(wire_type, buf, values_builder, |v| v)
            }
            Self::EnumInt32 { values_builder, .. } => {
                decode_repeated_varint(wire_type, buf, values_builder, |v| v as i32)
            }
            Self::Sint32 { values_builder, .. } => {
                decode_repeated_varint(wire_type, buf, values_builder, decode_zigzag32)
            }
            Self::Sint64 { values_builder, .. } => {
                decode_repeated_varint(wire_type, buf, values_builder, decode_zigzag64)
            }
            Self::Sfixed32 { values_builder, .. } => decode_repeated_fixed::<Int32Type, 4>(
                wire_type,
                5,
                buf,
                values_builder,
                i32::from_le_bytes,
            ),
            Self::Sfixed64 { values_builder, .. } => decode_repeated_fixed::<Int64Type, 8>(
                wire_type,
                1,
                buf,
                values_builder,
                i64::from_le_bytes,
            ),
            Self::Fixed32 { values_builder, .. } => decode_repeated_fixed::<UInt32Type, 4>(
                wire_type,
                5,
                buf,
                values_builder,
                u32::from_le_bytes,
            ),
            Self::Fixed64 { values_builder, .. } => decode_repeated_fixed::<UInt64Type, 8>(
                wire_type,
                1,
                buf,
                values_builder,
                u64::from_le_bytes,
            ),
            Self::Float { values_builder, .. } => decode_repeated_fixed::<Float32Type, 4>(
                wire_type,
                5,
                buf,
                values_builder,
                f32::from_le_bytes,
            ),
            Self::Double { values_builder, .. } => decode_repeated_fixed::<Float64Type, 8>(
                wire_type,
                1,
                buf,
                values_builder,
                f64::from_le_bytes,
            ),
            Self::Bool { values_builder, .. } => {
                if wire_type == 2 {
                    let (data, total) = read_length_delimited(buf)?;
                    let mut p = 0;
                    while p < data.len() {
                        let (v, n) = decode_varint(&data[p..])?;
                        values_builder.append_value(v != 0);
                        p += n;
                    }
                    Ok(total)
                } else if wire_type == 0 {
                    let (v, n) = decode_varint(buf)?;
                    values_builder.append_value(v != 0);
                    Ok(n)
                } else {
                    skip_field(wire_type, buf)
                }
            }
            Self::String { values_builder, .. } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let s = std::str::from_utf8(data).map_err(|_| decode_error("invalid UTF-8"))?;
                values_builder.append_value(s);
                Ok(total)
            }
            Self::Bytes { values_builder, .. } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                values_builder.append_value(data);
                Ok(total)
            }
            Self::EnumString {
                values_builder,
                enum_names,
                ..
            } => {
                if wire_type == 2 {
                    let (data, total) = read_length_delimited(buf)?;
                    let mut p = 0;
                    while p < data.len() {
                        let (v, n) = decode_varint(&data[p..])?;
                        values_builder.append_value(enum_names.name(v as i32).as_ref());
                        p += n;
                    }
                    Ok(total)
                } else if wire_type == 0 {
                    let (v, n) = decode_varint(buf)?;
                    values_builder.append_value(enum_names.name(v as i32).as_ref());
                    Ok(n)
                } else {
                    skip_field(wire_type, buf)
                }
            }
            Self::EnumBinary {
                values_builder,
                enum_names,
                ..
            } => {
                if wire_type == 2 {
                    let (data, total) = read_length_delimited(buf)?;
                    let mut p = 0;
                    while p < data.len() {
                        let (v, n) = decode_varint(&data[p..])?;
                        values_builder.append_value(enum_names.name(v as i32).as_bytes());
                        p += n;
                    }
                    Ok(total)
                } else if wire_type == 0 {
                    let (v, n) = decode_varint(buf)?;
                    values_builder.append_value(enum_names.name(v as i32).as_bytes());
                    Ok(n)
                } else {
                    skip_field(wire_type, buf)
                }
            }
            Self::Message { sub_decoder, .. } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                sub_decoder.decode_row(data)?;
                Ok(total)
            }
            Self::Timestamp {
                values_builder,
                unit,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 2)?;
                values_builder.append_value(convert_seconds_nanos_to_unit(
                    vals[0],
                    vals[1] as i32,
                    *unit,
                ));
                Ok(total)
            }
            Self::Duration {
                values_builder,
                unit,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 2)?;
                values_builder.append_value(convert_seconds_nanos_to_unit(
                    vals[0],
                    vals[1] as i32,
                    *unit,
                ));
                Ok(total)
            }
            Self::Date { values_builder, .. } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 3)?;
                let (y, m, d) = (vals[0] as i32, vals[1] as i32, vals[2] as i32);
                if y == 0 && m == 0 && d == 0 {
                    values_builder.append_value(0);
                } else {
                    values_builder.append_value(date_to_days_from_epoch(y, m, d));
                }
                Ok(total)
            }
            Self::TimeOfDay {
                values_builder,
                unit,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 4)?;
                let total_seconds = vals[0] * 3600 + vals[1] * 60 + vals[2];
                values_builder.append_value(convert_seconds_nanos_to_unit(
                    total_seconds,
                    vals[3] as i32,
                    *unit,
                ));
                Ok(total)
            }
            Self::WrapperDouble { values_builder, .. } => {
                decode_repeated_wrapper_fixed64(wire_type, buf, values_builder, f64::from_le_bytes)
            }
            Self::WrapperFloat { values_builder, .. } => {
                decode_repeated_wrapper_fixed32(wire_type, buf, values_builder, f32::from_le_bytes)
            }
            Self::WrapperInt64 { values_builder, .. } => {
                decode_repeated_wrapper_varint(wire_type, buf, values_builder, |v| v as i64)
            }
            Self::WrapperUInt64 { values_builder, .. } => {
                decode_repeated_wrapper_varint(wire_type, buf, values_builder, |v| v)
            }
            Self::WrapperInt32 { values_builder, .. } => {
                decode_repeated_wrapper_varint(wire_type, buf, values_builder, |v| v as i32)
            }
            Self::WrapperUInt32 { values_builder, .. } => {
                decode_repeated_wrapper_varint(wire_type, buf, values_builder, |v| v as u32)
            }
            Self::WrapperBool { values_builder, .. } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_varint(data)?;
                values_builder.append_value(v != 0);
                Ok(total)
            }
            Self::WrapperString { values_builder, .. } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, found) = decode_wrapper_string(data)?;
                if found {
                    values_builder.append_value(unsafe { std::str::from_utf8_unchecked(&v) });
                } else {
                    values_builder.append_value("");
                }
                Ok(total)
            }
            Self::WrapperBytes { values_builder, .. } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, found) = decode_wrapper_bytes(data)?;
                if found {
                    values_builder.append_value(&v);
                } else {
                    values_builder.append_value(b"");
                }
                Ok(total)
            }
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Int32 { values_builder, .. }
            | Self::Sint32 { values_builder, .. }
            | Self::Sfixed32 { values_builder, .. }
            | Self::EnumInt32 { values_builder, .. }
            | Self::WrapperInt32 { values_builder, .. } => values_builder.len(),
            Self::Int64 { values_builder, .. }
            | Self::Sint64 { values_builder, .. }
            | Self::Sfixed64 { values_builder, .. }
            | Self::Timestamp { values_builder, .. }
            | Self::Duration { values_builder, .. }
            | Self::WrapperInt64 { values_builder, .. }
            | Self::TimeOfDay { values_builder, .. } => values_builder.len(),
            Self::UInt32 { values_builder, .. }
            | Self::Fixed32 { values_builder, .. }
            | Self::WrapperUInt32 { values_builder, .. } => values_builder.len(),
            Self::UInt64 { values_builder, .. }
            | Self::Fixed64 { values_builder, .. }
            | Self::WrapperUInt64 { values_builder, .. } => values_builder.len(),
            Self::Float { values_builder, .. } | Self::WrapperFloat { values_builder, .. } => {
                values_builder.len()
            }
            Self::Double { values_builder, .. } | Self::WrapperDouble { values_builder, .. } => {
                values_builder.len()
            }
            Self::Bool { values_builder, .. } | Self::WrapperBool { values_builder, .. } => {
                values_builder.len()
            }
            Self::String { values_builder, .. }
            | Self::EnumString { values_builder, .. }
            | Self::WrapperString { values_builder, .. } => values_builder.len(),
            Self::Bytes { values_builder, .. }
            | Self::EnumBinary { values_builder, .. }
            | Self::WrapperBytes { values_builder, .. } => values_builder.len(),
            Self::Message { sub_decoder, .. } => sub_decoder.row_count(),
            Self::Date { values_builder, .. } => values_builder.len(),
        }
    }

    fn finish(&mut self) -> Arc<dyn Array> {
        match self {
            Self::Int32 { values_builder, .. }
            | Self::Sint32 { values_builder, .. }
            | Self::Sfixed32 { values_builder, .. }
            | Self::EnumInt32 { values_builder, .. }
            | Self::WrapperInt32 { values_builder, .. } => {
                Arc::new(std::mem::take(values_builder).finish())
            }
            Self::Int64 { values_builder, .. }
            | Self::Sint64 { values_builder, .. }
            | Self::Sfixed64 { values_builder, .. }
            | Self::WrapperInt64 { values_builder, .. } => {
                Arc::new(std::mem::take(values_builder).finish())
            }
            Self::UInt32 { values_builder, .. }
            | Self::Fixed32 { values_builder, .. }
            | Self::WrapperUInt32 { values_builder, .. } => {
                Arc::new(std::mem::take(values_builder).finish())
            }
            Self::UInt64 { values_builder, .. }
            | Self::Fixed64 { values_builder, .. }
            | Self::WrapperUInt64 { values_builder, .. } => {
                Arc::new(std::mem::take(values_builder).finish())
            }
            Self::Float { values_builder, .. } | Self::WrapperFloat { values_builder, .. } => {
                Arc::new(std::mem::take(values_builder).finish())
            }
            Self::Double { values_builder, .. } | Self::WrapperDouble { values_builder, .. } => {
                Arc::new(std::mem::take(values_builder).finish())
            }
            Self::Bool { values_builder, .. } | Self::WrapperBool { values_builder, .. } => {
                Arc::new(std::mem::take(values_builder).finish())
            }
            Self::String { values_builder, .. }
            | Self::EnumString { values_builder, .. }
            | Self::WrapperString { values_builder, .. } => values_builder.finish(),
            Self::Bytes { values_builder, .. }
            | Self::EnumBinary { values_builder, .. }
            | Self::WrapperBytes { values_builder, .. } => values_builder.finish(),
            Self::Message { sub_decoder, .. } => Arc::new(sub_decoder.build_struct_array(None)),
            Self::Timestamp {
                values_builder,
                unit,
                tz,
            } => finish_timestamp(values_builder, *unit, tz),
            Self::Duration {
                values_builder,
                unit,
            } => finish_duration(values_builder, *unit),
            Self::Date { values_builder, .. } => Arc::new(std::mem::take(values_builder).finish()),
            Self::TimeOfDay {
                values_builder,
                unit,
                ..
            } => finish_time_of_day(values_builder, *unit),
        }
    }
}

// ---------------------------------------------------------------------------
// FieldDecoder enum — all types
// ---------------------------------------------------------------------------

enum FieldDecoder {
    // --- Singular scalars (buffered) ---
    Int32 {
        value: i32,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Int32Type>,
    },
    Int64 {
        value: i64,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Int64Type>,
    },
    UInt32 {
        value: u32,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<UInt32Type>,
    },
    UInt64 {
        value: u64,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<UInt64Type>,
    },
    Sint32 {
        value: i32,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Int32Type>,
    },
    Sint64 {
        value: i64,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Int64Type>,
    },
    Sfixed32 {
        value: i32,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Int32Type>,
    },
    Sfixed64 {
        value: i64,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Int64Type>,
    },
    Fixed32 {
        value: u32,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<UInt32Type>,
    },
    Fixed64 {
        value: u64,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<UInt64Type>,
    },
    Float {
        value: f32,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Float32Type>,
    },
    Double {
        value: f64,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Float64Type>,
    },
    Bool {
        value: bool,
        has_value: bool,
        has_presence: bool,
        builder: BooleanBuilder,
    },
    String {
        value: Vec<u8>,
        has_value: bool,
        has_presence: bool,
        builder: StringBuilderInner,
    },
    Bytes {
        value: Vec<u8>,
        has_value: bool,
        has_presence: bool,
        builder: BinaryBuilderInner,
    },
    EnumInt32 {
        value: i32,
        has_value: bool,
        has_presence: bool,
        builder: PrimitiveBuilder<Int32Type>,
    },
    EnumString {
        value: i32,
        has_value: bool,
        has_presence: bool,
        builder: StringBuilderInner,
        enum_names: EnumNames,
    },
    EnumBinary {
        value: i32,
        has_value: bool,
        has_presence: bool,
        builder: BinaryBuilderInner,
        enum_names: EnumNames,
    },

    // --- Well-known types (singular, buffered) ---
    Timestamp {
        seconds: i64,
        nanos: i32,
        has_value: bool,
        builder: PrimitiveBuilder<Int64Type>,
        unit: TimeUnit,
        tz: Option<Arc<str>>,
    },
    Duration {
        seconds: i64,
        nanos: i32,
        has_value: bool,
        builder: PrimitiveBuilder<Int64Type>,
        unit: TimeUnit,
    },
    Date {
        year: i32,
        month: i32,
        day: i32,
        has_value: bool,
        builder: PrimitiveBuilder<Date32Type>,
    },
    TimeOfDay {
        hours: i32,
        minutes: i32,
        seconds_val: i32,
        nanos: i32,
        has_value: bool,
        builder: PrimitiveBuilder<Int64Type>,
        unit: TimeUnit,
    },

    // --- Wrapper types (singular) ---
    WrapperDouble {
        value: f64,
        has_value: bool,
        builder: PrimitiveBuilder<Float64Type>,
    },
    WrapperFloat {
        value: f32,
        has_value: bool,
        builder: PrimitiveBuilder<Float32Type>,
    },
    WrapperInt64 {
        value: i64,
        has_value: bool,
        builder: PrimitiveBuilder<Int64Type>,
    },
    WrapperUInt64 {
        value: u64,
        has_value: bool,
        builder: PrimitiveBuilder<UInt64Type>,
    },
    WrapperInt32 {
        value: i32,
        has_value: bool,
        builder: PrimitiveBuilder<Int32Type>,
    },
    WrapperUInt32 {
        value: u32,
        has_value: bool,
        builder: PrimitiveBuilder<UInt32Type>,
    },
    WrapperBool {
        value: bool,
        has_value: bool,
        builder: BooleanBuilder,
    },
    WrapperString {
        value: Vec<u8>,
        has_value: bool,
        builder: StringBuilderInner,
    },
    WrapperBytes {
        value: Vec<u8>,
        has_value: bool,
        builder: BinaryBuilderInner,
    },

    // --- Nested message ---
    Message {
        sub_decoder: MessageDecoder,
        has_value: bool,
        is_valid: BooleanBuilder,
    },

    // --- Repeated fields (all collapsed into one variant) ---
    Repeated {
        inner: RepeatedInner,
        offsets: ListOffsets,
        list_name: Arc<str>,
        list_nullable: bool,
    },

    // --- Map fields ---
    Map {
        key_decoder: Box<FieldDecoder>,
        value_decoder: Box<FieldDecoder>,
        offsets: Vec<i32>,
        map_value_name: Arc<str>,
        map_value_nullable: bool,
    },
}

// ---------------------------------------------------------------------------
// Helpers for decoding wire values inline
// ---------------------------------------------------------------------------

/// Decode fields of a well-known submessage with up to 4 int fields.
/// Returns (field1, field2, field3, field4) initialized to 0, scanning for field numbers 1..=max_field.
fn decode_wkt_submessage(buf: &[u8], max_field: u32) -> Result<[i64; 4], prost::DecodeError> {
    let mut vals = [0i64; 4];
    let mut pos = 0;
    while pos < buf.len() {
        let (fnum, wt, n) = decode_tag(&buf[pos..])?;
        pos += n;
        if fnum >= 1 && fnum <= max_field && wt == 0 {
            let (v, n) = decode_varint(&buf[pos..])?;
            vals[(fnum - 1) as usize] = v as i64;
            pos += n;
        } else {
            pos += skip_field(wt, &buf[pos..])?;
        }
    }
    Ok(vals)
}

/// Decode a wrapper submessage: field 1 with the given wire type.
/// For varint wrapper types.
fn decode_wrapper_varint(buf: &[u8]) -> Result<(u64, bool), prost::DecodeError> {
    let mut val = 0u64;
    let mut found = false;
    let mut pos = 0;
    while pos < buf.len() {
        let (fnum, wt, n) = decode_tag(&buf[pos..])?;
        pos += n;
        if fnum == 1 && wt == 0 {
            let (v, n) = decode_varint(&buf[pos..])?;
            val = v;
            found = true;
            pos += n;
        } else {
            pos += skip_field(wt, &buf[pos..])?;
        }
    }
    Ok((val, found))
}

fn decode_wrapper_fixed32(buf: &[u8]) -> Result<([u8; 4], bool), prost::DecodeError> {
    let mut val = [0u8; 4];
    let mut found = false;
    let mut pos = 0;
    while pos < buf.len() {
        let (fnum, wt, n) = decode_tag(&buf[pos..])?;
        pos += n;
        if fnum == 1 && wt == 5 {
            if buf.len() < pos + 4 {
                return Err(decode_error("unexpected EOF"));
            }
            val.copy_from_slice(&buf[pos..pos + 4]);
            found = true;
            pos += 4;
        } else {
            pos += skip_field(wt, &buf[pos..])?;
        }
    }
    Ok((val, found))
}

fn decode_wrapper_fixed64(buf: &[u8]) -> Result<([u8; 8], bool), prost::DecodeError> {
    let mut val = [0u8; 8];
    let mut found = false;
    let mut pos = 0;
    while pos < buf.len() {
        let (fnum, wt, n) = decode_tag(&buf[pos..])?;
        pos += n;
        if fnum == 1 && wt == 1 {
            if buf.len() < pos + 8 {
                return Err(decode_error("unexpected EOF"));
            }
            val.copy_from_slice(&buf[pos..pos + 8]);
            found = true;
            pos += 8;
        } else {
            pos += skip_field(wt, &buf[pos..])?;
        }
    }
    Ok((val, found))
}

fn decode_wrapper_string(buf: &[u8]) -> Result<(Vec<u8>, bool), prost::DecodeError> {
    let mut val = Vec::new();
    let mut found = false;
    let mut pos = 0;
    while pos < buf.len() {
        let (fnum, wt, n) = decode_tag(&buf[pos..])?;
        pos += n;
        if fnum == 1 && wt == 2 {
            let (data, consumed) = read_length_delimited(&buf[pos..])?;
            std::str::from_utf8(data).map_err(|_| decode_error("invalid UTF-8"))?;
            val.clear();
            val.extend_from_slice(data);
            found = true;
            pos += consumed;
        } else {
            pos += skip_field(wt, &buf[pos..])?;
        }
    }
    Ok((val, found))
}

fn decode_wrapper_bytes(buf: &[u8]) -> Result<(Vec<u8>, bool), prost::DecodeError> {
    let mut val = Vec::new();
    let mut found = false;
    let mut pos = 0;
    while pos < buf.len() {
        let (fnum, wt, n) = decode_tag(&buf[pos..])?;
        pos += n;
        if fnum == 1 && wt == 2 {
            let (data, consumed) = read_length_delimited(&buf[pos..])?;
            val.clear();
            val.extend_from_slice(data);
            found = true;
            pos += consumed;
        } else {
            pos += skip_field(wt, &buf[pos..])?;
        }
    }
    Ok((val, found))
}

// ---------------------------------------------------------------------------
// Macro for flush/finish boilerplate
// ---------------------------------------------------------------------------

macro_rules! flush_primitive {
    ($value:expr, $has_value:expr, $has_presence:expr, $builder:expr, $default:expr) => {
        if *$has_value {
            $builder.append_value(*$value);
        } else if *$has_presence {
            $builder.append_null();
        } else {
            $builder.append_value($default);
        }
        *$has_value = false;
        *$value = $default;
    };
}

fn finish_primitive<T: ArrowPrimitiveType>(builder: &mut PrimitiveBuilder<T>) -> Arc<dyn Array> {
    Arc::new(std::mem::take(builder).finish())
}

fn finish_timestamp(
    builder: &mut PrimitiveBuilder<Int64Type>,
    unit: TimeUnit,
    tz: &Option<Arc<str>>,
) -> Arc<dyn Array> {
    let values = std::mem::take(builder).finish();
    let dt = DataType::Timestamp(unit, tz.clone());
    let data = ArrayData::builder(dt)
        .len(values.len())
        .add_buffer(values.values().inner().clone())
        .null_bit_buffer(values.nulls().map(|n| n.buffer().clone()))
        .build()
        .unwrap();
    arrow_array::make_array(data)
}

fn finish_duration(builder: &mut PrimitiveBuilder<Int64Type>, unit: TimeUnit) -> Arc<dyn Array> {
    let values = std::mem::take(builder).finish();
    let dt = DataType::Duration(unit);
    let data = ArrayData::builder(dt)
        .len(values.len())
        .add_buffer(values.values().inner().clone())
        .null_bit_buffer(values.nulls().map(|n| n.buffer().clone()))
        .build()
        .unwrap();
    arrow_array::make_array(data)
}

fn finish_time_of_day(builder: &mut PrimitiveBuilder<Int64Type>, unit: TimeUnit) -> Arc<dyn Array> {
    let values = std::mem::take(builder).finish();
    let dt = match unit {
        TimeUnit::Second => DataType::Time32(TimeUnit::Second),
        TimeUnit::Millisecond => DataType::Time32(TimeUnit::Millisecond),
        TimeUnit::Microsecond => DataType::Time64(TimeUnit::Microsecond),
        TimeUnit::Nanosecond => DataType::Time64(TimeUnit::Nanosecond),
    };
    if matches!(unit, TimeUnit::Second | TimeUnit::Millisecond) {
        let i32_values: Vec<Option<i32>> = (0..values.len())
            .map(|i| {
                if values.is_null(i) {
                    None
                } else {
                    let v = values.value(i);
                    Some(i32::try_from(v).unwrap_or(if v > 0 { i32::MAX } else { i32::MIN }))
                }
            })
            .collect();
        let i32_array = arrow_array::Int32Array::from(i32_values);
        let data = ArrayData::builder(dt)
            .len(i32_array.len())
            .add_buffer(i32_array.values().inner().clone())
            .null_bit_buffer(i32_array.nulls().map(|n| n.buffer().clone()))
            .build()
            .unwrap();
        arrow_array::make_array(data)
    } else {
        let data = ArrayData::builder(dt)
            .len(values.len())
            .add_buffer(values.values().inner().clone())
            .null_bit_buffer(values.nulls().map(|n| n.buffer().clone()))
            .build()
            .unwrap();
        arrow_array::make_array(data)
    }
}

// ---------------------------------------------------------------------------
// FieldDecoder: decode + flush + finish
// ---------------------------------------------------------------------------

impl FieldDecoder {
    fn decode(&mut self, wire_type: u8, buf: &[u8]) -> Result<usize, prost::DecodeError> {
        match self {
            Self::Int32 {
                value, has_value, ..
            }
            | Self::EnumInt32 {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = v as i32;
                *has_value = true;
                Ok(n)
            }
            Self::EnumString {
                value, has_value, ..
            }
            | Self::EnumBinary {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = v as i32;
                *has_value = true;
                Ok(n)
            }
            Self::Int64 {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = v as i64;
                *has_value = true;
                Ok(n)
            }
            Self::UInt32 {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = v as u32;
                *has_value = true;
                Ok(n)
            }
            Self::UInt64 {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = v;
                *has_value = true;
                Ok(n)
            }
            Self::Sint32 {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = decode_zigzag32(v);
                *has_value = true;
                Ok(n)
            }
            Self::Sint64 {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = decode_zigzag64(v);
                *has_value = true;
                Ok(n)
            }
            Self::Sfixed32 {
                value, has_value, ..
            } => {
                if wire_type != 5 {
                    return skip_field(wire_type, buf);
                }
                if buf.len() < 4 {
                    return Err(decode_error("unexpected EOF"));
                }
                *value = i32::from_le_bytes(buf[..4].try_into().unwrap());
                *has_value = true;
                Ok(4)
            }
            Self::Sfixed64 {
                value, has_value, ..
            } => {
                if wire_type != 1 {
                    return skip_field(wire_type, buf);
                }
                if buf.len() < 8 {
                    return Err(decode_error("unexpected EOF"));
                }
                *value = i64::from_le_bytes(buf[..8].try_into().unwrap());
                *has_value = true;
                Ok(8)
            }
            Self::Fixed32 {
                value, has_value, ..
            } => {
                if wire_type != 5 {
                    return skip_field(wire_type, buf);
                }
                if buf.len() < 4 {
                    return Err(decode_error("unexpected EOF"));
                }
                *value = u32::from_le_bytes(buf[..4].try_into().unwrap());
                *has_value = true;
                Ok(4)
            }
            Self::Fixed64 {
                value, has_value, ..
            } => {
                if wire_type != 1 {
                    return skip_field(wire_type, buf);
                }
                if buf.len() < 8 {
                    return Err(decode_error("unexpected EOF"));
                }
                *value = u64::from_le_bytes(buf[..8].try_into().unwrap());
                *has_value = true;
                Ok(8)
            }
            Self::Float {
                value, has_value, ..
            } => {
                if wire_type != 5 {
                    return skip_field(wire_type, buf);
                }
                if buf.len() < 4 {
                    return Err(decode_error("unexpected EOF"));
                }
                *value = f32::from_le_bytes(buf[..4].try_into().unwrap());
                *has_value = true;
                Ok(4)
            }
            Self::Double {
                value, has_value, ..
            } => {
                if wire_type != 1 {
                    return skip_field(wire_type, buf);
                }
                if buf.len() < 8 {
                    return Err(decode_error("unexpected EOF"));
                }
                *value = f64::from_le_bytes(buf[..8].try_into().unwrap());
                *has_value = true;
                Ok(8)
            }
            Self::Bool {
                value, has_value, ..
            } => {
                if wire_type != 0 {
                    return skip_field(wire_type, buf);
                }
                let (v, n) = decode_varint(buf)?;
                *value = v != 0;
                *has_value = true;
                Ok(n)
            }
            Self::String {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                std::str::from_utf8(data).map_err(|_| decode_error("invalid UTF-8"))?;
                value.clear();
                value.extend_from_slice(data);
                *has_value = true;
                Ok(total)
            }
            Self::Bytes {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                value.clear();
                value.extend_from_slice(data);
                *has_value = true;
                Ok(total)
            }
            // Well-known types: decode submessage
            Self::Timestamp {
                seconds,
                nanos,
                has_value,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 2)?;
                *seconds = vals[0];
                *nanos = vals[1] as i32;
                *has_value = true;
                Ok(total)
            }
            Self::Duration {
                seconds,
                nanos,
                has_value,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 2)?;
                *seconds = vals[0];
                *nanos = vals[1] as i32;
                *has_value = true;
                Ok(total)
            }
            Self::Date {
                year,
                month,
                day,
                has_value,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 3)?;
                *year = vals[0] as i32;
                *month = vals[1] as i32;
                *day = vals[2] as i32;
                *has_value = true;
                Ok(total)
            }
            Self::TimeOfDay {
                hours,
                minutes,
                seconds_val,
                nanos,
                has_value,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let vals = decode_wkt_submessage(data, 4)?;
                *hours = vals[0] as i32;
                *minutes = vals[1] as i32;
                *seconds_val = vals[2] as i32;
                *nanos = vals[3] as i32;
                *has_value = true;
                Ok(total)
            }
            // Wrapper types
            Self::WrapperDouble {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (bytes, found) = decode_wrapper_fixed64(data)?;
                if found {
                    *value = f64::from_le_bytes(bytes);
                }
                *has_value = true;
                Ok(total)
            }
            Self::WrapperFloat {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (bytes, found) = decode_wrapper_fixed32(data)?;
                if found {
                    *value = f32::from_le_bytes(bytes);
                }
                *has_value = true;
                Ok(total)
            }
            Self::WrapperInt64 {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_varint(data)?;
                *value = v as i64;
                *has_value = true;
                Ok(total)
            }
            Self::WrapperUInt64 {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_varint(data)?;
                *value = v;
                *has_value = true;
                Ok(total)
            }
            Self::WrapperInt32 {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_varint(data)?;
                *value = v as i32;
                *has_value = true;
                Ok(total)
            }
            Self::WrapperUInt32 {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_varint(data)?;
                *value = v as u32;
                *has_value = true;
                Ok(total)
            }
            Self::WrapperBool {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_varint(data)?;
                *value = v != 0;
                *has_value = true;
                Ok(total)
            }
            Self::WrapperString {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_string(data)?;
                value.clear();
                value.extend_from_slice(&v);
                *has_value = true;
                Ok(total)
            }
            Self::WrapperBytes {
                value, has_value, ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                let (v, _) = decode_wrapper_bytes(data)?;
                value.clear();
                value.extend_from_slice(&v);
                *has_value = true;
                Ok(total)
            }
            // Nested message
            Self::Message {
                sub_decoder,
                has_value,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                // For singular messages, if seen multiple times, the spec says merge.
                // For simplicity (and matching DynamicMessage behavior), we decode fresh each time.
                // Reset sub_decoder if already decoded this row.
                if !*has_value {
                    *has_value = true;
                }
                sub_decoder.decode_message_bytes(data)?;
                Ok(total)
            }
            // Repeated fields — delegate to inner
            Self::Repeated { inner, .. } => inner.decode(wire_type, buf),
            // Map: each occurrence is a length-delimited entry submessage
            Self::Map {
                key_decoder,
                value_decoder,
                ..
            } => {
                if wire_type != 2 {
                    return skip_field(wire_type, buf);
                }
                let (data, total) = read_length_delimited(buf)?;
                // Parse entry submessage: field 1 = key, field 2 = value
                let mut pos = 0;
                while pos < data.len() {
                    let (fnum, wt, n) = decode_tag(&data[pos..])?;
                    pos += n;
                    if fnum == 1 {
                        pos += key_decoder.decode(wt, &data[pos..])?;
                    } else if fnum == 2 {
                        pos += value_decoder.decode(wt, &data[pos..])?;
                    } else {
                        pos += skip_field(wt, &data[pos..])?;
                    }
                }
                // Flush key and value (they're buffered singular decoders)
                key_decoder.flush();
                value_decoder.flush();
                Ok(total)
            }
        }
    }

    /// Number of values this singular decoder has appended to its builder. Used by the
    /// map decoder to compute entry offsets from its key decoder; covers exactly the
    /// kinds protobuf allows as map keys (integers, bool, string), `None` otherwise.
    fn appended_len(&self) -> Option<usize> {
        Some(match self {
            Self::Int32 { builder, .. }
            | Self::Sint32 { builder, .. }
            | Self::Sfixed32 { builder, .. } => ArrayBuilder::len(builder),
            Self::Int64 { builder, .. }
            | Self::Sint64 { builder, .. }
            | Self::Sfixed64 { builder, .. } => ArrayBuilder::len(builder),
            Self::UInt32 { builder, .. } | Self::Fixed32 { builder, .. } => {
                ArrayBuilder::len(builder)
            }
            Self::UInt64 { builder, .. } | Self::Fixed64 { builder, .. } => {
                ArrayBuilder::len(builder)
            }
            Self::Bool { builder, .. } => ArrayBuilder::len(builder),
            Self::String { builder, .. } => builder.len(),
            _ => return None,
        })
    }

    fn flush(&mut self) {
        match self {
            Self::Int32 {
                value,
                has_value,
                has_presence,
                builder,
            }
            | Self::Sint32 {
                value,
                has_value,
                has_presence,
                builder,
            }
            | Self::Sfixed32 {
                value,
                has_value,
                has_presence,
                builder,
            }
            | Self::EnumInt32 {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                flush_primitive!(value, has_value, has_presence, builder, 0i32);
            }
            Self::Int64 {
                value,
                has_value,
                has_presence,
                builder,
            }
            | Self::Sint64 {
                value,
                has_value,
                has_presence,
                builder,
            }
            | Self::Sfixed64 {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                flush_primitive!(value, has_value, has_presence, builder, 0i64);
            }
            Self::UInt32 {
                value,
                has_value,
                has_presence,
                builder,
            }
            | Self::Fixed32 {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                flush_primitive!(value, has_value, has_presence, builder, 0u32);
            }
            Self::UInt64 {
                value,
                has_value,
                has_presence,
                builder,
            }
            | Self::Fixed64 {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                flush_primitive!(value, has_value, has_presence, builder, 0u64);
            }
            Self::Float {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                flush_primitive!(value, has_value, has_presence, builder, 0.0f32);
            }
            Self::Double {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                flush_primitive!(value, has_value, has_presence, builder, 0.0f64);
            }
            Self::EnumString {
                value,
                has_value,
                has_presence,
                builder,
                enum_names,
            } => {
                if *has_value {
                    builder.append_value(enum_names.name(*value).as_ref());
                } else if *has_presence {
                    builder.append_null();
                } else {
                    builder.append_value(enum_names.name(0).as_ref());
                }
                *has_value = false;
                *value = 0;
            }
            Self::EnumBinary {
                value,
                has_value,
                has_presence,
                builder,
                enum_names,
            } => {
                if *has_value {
                    builder.append_value(enum_names.name(*value).as_bytes());
                } else if *has_presence {
                    builder.append_null();
                } else {
                    builder.append_value(enum_names.name(0).as_bytes());
                }
                *has_value = false;
                *value = 0;
            }
            Self::Bool {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else if *has_presence {
                    builder.append_null();
                } else {
                    builder.append_value(false);
                }
                *has_value = false;
                *value = false;
            }
            Self::String {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                if *has_value {
                    builder.append_value(unsafe { std::str::from_utf8_unchecked(value) });
                } else if *has_presence {
                    builder.append_null();
                } else {
                    builder.append_default();
                }
                *has_value = false;
                value.clear();
            }
            Self::Bytes {
                value,
                has_value,
                has_presence,
                builder,
            } => {
                if *has_value {
                    builder.append_value(value.as_slice());
                } else if *has_presence {
                    builder.append_null();
                } else {
                    builder.append_default();
                }
                *has_value = false;
                value.clear();
            }
            // Well-known types
            Self::Timestamp {
                seconds,
                nanos,
                has_value,
                builder,
                unit,
                ..
            } => {
                if *has_value {
                    builder.append_value(convert_seconds_nanos_to_unit(*seconds, *nanos, *unit));
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *seconds = 0;
                *nanos = 0;
            }
            Self::Duration {
                seconds,
                nanos,
                has_value,
                builder,
                unit,
                ..
            } => {
                if *has_value {
                    builder.append_value(convert_seconds_nanos_to_unit(*seconds, *nanos, *unit));
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *seconds = 0;
                *nanos = 0;
            }
            Self::Date {
                year,
                month,
                day,
                has_value,
                builder,
            } => {
                if *has_value {
                    if *year == 0 && *month == 0 && *day == 0 {
                        builder.append_value(0);
                    } else {
                        builder.append_value(date_to_days_from_epoch(*year, *month, *day));
                    }
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *year = 0;
                *month = 0;
                *day = 0;
            }
            Self::TimeOfDay {
                hours,
                minutes,
                seconds_val,
                nanos,
                has_value,
                builder,
                unit,
            } => {
                if *has_value {
                    let total_seconds = i64::from(*hours) * 3600
                        + i64::from(*minutes) * 60
                        + i64::from(*seconds_val);
                    builder.append_value(convert_seconds_nanos_to_unit(
                        total_seconds,
                        *nanos,
                        *unit,
                    ));
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *hours = 0;
                *minutes = 0;
                *seconds_val = 0;
                *nanos = 0;
            }
            // Wrapper types: present → value, absent → null
            Self::WrapperDouble {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *value = 0.0;
            }
            Self::WrapperFloat {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *value = 0.0;
            }
            Self::WrapperInt64 {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *value = 0;
            }
            Self::WrapperUInt64 {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *value = 0;
            }
            Self::WrapperInt32 {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *value = 0;
            }
            Self::WrapperUInt32 {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *value = 0;
            }
            Self::WrapperBool {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(*value);
                } else {
                    builder.append_null();
                }
                *has_value = false;
                *value = false;
            }
            Self::WrapperString {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(unsafe { std::str::from_utf8_unchecked(value) });
                } else {
                    builder.append_null();
                }
                *has_value = false;
                value.clear();
            }
            Self::WrapperBytes {
                value,
                has_value,
                builder,
            } => {
                if *has_value {
                    builder.append_value(value.as_slice());
                } else {
                    builder.append_null();
                }
                *has_value = false;
                value.clear();
            }
            // Nested message
            Self::Message {
                sub_decoder,
                has_value,
                is_valid,
            } => {
                if *has_value {
                    is_valid.append_value(true);
                    sub_decoder.flush_row();
                } else {
                    is_valid.append_value(false);
                    sub_decoder.flush_defaults();
                }
                *has_value = false;
            }
            // Repeated fields: push offset
            Self::Repeated { inner, offsets, .. } => {
                offsets.push(inner.len());
            }
            // Map: push offset based on key builder length
            Self::Map {
                key_decoder,
                offsets,
                ..
            } => {
                // Every key kind protobuf allows must be covered here: a kind that falls
                // through leaves the offsets where they were and silently drops every
                // entry of the map (fixed32/fixed64/sfixed32/sfixed64 keys used to).
                let count = key_decoder
                    .appended_len()
                    .unwrap_or(*offsets.last().unwrap() as usize);
                offsets.push(count as i32);
            }
        }
    }

    fn finish(&mut self, nullable: bool) -> (Field, Arc<dyn Array>) {
        // This is called by MessageDecoder::finish, which provides the field name separately
        // We return a dummy field name here; the caller replaces it.
        let array: Arc<dyn Array> = match self {
            Self::Int32 { builder, .. } | Self::EnumInt32 { builder, .. } => {
                finish_primitive(builder)
            }
            Self::Int64 { builder, .. } => finish_primitive(builder),
            Self::UInt32 { builder, .. } => finish_primitive(builder),
            Self::UInt64 { builder, .. } => finish_primitive(builder),
            Self::Sint32 { builder, .. } | Self::Sfixed32 { builder, .. } => {
                finish_primitive(builder)
            }
            Self::Sint64 { builder, .. } | Self::Sfixed64 { builder, .. } => {
                finish_primitive(builder)
            }
            Self::Fixed32 { builder, .. } => finish_primitive(builder),
            Self::Fixed64 { builder, .. } => finish_primitive(builder),
            Self::Float { builder, .. } => finish_primitive(builder),
            Self::Double { builder, .. } => finish_primitive(builder),
            Self::Bool { builder, .. } => Arc::new(std::mem::take(builder).finish()),
            Self::String { builder, .. } | Self::EnumString { builder, .. } => builder.finish(),
            Self::Bytes { builder, .. } | Self::EnumBinary { builder, .. } => builder.finish(),
            Self::Timestamp {
                builder, unit, tz, ..
            } => finish_timestamp(builder, *unit, tz),
            Self::Duration { builder, unit, .. } => finish_duration(builder, *unit),
            Self::Date { builder, .. } => finish_primitive(builder),
            Self::TimeOfDay { builder, unit, .. } => finish_time_of_day(builder, *unit),
            Self::WrapperDouble { builder, .. } => finish_primitive(builder),
            Self::WrapperFloat { builder, .. } => finish_primitive(builder),
            Self::WrapperInt64 { builder, .. } => finish_primitive(builder),
            Self::WrapperUInt64 { builder, .. } => finish_primitive(builder),
            Self::WrapperInt32 { builder, .. } => finish_primitive(builder),
            Self::WrapperUInt32 { builder, .. } => finish_primitive(builder),
            Self::WrapperBool { builder, .. } => Arc::new(std::mem::take(builder).finish()),
            Self::WrapperString { builder, .. } => builder.finish(),
            Self::WrapperBytes { builder, .. } => builder.finish(),
            Self::Message {
                sub_decoder,
                is_valid,
                ..
            } => Arc::new(sub_decoder.build_struct_array(Some(std::mem::take(is_valid).finish()))),
            Self::Repeated {
                inner,
                offsets,
                list_name,
                list_nullable,
            } => {
                let vals = inner.finish();
                std::mem::replace(offsets, ListOffsets::new(false)).finish(
                    vals,
                    list_name,
                    *list_nullable,
                )
            }
            Self::Map {
                key_decoder,
                value_decoder,
                offsets,
                map_value_name,
                map_value_nullable,
            } => {
                let (_, key_array) = key_decoder.finish(false);
                let (_, value_array) = value_decoder.finish(*map_value_nullable);
                let key_field = Arc::new(Field::new("key", key_array.data_type().clone(), false));
                let value_field = Arc::new(Field::new(
                    &**map_value_name,
                    value_array.data_type().clone(),
                    *map_value_nullable,
                ));
                let entries_struct_type = DataType::Struct(
                    vec![key_field.as_ref().clone(), value_field.as_ref().clone()].into(),
                );
                let entry_struct =
                    StructArray::from(vec![(key_field, key_array), (value_field, value_array)]);
                let map_dt = DataType::Map(
                    Arc::new(Field::new("entries", entries_struct_type, false)),
                    false,
                );
                let len = offsets.len() - 1;
                let offsets_buf = Buffer::from_vec(std::mem::take(offsets));
                let map_data = ArrayData::builder(map_dt)
                    .len(len)
                    .add_buffer(offsets_buf)
                    .add_child_data(entry_struct.into_data())
                    .build()
                    .unwrap();
                Arc::new(MapArray::from(map_data))
            }
        };
        let field = Field::new("", array.data_type().clone(), nullable);
        (field, array)
    }
}

// ---------------------------------------------------------------------------
// Helpers for repeated varint/fixed decoding
// ---------------------------------------------------------------------------

fn decode_repeated_varint<T: ArrowPrimitiveType>(
    wire_type: u8,
    buf: &[u8],
    builder: &mut PrimitiveBuilder<T>,
    convert: fn(u64) -> T::Native,
) -> Result<usize, prost::DecodeError> {
    if wire_type == 2 {
        // packed
        let (data, total) = read_length_delimited(buf)?;
        let mut p = 0;
        while p < data.len() {
            let (v, n) = decode_varint(&data[p..])?;
            builder.append_value(convert(v));
            p += n;
        }
        Ok(total)
    } else if wire_type == 0 {
        let (v, n) = decode_varint(buf)?;
        builder.append_value(convert(v));
        Ok(n)
    } else {
        skip_field(wire_type, buf)
    }
}

fn decode_repeated_fixed<T: ArrowPrimitiveType, const WIDTH: usize>(
    wire_type: u8,
    expected_wt: u8,
    buf: &[u8],
    builder: &mut PrimitiveBuilder<T>,
    convert: fn([u8; WIDTH]) -> T::Native,
) -> Result<usize, prost::DecodeError> {
    if wire_type == 2 {
        let (data, total) = read_length_delimited(buf)?;
        let mut p = 0;
        while p + WIDTH <= data.len() {
            let mut bytes = [0u8; WIDTH];
            bytes.copy_from_slice(&data[p..p + WIDTH]);
            builder.append_value(convert(bytes));
            p += WIDTH;
        }
        Ok(total)
    } else if wire_type == expected_wt {
        if buf.len() < WIDTH {
            return Err(decode_error("unexpected EOF"));
        }
        let mut bytes = [0u8; WIDTH];
        bytes.copy_from_slice(&buf[..WIDTH]);
        builder.append_value(convert(bytes));
        Ok(WIDTH)
    } else {
        skip_field(wire_type, buf)
    }
}

fn decode_repeated_wrapper_varint<T: ArrowPrimitiveType>(
    wire_type: u8,
    buf: &[u8],
    builder: &mut PrimitiveBuilder<T>,
    convert: fn(u64) -> T::Native,
) -> Result<usize, prost::DecodeError> {
    if wire_type != 2 {
        return skip_field(wire_type, buf);
    }
    let (data, total) = read_length_delimited(buf)?;
    let (v, _) = decode_wrapper_varint(data)?;
    builder.append_value(convert(v));
    Ok(total)
}

fn decode_repeated_wrapper_fixed32<T: ArrowPrimitiveType>(
    wire_type: u8,
    buf: &[u8],
    builder: &mut PrimitiveBuilder<T>,
    convert: fn([u8; 4]) -> T::Native,
) -> Result<usize, prost::DecodeError> {
    if wire_type != 2 {
        return skip_field(wire_type, buf);
    }
    let (data, total) = read_length_delimited(buf)?;
    let (bytes, _) = decode_wrapper_fixed32(data)?;
    builder.append_value(convert(bytes));
    Ok(total)
}

fn decode_repeated_wrapper_fixed64<T: ArrowPrimitiveType>(
    wire_type: u8,
    buf: &[u8],
    builder: &mut PrimitiveBuilder<T>,
    convert: fn([u8; 8]) -> T::Native,
) -> Result<usize, prost::DecodeError> {
    if wire_type != 2 {
        return skip_field(wire_type, buf);
    }
    let (data, total) = read_length_delimited(buf)?;
    let (bytes, _) = decode_wrapper_fixed64(data)?;
    builder.append_value(convert(bytes));
    Ok(total)
}

// ---------------------------------------------------------------------------
// MessageDecoder
// ---------------------------------------------------------------------------

pub struct MessageDecoder {
    decoders: Vec<(FieldDecoder, FieldDescriptor)>,
    tag_map: Vec<Option<usize>>,
    list_nullable: bool,
    map_nullable: bool,
    num_rows: usize,
}

impl MessageDecoder {
    pub fn new(descriptor: &MessageDescriptor, config: &PtarsConfig) -> Self {
        Self::new_inner(descriptor, config, &mut Vec::new())
    }

    /// `ancestors` is the chain of message types currently being built, root first. A field
    /// whose message type is already in the chain is a back-edge of a recursive proto (a
    /// message containing itself, directly or through a cycle — `Tree.children`,
    /// `google.protobuf.Struct` → `Value` → `Struct`). Recursing into it would never terminate
    /// and overflowed the stack; such a field decodes as the raw protobuf bytes of the nested
    /// message instead (`Binary`, or `List<Binary>` when repeated).
    fn new_inner(
        descriptor: &MessageDescriptor,
        config: &PtarsConfig,
        ancestors: &mut Vec<String>,
    ) -> Self {
        ancestors.push(descriptor.full_name().to_string());
        let mut decoders = Vec::new();
        let mut max_field_number: u32 = 0;

        for field in descriptor.fields() {
            if let Some(decoder) = build_field_decoder(&field, config, ancestors) {
                if field.number() > max_field_number {
                    max_field_number = field.number();
                }
                decoders.push((decoder, field));
            }
        }
        ancestors.pop();

        let mut tag_map = vec![
            None;
            if max_field_number == 0 {
                0
            } else {
                max_field_number as usize + 1
            }
        ];
        for (idx, (_, field)) in decoders.iter().enumerate() {
            let num = field.number() as usize;
            tag_map[num] = Some(idx);
        }

        Self {
            decoders,
            tag_map,
            list_nullable: config.list_nullable,
            map_nullable: config.map_nullable,
            num_rows: 0,
        }
    }

    fn decode_row(&mut self, buf: &[u8]) -> Result<(), prost::DecodeError> {
        let mut pos = 0;
        while pos < buf.len() {
            let (field_num, wire_type, n) = decode_tag(&buf[pos..])?;
            pos += n;
            let idx = if (field_num as usize) < self.tag_map.len() {
                self.tag_map[field_num as usize]
            } else {
                None
            };
            if let Some(idx) = idx {
                pos += self.decoders[idx].0.decode(wire_type, &buf[pos..])?;
            } else {
                pos += skip_field(wire_type, &buf[pos..])?;
            }
        }
        for (decoder, _) in &mut self.decoders {
            decoder.flush();
        }
        self.num_rows += 1;
        Ok(())
    }

    /// Decode a submessage's bytes without flushing — used for singular message fields
    /// where the parent will call flush.
    fn decode_message_bytes(&mut self, buf: &[u8]) -> Result<(), prost::DecodeError> {
        let mut pos = 0;
        while pos < buf.len() {
            let (field_num, wire_type, n) = decode_tag(&buf[pos..])?;
            pos += n;
            let idx = if (field_num as usize) < self.tag_map.len() {
                self.tag_map[field_num as usize]
            } else {
                None
            };
            if let Some(idx) = idx {
                pos += self.decoders[idx].0.decode(wire_type, &buf[pos..])?;
            } else {
                pos += skip_field(wire_type, &buf[pos..])?;
            }
        }
        Ok(())
    }

    fn flush_row(&mut self) {
        for (decoder, _) in &mut self.decoders {
            decoder.flush();
        }
    }

    fn flush_defaults(&mut self) {
        for (decoder, _) in &mut self.decoders {
            decoder.flush(); // all absent → defaults
        }
    }

    fn decode_null_row(&mut self) {
        for (decoder, _) in &mut self.decoders {
            decoder.flush();
        }
        self.num_rows += 1;
    }

    fn row_count(&self) -> usize {
        self.num_rows
    }

    fn build_struct_array(&mut self, validity: Option<arrow_array::BooleanArray>) -> StructArray {
        if self.decoders.is_empty() {
            let len = validity.as_ref().map_or(self.num_rows, |v| v.len());
            return StructArray::new_empty_fields(
                len,
                validity.map(|v| arrow::buffer::NullBuffer::new(v.values().clone())),
            );
        }

        let (fields, columns): (Vec<_>, Vec<_>) = self
            .decoders
            .iter_mut()
            .map(|(decoder, field_desc)| {
                let nullable = if field_desc.is_list() {
                    self.list_nullable
                } else if field_desc.is_map() {
                    self.map_nullable
                } else {
                    field_desc.supports_presence()
                };
                let (_, array) = decoder.finish(nullable);
                let field = Field::new(field_desc.name(), array.data_type().clone(), nullable);
                (field, array)
            })
            .unzip();

        StructArray::new(
            arrow_schema::Fields::from(fields),
            columns,
            validity.map(|v| arrow::buffer::NullBuffer::new(v.values().clone())),
        )
    }

    pub fn finish(mut self) -> RecordBatch {
        if self.decoders.is_empty() {
            let schema = Arc::new(arrow_schema::Schema::empty());
            return RecordBatch::try_new_with_options(
                schema,
                vec![],
                &arrow_array::RecordBatchOptions::new().with_row_count(Some(self.num_rows)),
            )
            .unwrap();
        }
        let struct_array = self.build_struct_array(None);
        RecordBatch::from(struct_array)
    }
}

// ---------------------------------------------------------------------------
// build_field_decoder
// ---------------------------------------------------------------------------

fn build_field_decoder(
    field: &FieldDescriptor,
    config: &PtarsConfig,
    ancestors: &mut Vec<String>,
) -> Option<FieldDecoder> {
    if field.is_map() {
        return build_map_decoder(field, config, ancestors);
    }
    if field.is_list() {
        return build_repeated_decoder(field, config, ancestors);
    }

    let has_presence = field.supports_presence();
    match field.kind() {
        Kind::Int32 => Some(FieldDecoder::Int32 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Int64 => Some(FieldDecoder::Int64 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Uint32 => Some(FieldDecoder::UInt32 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Uint64 => Some(FieldDecoder::UInt64 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sint32 => Some(FieldDecoder::Sint32 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sint64 => Some(FieldDecoder::Sint64 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sfixed32 => Some(FieldDecoder::Sfixed32 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sfixed64 => Some(FieldDecoder::Sfixed64 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Fixed32 => Some(FieldDecoder::Fixed32 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Fixed64 => Some(FieldDecoder::Fixed64 {
            value: 0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Float => Some(FieldDecoder::Float {
            value: 0.0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Double => Some(FieldDecoder::Double {
            value: 0.0,
            has_value: false,
            has_presence,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Bool => Some(FieldDecoder::Bool {
            value: false,
            has_value: false,
            has_presence,
            builder: BooleanBuilder::new(),
        }),
        Kind::String => Some(FieldDecoder::String {
            value: Vec::new(),
            has_value: false,
            has_presence,
            builder: StringBuilderInner::new(config.use_large_string),
        }),
        Kind::Bytes => Some(FieldDecoder::Bytes {
            value: Vec::new(),
            has_value: false,
            has_presence,
            builder: BinaryBuilderInner::new(config.use_large_binary),
        }),
        Kind::Enum(enum_desc) => match config.enum_repr {
            EnumRepr::Int32 => Some(FieldDecoder::EnumInt32 {
                value: 0,
                has_value: false,
                has_presence,
                builder: PrimitiveBuilder::new(),
            }),
            EnumRepr::String => Some(FieldDecoder::EnumString {
                value: 0,
                has_value: false,
                has_presence,
                builder: StringBuilderInner::new(config.use_large_string),
                enum_names: EnumNames::new(&enum_desc),
            }),
            EnumRepr::Binary => Some(FieldDecoder::EnumBinary {
                value: 0,
                has_value: false,
                has_presence,
                builder: BinaryBuilderInner::new(config.use_large_binary),
                enum_names: EnumNames::new(&enum_desc),
            }),
        },
        Kind::Message(msg_desc) => build_message_field_decoder(msg_desc, config, ancestors),
    }
}

fn build_message_field_decoder(
    msg_desc: MessageDescriptor,
    config: &PtarsConfig,
    ancestors: &mut Vec<String>,
) -> Option<FieldDecoder> {
    match msg_desc.full_name() {
        "google.protobuf.Timestamp" => Some(FieldDecoder::Timestamp {
            seconds: 0,
            nanos: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
            unit: config.timestamp_unit.into(),
            tz: config.timestamp_tz.clone(),
        }),
        "google.protobuf.Duration" => Some(FieldDecoder::Duration {
            seconds: 0,
            nanos: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
            unit: config.duration_unit.into(),
        }),
        "google.type.Date" => Some(FieldDecoder::Date {
            year: 0,
            month: 0,
            day: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
        }),
        "google.type.TimeOfDay" => Some(FieldDecoder::TimeOfDay {
            hours: 0,
            minutes: 0,
            seconds_val: 0,
            nanos: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
            unit: config.time_unit.into(),
        }),
        "google.protobuf.DoubleValue" => Some(FieldDecoder::WrapperDouble {
            value: 0.0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
        }),
        "google.protobuf.FloatValue" => Some(FieldDecoder::WrapperFloat {
            value: 0.0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
        }),
        "google.protobuf.Int64Value" => Some(FieldDecoder::WrapperInt64 {
            value: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
        }),
        "google.protobuf.UInt64Value" => Some(FieldDecoder::WrapperUInt64 {
            value: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
        }),
        "google.protobuf.Int32Value" => Some(FieldDecoder::WrapperInt32 {
            value: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
        }),
        "google.protobuf.UInt32Value" => Some(FieldDecoder::WrapperUInt32 {
            value: 0,
            has_value: false,
            builder: PrimitiveBuilder::new(),
        }),
        "google.protobuf.BoolValue" => Some(FieldDecoder::WrapperBool {
            value: false,
            has_value: false,
            builder: BooleanBuilder::new(),
        }),
        "google.protobuf.StringValue" => Some(FieldDecoder::WrapperString {
            value: Vec::new(),
            has_value: false,
            builder: StringBuilderInner::new(config.use_large_string),
        }),
        "google.protobuf.BytesValue" => Some(FieldDecoder::WrapperBytes {
            value: Vec::new(),
            has_value: false,
            builder: BinaryBuilderInner::new(config.use_large_binary),
        }),
        _ => {
            // Recursion guard: a message type already being built higher in the chain
            // decodes as its raw bytes (see MessageDecoder::new_inner).
            if ancestors.iter().any(|a| a == msg_desc.full_name()) {
                return Some(FieldDecoder::Bytes {
                    value: Vec::new(),
                    has_value: false,
                    has_presence: true,
                    builder: BinaryBuilderInner::new(config.use_large_binary),
                });
            }
            let sub_decoder = MessageDecoder::new_inner(&msg_desc, config, ancestors);
            Some(FieldDecoder::Message {
                sub_decoder,
                has_value: false,
                is_valid: BooleanBuilder::new(),
            })
        }
    }
}

fn build_repeated_decoder(
    field: &FieldDescriptor,
    config: &PtarsConfig,
    ancestors: &mut Vec<String>,
) -> Option<FieldDecoder> {
    let ln = config.list_value_name.clone();
    let lnb = config.list_value_nullable;
    let offsets = || ListOffsets::new(config.use_large_list);

    let inner = match field.kind() {
        Kind::Int32 => RepeatedInner::Int32 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Sint32 => RepeatedInner::Sint32 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Sfixed32 => RepeatedInner::Sfixed32 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Int64 => RepeatedInner::Int64 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Sint64 => RepeatedInner::Sint64 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Sfixed64 => RepeatedInner::Sfixed64 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Uint32 => RepeatedInner::UInt32 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Fixed32 => RepeatedInner::Fixed32 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Uint64 => RepeatedInner::UInt64 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Fixed64 => RepeatedInner::Fixed64 {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Float => RepeatedInner::Float {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Double => RepeatedInner::Double {
            values_builder: PrimitiveBuilder::new(),
        },
        Kind::Bool => RepeatedInner::Bool {
            values_builder: BooleanBuilder::new(),
        },
        Kind::String => RepeatedInner::String {
            values_builder: StringBuilderInner::new(config.use_large_string),
        },
        Kind::Bytes => RepeatedInner::Bytes {
            values_builder: BinaryBuilderInner::new(config.use_large_binary),
        },
        Kind::Enum(enum_desc) => match config.enum_repr {
            EnumRepr::Int32 => RepeatedInner::EnumInt32 {
                values_builder: PrimitiveBuilder::new(),
            },
            EnumRepr::String => RepeatedInner::EnumString {
                values_builder: StringBuilderInner::new(config.use_large_string),
                enum_names: EnumNames::new(&enum_desc),
            },
            EnumRepr::Binary => RepeatedInner::EnumBinary {
                values_builder: BinaryBuilderInner::new(config.use_large_binary),
                enum_names: EnumNames::new(&enum_desc),
            },
        },
        Kind::Message(msg_desc) => {
            return build_repeated_message_decoder(
                &msg_desc,
                config,
                offsets(),
                ln,
                lnb,
                ancestors,
            );
        }
    };

    Some(FieldDecoder::Repeated {
        inner,
        offsets: offsets(),
        list_name: ln,
        list_nullable: lnb,
    })
}

fn build_repeated_message_decoder(
    msg_desc: &MessageDescriptor,
    config: &PtarsConfig,
    offsets: ListOffsets,
    ln: Arc<str>,
    lnb: bool,
    ancestors: &mut Vec<String>,
) -> Option<FieldDecoder> {
    let inner = match msg_desc.full_name() {
        "google.protobuf.Timestamp" => RepeatedInner::Timestamp {
            values_builder: PrimitiveBuilder::new(),
            unit: config.timestamp_unit.into(),
            tz: config.timestamp_tz.clone(),
        },
        "google.protobuf.Duration" => RepeatedInner::Duration {
            values_builder: PrimitiveBuilder::new(),
            unit: config.duration_unit.into(),
        },
        "google.type.Date" => RepeatedInner::Date {
            values_builder: PrimitiveBuilder::new(),
        },
        "google.type.TimeOfDay" => RepeatedInner::TimeOfDay {
            values_builder: PrimitiveBuilder::new(),
            unit: config.time_unit.into(),
        },
        "google.protobuf.DoubleValue" => RepeatedInner::WrapperDouble {
            values_builder: PrimitiveBuilder::new(),
        },
        "google.protobuf.FloatValue" => RepeatedInner::WrapperFloat {
            values_builder: PrimitiveBuilder::new(),
        },
        "google.protobuf.Int64Value" => RepeatedInner::WrapperInt64 {
            values_builder: PrimitiveBuilder::new(),
        },
        "google.protobuf.UInt64Value" => RepeatedInner::WrapperUInt64 {
            values_builder: PrimitiveBuilder::new(),
        },
        "google.protobuf.Int32Value" => RepeatedInner::WrapperInt32 {
            values_builder: PrimitiveBuilder::new(),
        },
        "google.protobuf.UInt32Value" => RepeatedInner::WrapperUInt32 {
            values_builder: PrimitiveBuilder::new(),
        },
        "google.protobuf.BoolValue" => RepeatedInner::WrapperBool {
            values_builder: BooleanBuilder::new(),
        },
        "google.protobuf.StringValue" => RepeatedInner::WrapperString {
            values_builder: StringBuilderInner::new(config.use_large_string),
        },
        "google.protobuf.BytesValue" => RepeatedInner::WrapperBytes {
            values_builder: BinaryBuilderInner::new(config.use_large_binary),
        },
        _ => {
            // Recursion guard (see MessageDecoder::new_inner): a recursive `repeated Foo`
            // becomes a list of the elements' raw bytes.
            if ancestors.iter().any(|a| a == msg_desc.full_name()) {
                RepeatedInner::Bytes {
                    values_builder: BinaryBuilderInner::new(config.use_large_binary),
                }
            } else {
                let sub_decoder = MessageDecoder::new_inner(msg_desc, config, ancestors);
                RepeatedInner::Message { sub_decoder }
            }
        }
    };

    Some(FieldDecoder::Repeated {
        inner,
        offsets,
        list_name: ln,
        list_nullable: lnb,
    })
}

fn build_map_decoder(
    field: &FieldDescriptor,
    config: &PtarsConfig,
    ancestors: &mut Vec<String>,
) -> Option<FieldDecoder> {
    let map_entry = match field.kind() {
        Kind::Message(desc) => desc,
        _ => return None,
    };
    let key_field = map_entry.get_field_by_name("key")?;
    let value_field = map_entry.get_field_by_name("value")?;

    // Build singular decoders for key and value (they buffer per-entry, not per-row)
    let key_decoder = build_singular_decoder_for_map(&key_field, config, ancestors)?;
    let value_decoder = build_singular_decoder_for_map(&value_field, config, ancestors)?;

    Some(FieldDecoder::Map {
        key_decoder: Box::new(key_decoder),
        value_decoder: Box::new(value_decoder),
        offsets: vec![0],
        map_value_name: config.map_value_name.clone(),
        map_value_nullable: config.map_value_nullable,
    })
}

/// Build a singular decoder for use inside a map entry (no presence tracking).
fn build_singular_decoder_for_map(
    field: &FieldDescriptor,
    config: &PtarsConfig,
    ancestors: &mut Vec<String>,
) -> Option<FieldDecoder> {
    // Map keys/values are never "optional" in protobuf sense — they use proto3 defaults
    match field.kind() {
        Kind::Int32 => Some(FieldDecoder::Int32 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Int64 => Some(FieldDecoder::Int64 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Uint32 => Some(FieldDecoder::UInt32 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Uint64 => Some(FieldDecoder::UInt64 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sint32 => Some(FieldDecoder::Sint32 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sint64 => Some(FieldDecoder::Sint64 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sfixed32 => Some(FieldDecoder::Sfixed32 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Sfixed64 => Some(FieldDecoder::Sfixed64 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Fixed32 => Some(FieldDecoder::Fixed32 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Fixed64 => Some(FieldDecoder::Fixed64 {
            value: 0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Float => Some(FieldDecoder::Float {
            value: 0.0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Double => Some(FieldDecoder::Double {
            value: 0.0,
            has_value: false,
            has_presence: false,
            builder: PrimitiveBuilder::new(),
        }),
        Kind::Bool => Some(FieldDecoder::Bool {
            value: false,
            has_value: false,
            has_presence: false,
            builder: BooleanBuilder::new(),
        }),
        Kind::String => Some(FieldDecoder::String {
            value: Vec::new(),
            has_value: false,
            has_presence: false,
            builder: StringBuilderInner::new(config.use_large_string),
        }),
        Kind::Bytes => Some(FieldDecoder::Bytes {
            value: Vec::new(),
            has_value: false,
            has_presence: false,
            builder: BinaryBuilderInner::new(config.use_large_binary),
        }),
        Kind::Enum(enum_desc) => match config.enum_repr {
            EnumRepr::Int32 => Some(FieldDecoder::EnumInt32 {
                value: 0,
                has_value: false,
                has_presence: false,
                builder: PrimitiveBuilder::new(),
            }),
            EnumRepr::String => Some(FieldDecoder::EnumString {
                value: 0,
                has_value: false,
                has_presence: false,
                builder: StringBuilderInner::new(config.use_large_string),
                enum_names: EnumNames::new(&enum_desc),
            }),
            EnumRepr::Binary => Some(FieldDecoder::EnumBinary {
                value: 0,
                has_value: false,
                has_presence: false,
                builder: BinaryBuilderInner::new(config.use_large_binary),
                enum_names: EnumNames::new(&enum_desc),
            }),
        },
        Kind::Message(msg_desc) => build_message_field_decoder(msg_desc, config, ancestors),
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Decode a BinaryArray of serialized protobuf messages directly into a RecordBatch.
///
/// Parses protobuf wire format directly into Arrow builders — no intermediate
/// message objects are created.
pub fn binary_array_to_record_batch_direct(
    array: &BinaryArray,
    descriptor: &MessageDescriptor,
    config: &PtarsConfig,
) -> Result<RecordBatch, prost::DecodeError> {
    Ok(decode_rows(array, descriptor, config)?.finish())
}

/// Decode an array of serialized protobuf messages directly into a struct array.
///
/// Unlike [`binary_array_to_record_batch_direct`], null messages decode to null
/// rows, and the input may be any binary array: `Binary`, `LargeBinary` or
/// `BinaryView`.
pub fn binary_to_struct_array<'a, A: BinaryArrayType<'a>>(
    array: A,
    descriptor: &MessageDescriptor,
    config: &PtarsConfig,
) -> Result<StructArray, prost::DecodeError> {
    let validity = array
        .nulls()
        .map(|nulls| arrow_array::BooleanArray::new(nulls.inner().clone(), None));
    let mut decoder = decode_rows(array, descriptor, config)?;
    Ok(decoder.build_struct_array(validity))
}

fn decode_rows<'a, A: BinaryArrayType<'a>>(
    array: A,
    descriptor: &MessageDescriptor,
    config: &PtarsConfig,
) -> Result<MessageDecoder, prost::DecodeError> {
    let mut decoder = MessageDecoder::new(descriptor, config);
    let policy = config.confluent_wire_policy;
    for i in 0..array.len() {
        if array.is_null(i) {
            decoder.decode_null_row();
        } else {
            let bytes = strip_confluent_prefix(array.value(i), policy)?;
            decoder.decode_row(bytes)?;
        }
    }
    Ok(decoder)
}

/// Convert DynamicMessage instances to a RecordBatch using the default configuration.
///
/// Each message is serialized to protobuf wire format, then decoded directly
/// into Arrow arrays.
pub fn messages_to_record_batch(
    messages: &[prost_reflect::DynamicMessage],
    message_descriptor: &MessageDescriptor,
) -> RecordBatch {
    messages_to_record_batch_with_config(messages, message_descriptor, &PtarsConfig::default())
}

/// Convert DynamicMessage instances to a RecordBatch using the specified configuration.
///
/// Each message is serialized to protobuf wire format, then decoded directly
/// into Arrow arrays.
pub fn messages_to_record_batch_with_config(
    messages: &[prost_reflect::DynamicMessage],
    message_descriptor: &MessageDescriptor,
    config: &PtarsConfig,
) -> RecordBatch {
    use arrow_array::builder::BinaryBuilder;
    use prost::Message;

    let mut bin_builder = BinaryBuilder::new();
    for msg in messages {
        bin_builder.append_value(msg.encode_to_vec());
    }
    let binary_array = bin_builder.finish();
    binary_array_to_record_batch_direct(&binary_array, message_descriptor, config)
        .expect("failed to decode messages")
}

/// Decode a BinaryArray into a vector of DynamicMessage.
///
/// Each element in the binary array is expected to be a serialized protobuf message.
/// Null values in the array result in default (empty) messages.
pub fn binary_array_to_messages(
    array: &BinaryArray,
    message_descriptor: &MessageDescriptor,
) -> Result<Vec<prost_reflect::DynamicMessage>, prost::DecodeError> {
    let mut messages = Vec::with_capacity(array.len());
    for i in 0..array.len() {
        let message = if array.is_null(i) {
            prost_reflect::DynamicMessage::new(message_descriptor.clone())
        } else {
            prost_reflect::DynamicMessage::decode(message_descriptor.clone(), array.value(i))?
        };
        messages.push(message);
    }
    Ok(messages)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_strip_confluent_prefix_raw() {
        let buf = b"\x00\x00\x00\x00\x01\x08\x96\x01";
        let result = strip_confluent_prefix(buf, ConfluentWirePolicy::Raw).unwrap();
        assert_eq!(result, buf);
    }

    #[test]
    fn test_strip_confluent_prefix_standard() {
        // magic byte + 4-byte schema ID + payload
        let buf = b"\x00\x00\x00\x00\x01\x08\x96\x01";
        let result = strip_confluent_prefix(buf, ConfluentWirePolicy::Standard).unwrap();
        assert_eq!(result, b"\x08\x96\x01");
    }

    #[test]
    fn test_strip_confluent_prefix_standard_too_short() {
        let buf = b"\x00\x01\x02";
        let result = strip_confluent_prefix(buf, ConfluentWirePolicy::Standard);
        assert!(result.is_err());
    }

    #[test]
    fn test_strip_confluent_prefix_protobuf_zero_indexes() {
        // magic byte + 4-byte schema ID + varint 0 (count=0) + payload
        let buf = b"\x00\x00\x00\x00\x01\x00\x08\x96\x01";
        let result = strip_confluent_prefix(buf, ConfluentWirePolicy::Protobuf).unwrap();
        assert_eq!(result, b"\x08\x96\x01");
    }

    #[test]
    fn test_strip_confluent_prefix_protobuf_one_index() {
        // magic byte + 4-byte schema ID + varint 1 (count=1) + varint 0 (index) + payload
        let buf = b"\x00\x00\x00\x00\x01\x01\x00\x08\x96\x01";
        let result = strip_confluent_prefix(buf, ConfluentWirePolicy::Protobuf).unwrap();
        assert_eq!(result, b"\x08\x96\x01");
    }

    #[test]
    fn test_strip_confluent_prefix_protobuf_two_indexes() {
        // magic byte + 4-byte schema ID + varint 2 (count) + varint 4 + varint 2 + payload
        let buf = b"\x00\x00\x00\x00\x01\x02\x04\x02\x08\x96\x01";
        let result = strip_confluent_prefix(buf, ConfluentWirePolicy::Protobuf).unwrap();
        assert_eq!(result, b"\x08\x96\x01");
    }

    #[test]
    fn test_strip_confluent_prefix_protobuf_too_short() {
        let buf = b"\x00\x01";
        let result = strip_confluent_prefix(buf, ConfluentWirePolicy::Protobuf);
        assert!(result.is_err());
    }

    /// Seconds for 9999-12-31T23:59:59Z — the "never" sentinel inventory feeds use for
    /// open-ended lifecycle dates; it used to panic the decoder mid-batch.
    const YEAR_9999: i64 = 253_402_300_799;
    /// Seconds for 0001-01-01T00:00:00Z — the far-past null-date sentinel.
    const YEAR_0001: i64 = -62_135_596_800;

    #[test]
    fn test_nanosecond_overflow_saturates_instead_of_panicking() {
        assert_eq!(
            convert_seconds_nanos_to_unit(YEAR_9999, 0, TimeUnit::Nanosecond),
            i64::MAX
        );
        assert_eq!(
            convert_seconds_nanos_to_unit(YEAR_0001, 0, TimeUnit::Nanosecond),
            i64::MIN
        );
    }

    #[test]
    fn test_coarser_units_represent_the_sentinels_exactly() {
        assert_eq!(
            convert_seconds_nanos_to_unit(YEAR_9999, 0, TimeUnit::Microsecond),
            YEAR_9999 * 1_000_000
        );
        assert_eq!(
            convert_seconds_nanos_to_unit(YEAR_0001, 0, TimeUnit::Millisecond),
            YEAR_0001 * 1_000
        );
        assert_eq!(
            convert_seconds_nanos_to_unit(YEAR_9999, 0, TimeUnit::Second),
            YEAR_9999
        );
    }

    #[test]
    fn test_ordinary_values_unchanged_by_the_saturating_path() {
        let secs = 1_786_608_000_i64; // 2026-08-13T00:00:00Z
        assert_eq!(
            convert_seconds_nanos_to_unit(secs, 123_456_789, TimeUnit::Nanosecond),
            secs * 1_000_000_000 + 123_456_789
        );
        assert_eq!(
            convert_seconds_nanos_to_unit(secs, 123_456_789, TimeUnit::Microsecond),
            secs * 1_000_000 + 123_456
        );
        // Negative durations carry negative nanos; truncation stays toward zero.
        assert_eq!(
            convert_seconds_nanos_to_unit(-5, -500_000_000, TimeUnit::Millisecond),
            -5_500
        );
    }

    #[test]
    fn test_partial_dates_normalise_instead_of_panicking() {
        let days = |y: i32, m: u32, d: u32| {
            chrono::NaiveDate::from_ymd_opt(y, m, d)
                .unwrap()
                .num_days_from_ce()
                - CE_OFFSET
        };
        assert_eq!(date_to_days_from_epoch(1970, 1, 1), 0);
        assert_eq!(date_to_days_from_epoch(2026, 3, 15), days(2026, 3, 15));
        // month/day "not significant" → first of the period
        assert_eq!(date_to_days_from_epoch(2026, 0, 0), days(2026, 1, 1));
        assert_eq!(date_to_days_from_epoch(2026, 3, 0), days(2026, 3, 1));
        // no year, or not a calendar date → epoch (never a panic)
        assert_eq!(date_to_days_from_epoch(0, 3, 15), 0);
        assert_eq!(date_to_days_from_epoch(0, 0, 0), 0);
        assert_eq!(date_to_days_from_epoch(2026, 2, 30), 0);
        assert_eq!(date_to_days_from_epoch(2026, 13, 1), 0);
        assert_eq!(date_to_days_from_epoch(2026, -1, 1), 0);
        assert_eq!(date_to_days_from_epoch(9999, 12, 31), days(9999, 12, 31));
        assert_eq!(date_to_days_from_epoch(1, 1, 1), days(1, 1, 1));
    }

    #[test]
    fn test_enum_names_borrow_declared_and_format_unknown() {
        use prost_reflect::prost_types::{
            EnumDescriptorProto, EnumValueDescriptorProto, FileDescriptorProto,
        };
        let file = FileDescriptorProto {
            name: Some("e.proto".to_string()),
            package: Some("t".to_string()),
            enum_type: vec![EnumDescriptorProto {
                name: Some("Color".to_string()),
                value: vec![
                    EnumValueDescriptorProto {
                        name: Some("UNSPECIFIED".to_string()),
                        number: Some(0),
                        ..Default::default()
                    },
                    EnumValueDescriptorProto {
                        name: Some("RED".to_string()),
                        number: Some(1),
                        ..Default::default()
                    },
                    EnumValueDescriptorProto {
                        name: Some("NEGATIVE".to_string()),
                        number: Some(-1),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut pool = prost_reflect::DescriptorPool::new();
        pool.add_file_descriptor_proto(file).unwrap();
        let names = EnumNames::new(&pool.get_enum_by_name("t.Color").unwrap());
        assert!(matches!(names.name(1), Cow::Borrowed("RED")));
        assert_eq!(names.name(-1), "NEGATIVE");
        assert_eq!(names.name(0), "UNSPECIFIED");
        assert!(matches!(names.name(999), Cow::Owned(ref s) if s == "999"));
    }
}
