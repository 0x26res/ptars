//! Keeps parsed descriptors between calls: Polars calls an expression once per
//! batch, and passes the serialized descriptor every time.

use std::sync::{Arc, Mutex, PoisonError};

use polars::prelude::*;
use ptars::{ConfluentWirePolicy, EnumRepr, Handler, PtarsConfig};
use serde::Deserialize;
use serde_bytes::ByteBuf;

/// Number of handlers kept. The least recently used one is dropped first.
const CAPACITY: usize = 64;

/// Arguments of the expressions, sent by the Python package.
#[derive(Clone, Deserialize, PartialEq, Eq)]
pub struct Kwargs {
    /// Serialized `google.protobuf.FileDescriptorSet`, dependencies first.
    descriptor_set: ByteBuf,
    /// Full name of the message.
    message_name: String,
    /// How to decode messages. Not needed to encode them.
    #[serde(default)]
    options: Option<DecodeOptions>,
}

#[derive(Clone, Deserialize, PartialEq, Eq)]
struct DecodeOptions {
    timestamp_tz: Option<String>,
    timestamp_unit: Unit,
    duration_unit: Unit,
    enum_repr: Enum,
    confluent_wire_policy: WirePolicy,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Unit {
    Ms,
    Us,
    Ns,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Enum {
    Int32,
    String,
    Binary,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum WirePolicy {
    Raw,
    Standard,
    Protobuf,
}

impl From<Unit> for ptars::TimeUnit {
    fn from(unit: Unit) -> Self {
        match unit {
            Unit::Ms => Self::Millisecond,
            Unit::Us => Self::Microsecond,
            Unit::Ns => Self::Nanosecond,
        }
    }
}

impl Kwargs {
    fn config(&self) -> PtarsConfig {
        // Polars only has the large variants of these types.
        let config = PtarsConfig::default()
            .with_use_large_string(true)
            .with_use_large_binary(true)
            .with_use_large_list(true);
        let Some(options) = &self.options else {
            return config;
        };
        config
            .with_timestamp_tz(options.timestamp_tz.as_deref())
            .with_timestamp_unit(options.timestamp_unit.into())
            .with_duration_unit(options.duration_unit.into())
            .with_enum_repr(match options.enum_repr {
                Enum::Int32 => EnumRepr::Int32,
                Enum::String => EnumRepr::String,
                Enum::Binary => EnumRepr::Binary,
            })
            .with_confluent_wire_policy(match options.confluent_wire_policy {
                WirePolicy::Raw => ConfluentWirePolicy::Raw,
                WirePolicy::Standard => ConfluentWirePolicy::Standard,
                WirePolicy::Protobuf => ConfluentWirePolicy::Protobuf,
            })
    }

    /// The handler for these arguments, from the cache if possible.
    ///
    /// Entries are compared on the whole descriptor, not only the message name:
    /// two descriptor pools may define the same name differently.
    pub fn handler(&self) -> PolarsResult<Arc<Handler>> {
        // Most recently used last.
        static CACHE: Mutex<Vec<(Kwargs, Arc<Handler>)>> = Mutex::new(Vec::new());

        let mut cache = CACHE.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(index) = cache.iter().rposition(|(kwargs, _)| kwargs == self) {
            cache[index..].rotate_left(1);
            return Ok(cache[cache.len() - 1].1.clone());
        }
        let handler = Handler::try_new(&self.descriptor_set, &self.message_name, self.config())
            .map_err(|e| polars_err!(ComputeError: "invalid protobuf descriptor: {e}"))?;
        let handler = Arc::new(handler);
        if cache.len() == CAPACITY {
            cache.remove(0);
        }
        cache.push((self.clone(), handler.clone()));
        Ok(handler)
    }
}
