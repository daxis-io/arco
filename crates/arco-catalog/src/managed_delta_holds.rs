//! Version 1 records of the bounded managed Delta hold set.
//!
//! ADR-051 and its accepted format define the fields, limits and reasons.
//! These functions decode, validate and build values. None of them reads or writes storage.
//! `load` is the exception: it reads the selected set for every collector.
//!
//! Code that builds or encodes records is compiled for tests only, because nothing may
//! create a hold, an enrollment or a hold set yet.

mod barrier;
mod enrollment;
pub mod load;
mod root;
pub mod time;
#[cfg(test)]
mod transition;

#[cfg(test)]
pub mod tests;

use arco_core::canonical_json::to_canonical_bytes;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use ulid::Ulid;

use crate::error::{CatalogError, Result};

/// No snapshot, export or restore may carry anything below this prefix.
pub const HOLD_RECORD_PREFIX: &str = "retention/managed-delta-holds/";
/// The selected hold set of one enrolled workspace.
pub const HOLD_SET_PATH: &str = "retention/managed-delta-holds/v1/current.json";
/// The create-only enrollment record beside it.
pub const ENROLLMENT_PATH: &str = "retention/managed-delta-holds/v1/enrollment.json";

/// The newest record versions that this build reads.
pub const ENROLLMENT_VERSION: u32 = 1;
pub const HOLD_SET_VERSION: u32 = 1;

/// Name of the canonical encoder in every record.
pub const ENCODER: &str = "arco.canonical-json.v1";
/// Changing any limit or window below needs a new policy version.
pub const POLICY_VERSION: u32 = 1;

/// Largest integer that every JSON consumer represents exactly.
pub const MAX_INTEGER: u64 = (1 << 53) - 1;
pub const MAX_ENROLLMENT_BYTES: usize = 4 * 1024;
pub const MAX_HOLD_SET_BYTES: usize = 1024 * 1024;
pub const MAX_BATCH_MEMBERS: usize = 32;
pub const MAX_RENEWAL_RECEIPTS: usize = 2;
pub const SPARE_SLOTS: usize = 16;

pub const FLOW_LIFETIME_MS: u64 = 5 * 60 * 1000;
pub const MIN_NAMED_LIFETIME_MS: u64 = 15 * 60 * 1000;
pub const MAX_NAMED_LIFETIME_MS: u64 = 7 * 24 * 60 * 60 * 1000;
pub const KEY_WINDOW_MS: u64 = 10 * 60 * 1000;
#[cfg(test)]
pub const RECEIPT_TAIL_MS: u64 = 5 * 60 * 1000;
pub const CLOCK_UNCERTAINTY_MS: u64 = 2000;

/// What one owner kind may use. Kinds never lend to each other.
pub struct Share {
    pub(crate) holds: usize,
    pub(crate) slots: usize,
    pub(crate) descriptors: usize,
    pub(crate) descriptor_bytes: usize,
    pub(crate) paths: usize,
}

pub const FLOW_SHARE: Share = Share {
    holds: 192,
    slots: 496,
    descriptors: 64,
    descriptor_bytes: 256 * 1024,
    paths: 256,
};

pub const NAMED_SHARE: Share = Share {
    holds: 64,
    slots: 256,
    descriptors: 64,
    descriptor_bytes: 256 * 1024,
    paths: 256,
};

fn invalid(message: impl Into<String>) -> CatalogError {
    CatalogError::Validation {
        message: message.into(),
    }
}

/// Fails with `message` unless `condition` holds.
pub fn require(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(invalid(message))
    }
}

/// Checks a time or generation that is about to be stored.
pub fn portable(value: Option<u64>) -> Result<u64> {
    value
        .filter(|value| *value <= MAX_INTEGER)
        .ok_or_else(|| invalid("a stored time or generation is above 2^53 - 1"))
}

pub fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

pub fn is_ulid(value: &str) -> bool {
    Ulid::from_string(value).is_ok_and(|parsed| parsed.to_string() == value)
}

pub fn canonical<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    to_canonical_bytes(value).map_err(|error| CatalogError::Serialization {
        message: format!("managed Delta hold record has no canonical form: {error}"),
    })
}

/// Encodes within a byte limit and the shared integer range.
pub fn encode_canonical<T: Serialize>(value: &T, limit: usize) -> Result<Vec<u8>> {
    let tree = serde_json::to_value(value).map_err(|error| CatalogError::Serialization {
        message: format!("managed Delta hold record cannot be encoded: {error}"),
    })?;
    require(
        has_portable_integers(&tree),
        "managed Delta hold record has a number outside 0 to 2^53 - 1",
    )?;
    let bytes = canonical(&tree)?;
    require(
        bytes.len() <= limit,
        "managed Delta hold record exceeds its byte limit",
    )?;
    Ok(bytes)
}

/// Accepts only the exact canonical bytes of a complete record.
///
/// Comparing with a fresh encoding also rejects missing nullable fields, duplicate
/// keys inside open objects, other key orders and whitespace.
pub fn decode_canonical<T: DeserializeOwned + Serialize>(bytes: &[u8], limit: usize) -> Result<T> {
    require(
        bytes.len() <= limit,
        "managed Delta hold record exceeds its byte limit",
    )?;
    let value: T = serde_json::from_slice(bytes).map_err(|error| CatalogError::Serialization {
        message: format!("managed Delta hold record cannot be decoded: {error}"),
    })?;
    require(
        encode_canonical(&value, limit)? == bytes,
        "managed Delta hold record is not canonical",
    )?;
    Ok(value)
}

/// Whether every number is an integer that each JSON consumer represents exactly.
pub fn has_portable_integers(value: &Value) -> bool {
    match value {
        Value::Number(number) => number.as_u64().is_some_and(|number| number <= MAX_INTEGER),
        Value::Array(items) => items.iter().all(has_portable_integers),
        Value::Object(fields) => fields.values().all(has_portable_integers),
        Value::Null | Value::Bool(_) | Value::String(_) => true,
    }
}
