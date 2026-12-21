//! Plan-only RFC 8785 JSON for the report's string, Boolean and safe integer
//! domain. The shared `serde_jcs` 0.1 formatter sorts encoded key bytes, not
//! UTF-16 units of decoded names. Existing ledger/approval digests stay stable.

use serde::Serialize;
use serde_json::Value;

use super::invalid;
use crate::error::{CatalogError, Result};
use crate::manifest::compute_manifest_hash;

const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

pub(super) fn plan_hash(value: &impl Serialize) -> Result<String> {
    Ok(compute_manifest_hash(&plan_bytes(value)?))
}

fn plan_bytes(value: &impl Serialize) -> Result<Vec<u8>> {
    let value = serde_json::to_value(value).map_err(|error| json_error(&error))?;
    let mut bytes = Vec::new();
    encode(&value, &mut bytes)?;
    Ok(bytes)
}

fn encode(value: &Value, bytes: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Object(object) => {
            let mut fields: Vec<_> = object.iter().collect();
            fields.sort_unstable_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            bytes.push(b'{');
            for (i, (key, child)) in fields.into_iter().enumerate() {
                if i != 0 {
                    bytes.push(b',');
                }
                serde_json::to_writer(&mut *bytes, key).map_err(|error| json_error(&error))?;
                bytes.push(b':');
                encode(child, bytes)?;
            }
            bytes.push(b'}');
        }
        Value::Array(array) => {
            bytes.push(b'[');
            for (i, child) in array.iter().enumerate() {
                if i != 0 {
                    bytes.push(b',');
                }
                encode(child, bytes)?;
            }
            bytes.push(b']');
        }
        Value::Number(number)
            if number.as_u64().is_none_or(|n| n > MAX_SAFE_INTEGER)
                && number
                    .as_i64()
                    .is_none_or(|n| n.unsigned_abs() > MAX_SAFE_INTEGER) =>
        {
            return Err(invalid(
                "plan contains a number outside the interoperable JSON integer range",
            ));
        }
        scalar => serde_json::to_writer(bytes, scalar).map_err(|error| json_error(&error))?,
    }
    Ok(())
}

pub(super) fn json_error(error: &serde_json::Error) -> CatalogError {
    CatalogError::Serialization {
        message: format!("canonical plan JSON: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_plan_orders_decoded_utf16_keys_recursively() -> Result<()> {
        let json = json!({"\u{e000}": 3, "𐀀": {"a": 2, "\n": 1}, "Z": 0});
        assert_eq!(
            plan_bytes(&json)?,
            "{\"Z\":0,\"𐀀\":{\"\\n\":1,\"a\":2},\"\u{e000}\":3}".as_bytes()
        );
        assert!(plan_bytes(&json!(MAX_SAFE_INTEGER + 1)).is_err());
        Ok(())
    }
}
