//! Canonical padded byte strings; encoded bounds precede base64 decoding.
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub(crate) fn encode(bytes: &[u8]) -> String {
    STANDARD.encode(bytes)
}
pub(crate) fn decode(text: &str, limit: usize) -> crate::Result<Vec<u8>> {
    if text.len() > limit.div_ceil(3) * 4 {
        return Err(crate::invalid("encoded byte string bound"));
    }
    let bytes = STANDARD
        .decode(text)
        .map_err(|_| crate::invalid("noncanonical byte string"))?;
    if bytes.len() > limit {
        return Err(crate::invalid("decoded byte string bound"));
    }
    Ok(bytes)
}
pub(crate) fn serialize<S: Serializer>(
    value: &Option<Vec<u8>>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    value
        .as_ref()
        .map(|bytes| encode(bytes))
        .serialize(serializer)
}
pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Vec<u8>>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|text| decode(&text, crate::index::MAX_VALUE_BYTES).map_err(serde::de::Error::custom))
        .transpose()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    #[test]
    fn canonical_and_bounded_byte_strings() {
        assert_eq!(decode("AP8=", 2).unwrap(), [0, 255]);
        assert!(decode("AP8=", 1).is_err());
        for bad in ["AP9=", "AP8", "AP8=\n", "00ff", "AP8==="] {
            assert!(decode(bad, 2).is_err(), "{bad}");
        }
        for bytes in [vec![], (0..=255).collect(), vec![255; 2048]] {
            assert_eq!(decode(&encode(&bytes), bytes.len()).unwrap(), bytes);
        }
    }
}
