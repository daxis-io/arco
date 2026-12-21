//! Preserve format-9 digest bytes without copying rows or buffering the whole JSON.
use std::io::{BufWriter, Write};

use serde::{Serialize, Serializer};

use super::{CatalogError, Digest, ReplayState, Result, Sha256};

#[derive(Serialize)]
struct State<'a> {
    logical_sequence: u64,
    entries: Entries<'a>,
    outbox: Outbox<'a>,
}

struct Entries<'a>(&'a ReplayState);
struct Outbox<'a>(&'a ReplayState);

#[derive(Serialize)]
struct Entry<'a> {
    key: &'a [u8],
    generation: u64,
    value: Option<&'a [u8]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at_ms: Option<i64>,
}

#[derive(Serialize)]
struct OutboxEntry<'a> {
    record_id: &'a str,
    payload: &'a [u8],
    origin_sequence: Option<u64>,
}

impl Serialize for Entries<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.kv.iter().map(|(key, value)| Entry {
            key,
            generation: value.generation,
            value: (!value.tombstone).then_some(value.bytes.as_ref()),
            expires_at_ms: value.expires_at_ms,
        }))
    }
}

impl Serialize for Outbox<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.outbox.iter().map(|record| OutboxEntry {
            record_id: &record.record_id,
            payload: &record.payload,
            origin_sequence: record.origin_sequence,
        }))
    }
}

struct HashWriter {
    hash: Sha256,
    bytes: usize,
}

impl Write for HashWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.hash.update(bytes);
        self.bytes += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) fn checksum(state: &ReplayState) -> Result<String> {
    let value = State {
        logical_sequence: state.logical_sequence,
        entries: Entries(state),
        outbox: Outbox(state),
    };
    let mut output = HashWriter {
        hash: Sha256::new(),
        bytes: 0,
    };
    // Batch the serializer's small writes before hashing; scratch stays fixed-size.
    let mut buffered = BufWriter::with_capacity(64 * 1024, &mut output);
    serde_json::to_writer(&mut buffered, &value).map_err(|error| CatalogError::Serialization {
        message: format!("failed to serialize control MVP replay digest: {error}"),
    })?;
    buffered
        .flush()
        .map_err(|error| CatalogError::Serialization {
            message: format!("failed to flush control MVP replay digest: {error}"),
        })?;
    drop(buffered);
    #[cfg(any(test, feature = "test-utils"))]
    super::record_sha256_work(output.bytes);
    #[cfg(feature = "test-utils")]
    super::cost::record(12, output.bytes);
    Ok(hex::encode(output.hash.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state_store::control_mvp::{
        ControlMvpOutboxStateEntry, ControlMvpProjectionOutboxRecord, ReplayStateDigest,
        ReplayStateDigestEntry, StoredValue, sha256_hex,
    };
    use bytes::Bytes;

    fn legacy(state: &ReplayState) -> ReplayStateDigest {
        ReplayStateDigest {
            logical_sequence: state.logical_sequence,
            entries: state
                .kv
                .iter()
                .map(|(key, value)| ReplayStateDigestEntry {
                    key: key.clone(),
                    generation: value.generation,
                    value: (!value.tombstone).then(|| value.bytes.to_vec()),
                    expires_at_ms: value.expires_at_ms,
                })
                .collect(),
            outbox: state
                .outbox
                .iter()
                .map(ControlMvpOutboxStateEntry::from_record)
                .collect(),
        }
    }

    #[test]
    fn streaming_preserves_legacy_json_and_checksum_for_every_byte_and_hint() {
        let mut state = ReplayState {
            logical_sequence: u64::MAX,
            ..Default::default()
        };
        for i in 0..256_u16 {
            state.kv.insert(
                i.to_be_bytes().to_vec(),
                StoredValue {
                    bytes: Bytes::from(vec![u8::try_from(i).unwrap(); usize::from(i)]),
                    generation: u64::from(i),
                    tombstone: i % 3 == 0,
                    expires_at_ms: match i % 4 {
                        0 => None,
                        1 => Some(i64::MIN),
                        2 => Some(0),
                        _ => Some(i64::MAX),
                    },
                },
            );
        }
        for (payload, origin) in [(vec![], None), ((0..=255).collect(), Some(u64::MAX))] {
            let mut record =
                ControlMvpProjectionOutboxRecord::new("escaped-\"-雪", Bytes::from(payload));
            record.origin_sequence = origin;
            state.outbox.push(record);
        }
        for state in [&ReplayState::default(), &state] {
            let bytes = serde_json::to_vec(&legacy(state)).unwrap();
            let borrowed = State {
                logical_sequence: state.logical_sequence,
                entries: Entries(state),
                outbox: Outbox(state),
            };
            assert_eq!(serde_json::to_vec(&borrowed).unwrap(), bytes);
            assert_eq!(state.checksum().unwrap(), sha256_hex(&bytes));
        }
    }

    #[cfg(feature = "test-utils")]
    #[test]
    fn checksum_scratch_allocation_stays_bounded_as_state_grows() {
        for rows in [100_u64, 10_000] {
            let mut state = ReplayState::default();
            for i in 0..rows {
                state.kv.insert(
                    i.to_be_bytes().to_vec(),
                    StoredValue {
                        bytes: Bytes::from(vec![255; 256]),
                        generation: i,
                        tombstone: false,
                        expires_at_ms: None,
                    },
                );
            }
            let expected = sha256_hex(&serde_json::to_vec(&legacy(&state)).unwrap());
            let mut result = None;
            let allocation = allocation_counter::measure(|| result = Some(state.checksum()));
            assert_eq!(result.unwrap().unwrap(), expected);
            let mut original = None;
            let baseline = allocation_counter::measure(|| {
                original = Some(sha256_hex(&serde_json::to_vec(&legacy(&state)).unwrap()));
            });
            assert_eq!(original.unwrap(), expected);
            assert!(
                allocation.bytes_total < 128 * 1024,
                "{rows} rows: {allocation:?}"
            );
            assert!(allocation.bytes_total < baseline.bytes_total);
            println!(
                "rows={rows} legacy_allocation_bytes={} streamed_allocation_bytes={}",
                baseline.bytes_total, allocation.bytes_total
            );
        }
    }

    #[test]
    #[ignore = "paired release diagnostic; includes checksum construction, serialization and hashing"]
    fn paired_checksum_cpu() {
        use std::hint::black_box;
        use std::time::Instant;

        let mut samples = Vec::new();
        for rows in [100_u64, 1_000, 10_000] {
            let mut state = ReplayState::default();
            for i in 0..rows {
                state.kv.insert(
                    i.to_be_bytes().to_vec(),
                    StoredValue {
                        bytes: Bytes::from(vec![255; 256]),
                        generation: i,
                        tombstone: i % 7 == 0,
                        expires_at_ms: (i % 3 == 0).then_some(123_456),
                    },
                );
            }
            state.outbox.push(ControlMvpProjectionOutboxRecord::new(
                "audit",
                Bytes::from(vec![42; 1024]),
            ));
            let previous =
                |state: &ReplayState| sha256_hex(&serde_json::to_vec(&legacy(state)).unwrap());
            let expected = previous(&state);
            assert_eq!(checksum(&state).unwrap(), expected);
            let legacy_capture = super::super::cost::NativeCapture::begin();
            assert_eq!(previous(&state), expected);
            let legacy_work = legacy_capture.finish();
            let streamed_capture = super::super::cost::NativeCapture::begin();
            assert_eq!(checksum(&state).unwrap(), expected);
            let streamed_work = streamed_capture.finish();
            let serialized_bytes = serde_json::to_vec(&legacy(&state)).unwrap().len();
            assert!(!legacy_work.overflow && !streamed_work.overflow);
            assert_eq!(
                &legacy_work.slots[..2],
                &[1, u64::try_from(serialized_bytes).unwrap()]
            );
            assert_eq!(&legacy_work.slots[..2], &streamed_work.slots[..2]);
            for _ in 0..10 {
                black_box(previous(black_box(&state)));
                black_box(checksum(black_box(&state)).unwrap());
            }
            let iterations = if rows == 10_000 { 4 } else { 16 };
            let mut blocks = Vec::new();
            for block in 0..20 {
                let mut ns = [0_u128; 2];
                for lane in if block % 2 == 0 { [0, 1] } else { [1, 0] } {
                    let started = Instant::now();
                    for _ in 0..iterations {
                        black_box(if lane == 0 {
                            previous(black_box(&state))
                        } else {
                            checksum(black_box(&state)).unwrap()
                        });
                    }
                    ns[lane] = started.elapsed().as_nanos();
                }
                blocks.push(serde_json::json!({"block":block,"legacy_ns":ns[0],"streamed_ns":ns[1],"iterations":iterations}));
            }
            assert_eq!(checksum(&state).unwrap(), expected);
            samples.push(serde_json::json!({"rows":rows,"serialized_bytes":serialized_bytes,"legacy_hash_work":&legacy_work.slots[..2],"streamed_hash_work":&streamed_work.slots[..2],"blocks":blocks}));
        }
        let report = serde_json::json!({"profile":if cfg!(debug_assertions) {"debug"} else {"release"},
            "test_utils":cfg!(feature = "test-utils"),"scope":"same-process alternating checksum construction/serialization/hash; no provider or complete-command latency claim",
            "baseline":"legacy owned digest and full JSON buffer", "candidate":"borrowed digest and 64KiB streaming buffer",
            "samples":samples});
        if let Ok(path) = std::env::var("ARCO_CHECKSUM_CPU_REPORT") {
            std::fs::write(path, serde_json::to_vec_pretty(&report).unwrap()).unwrap();
        }
    }
}
