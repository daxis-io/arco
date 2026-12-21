//! Scratch writes through one single-attempt client, with paired existing keys.
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, UpdateVersion, path::Path};
use serde_json::{Value, json};
use std::time::Instant;

const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];
const LABELS: [&str; 3] = ["overwrite", "create-only", "compare-and-swap"];

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct PayloadPlan {
    sizes: [usize; 3],
}

/// Only bounded, distinct sizes enter the transport fixture, before any request.
pub(super) fn payload_sizes(input: Option<&str>) -> Result<[usize; 3], Box<dyn std::error::Error>> {
    let sizes = match input {
        None => [4096, 65536, 262144],
        Some(input) if input.len() <= 128 => serde_json::from_str::<PayloadPlan>(input)?.sizes,
        Some(_) => return Err("payload plan exceeds byte bound".into()),
    };
    validate_sizes(sizes)
}

fn validate_sizes(sizes: [usize; 3]) -> Result<[usize; 3], Box<dyn std::error::Error>> {
    if sizes.iter().any(|size| !(16..=262144).contains(size))
        || sizes.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err("three increasing payload sizes in 16..=262144 required".into());
    }
    Ok(sizes)
}

pub(super) async fn run(
    store: &dyn ObjectStore,
    root: &str,
    sizes: [usize; 3],
) -> Result<Value, Box<dyn std::error::Error>> {
    // Keep this seam safe even when a caller bypasses the CLI parser.
    let sizes = validate_sizes(sizes)?;
    let mut samples = Vec::new();
    for (block, size_order) in ORDERS.iter().enumerate() {
        // Every payload occupies each ordinal position twice across the six blocks.
        for (size_position, &size_slot) in size_order.iter().enumerate() {
            let size = sizes[size_slot];
            let paths = [
                Path::from(format!("{root}/paired/{size}/{block}/a.bin")),
                Path::from(format!("{root}/paired/{size}/{block}/b.bin")),
            ];
            let bytes = bytes::Bytes::from(vec![42; size]);
            super::phase("paired-prime");
            let mut versions = Vec::new();
            for path in &paths {
                let result = store
                    .put_opts(path, bytes.clone().into(), PutMode::Create.into())
                    .await?;
                versions.push(UpdateVersion {
                    e_tag: result.e_tag,
                    version: result.version,
                });
            }
            for trial in 0..6 {
                // Rotate all permutations; swap which existing key receives each mode.
                let order = ORDERS[(trial + block) % ORDERS.len()];
                for operation in order {
                    let slot = (trial + block + usize::from(operation == 2)) % 2;
                    let path = if operation == 1 {
                        Path::from(format!("{root}/paired/{size}/{block}/create-{trial}.bin"))
                    } else {
                        paths[slot].clone()
                    };
                    let mode = match operation {
                        0 => PutMode::Overwrite,
                        1 => PutMode::Create,
                        _ => PutMode::Update(versions[slot].clone()),
                    };
                    let mut body = vec![42; size];
                    body[..8].copy_from_slice(&(trial as u64).to_be_bytes());
                    body[8] = operation as u8;
                    let body = bytes::Bytes::from(body);
                    super::phase(&format!(
                        "paired-{size}-{block}-{trial}-{}",
                        LABELS[operation]
                    ));
                    let start = Instant::now();
                    let result = store
                        .put_opts(&path, body.clone().into(), PutOptions::from(mode))
                        .await?;
                    let elapsed = start.elapsed().as_nanos();
                    if result.e_tag.as_deref().is_none_or(str::is_empty) {
                        return Err("missing PUT ETag".into());
                    }
                    if operation != 1 {
                        versions[slot] = UpdateVersion {
                            e_tag: result.e_tag,
                            version: result.version,
                        };
                    }
                    samples.push(json!({"bytes":size,"block":block,"size_position":size_position,"trial":trial,"operation":LABELS[operation],"key_slot":if operation==1 {None} else {Some(slot)},"elapsed_ns":elapsed}));
                    super::phase("paired-readback");
                    if store.get(&path).await?.bytes().await? != body {
                        return Err("scratch readback mismatch".into());
                    }
                }
            }
            // Negative control: stale ETag must refuse replacement of an existing key.
            super::phase("paired-negative");
            let stale = PutMode::Update(UpdateVersion {
                e_tag: Some("\"stale\"".into()),
                version: None,
            });
            if !matches!(
                store
                    .put_opts(&paths[0], bytes.clone().into(), stale.into())
                    .await,
                Err(object_store::Error::Precondition { .. })
            ) {
                return Err("stale CAS did not refuse".into());
            }
        }
    }
    Ok(
        json!({"sizes":sizes,"samples":samples,"scope":"scratch objects; one client; paired existing keys; balanced size and operation order; readbacks outside timers; no TLS/upload decomposition"}),
    )
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn paired_controls_cover_sizes_modes_positions_and_real_cas_refusal() {
        let result = super::run(
            &object_store::memory::InMemory::new(),
            "owned",
            [4096, 65536, 262144],
        )
        .await
        .unwrap();
        let rows = result["samples"].as_array().unwrap();
        assert_eq!(rows.len(), 324);
        for bytes in [4096, 65536, 262144] {
            for mode in super::LABELS {
                let chosen: Vec<_> = rows
                    .iter()
                    .filter(|r| r["bytes"] == bytes && r["operation"] == mode)
                    .collect();
                assert_eq!(chosen.len(), 36);
                for position in 0..3 {
                    assert_eq!(
                        chosen
                            .iter()
                            .filter(|r| r["size_position"] == position)
                            .count(),
                        12
                    );
                }
                if mode != "create-only" {
                    for slot in [0, 1] {
                        assert_eq!(chosen.iter().filter(|r| r["key_slot"] == slot).count(), 18);
                    }
                }
            }
        }
    }

    #[test]
    fn payload_plans_reject_unbounded_or_ambiguous_inputs() {
        assert_eq!(super::payload_sizes(None).unwrap(), [4096, 65536, 262144]);
        assert_eq!(
            super::payload_sizes(Some(r#"{"sizes":[50785,88383,173587]}"#)).unwrap(),
            [50785, 88383, 173587]
        );
        for bad in [
            r#"{"sizes":[0,32,64]}"#,
            r#"{"sizes":[16,32,262145]}"#,
            r#"{"sizes":[32,16,64]}"#,
            r#"{"sizes":[16,16,64]}"#,
            r#"{"sizes":[16,32]}"#,
            r#"{"sizes":[16,32,64,128]}"#,
            r#"{"sizes":[16,32,64],"ignored":true}"#,
        ] {
            assert!(super::payload_sizes(Some(bad)).is_err());
        }
        assert!(super::payload_sizes(Some(&" ".repeat(129))).is_err());
    }

    #[tokio::test]
    async fn custom_payloads_retain_readbacks_and_all_size_positions() {
        let result = super::run(
            &object_store::memory::InMemory::new(),
            "custom",
            [17, 33, 65],
        )
        .await
        .unwrap();
        assert_eq!(result["sizes"], serde_json::json!([17, 33, 65]));
        assert_eq!(result["samples"].as_array().unwrap().len(), 324);
        for size in [17, 33, 65] {
            for position in 0..3 {
                assert_eq!(
                    result["samples"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter(|s| s["bytes"] == size && s["size_position"] == position)
                        .count(),
                    36
                );
            }
        }
        assert!(
            super::run(&object_store::memory::InMemory::new(), "invalid", [1, 2, 3])
                .await
                .is_err()
        );
    }
}
