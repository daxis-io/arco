use std::sync::Arc;

use arco_core::storage::{MemoryBackend, WritePrecondition};
use bytes::Bytes;
use uuid::Uuid;

use super::*;

const FROZEN: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/metadata-corpus"
);
const UPGRADE: &[u8] =
    include_bytes!("../../tests/fixtures/metadata-corpus/commit-upgrade-to-v3.metadata.json");
const PREDECESSOR: &[u8] =
    include_bytes!("../../tests/fixtures/metadata-corpus/create-for-upgrade.metadata.json");

fn context_and_storage() -> (IcebergRequestContext, ScopedStorage) {
    let ctx = IcebergRequestContext {
        tenant: "acme".to_string(),
        workspace: "analytics".to_string(),
        request_id: "test".to_string(),
        idempotency_key: None,
        user_id: None,
    };
    let storage = ctx
        .scoped_storage(Arc::new(MemoryBackend::new()))
        .expect("scope");
    (ctx, storage)
}

fn frozen(name: &str) -> Value {
    let bytes = std::fs::read(format!("{FROZEN}/{name}.metadata.json")).expect("fixture");
    serde_json::from_slice(&bytes).expect("metadata JSON")
}

async fn put(storage: &ScopedStorage, ctx: &IcebergRequestContext, location: &str, bytes: Bytes) {
    let path = resolve_metadata_path(location, &ctx.tenant, &ctx.workspace).expect("path");
    storage
        .put_raw(&path, bytes, WritePrecondition::None)
        .await
        .expect("fixture write");
}

fn effective(pointer: &IcebergTablePointer) -> EffectivePointer {
    EffectivePointer {
        metadata_location: pointer.current_metadata_location.clone(),
        snapshot_id: pointer.current_snapshot_id,
        last_sequence_number: pointer.last_sequence_number,
        is_pending: false,
    }
}

#[tokio::test]
async fn frozen_corpus_preserves_legacy_wire_output_and_checks_v3_lineage() {
    let (ctx, storage) = context_and_storage();
    let mut count = 0;
    for entry in std::fs::read_dir(FROZEN).expect("corpus directory") {
        let path = entry.expect("directory entry").path();
        let Some(name) = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(".metadata.json"))
        else {
            continue;
        };
        count += 1;
        let bytes = Bytes::from(std::fs::read(&path).expect("frozen input"));
        let raw: Value = serde_json::from_slice(&bytes).expect("JSON");
        let uuid: Uuid = serde_json::from_value(raw["table-uuid"].clone()).expect("table UUID");
        let location = format!(
            "{}/metadata/{name}.metadata.json",
            raw["location"].as_str().unwrap()
        );
        let mut pointer = IcebergTablePointer::new(uuid, location.clone());
        if name == "commit-upgrade-to-v3" {
            let previous = raw["metadata-log"][0]["metadata-file"].as_str().unwrap();
            put(&storage, &ctx, previous, Bytes::from_static(PREDECESSOR)).await;
            pointer.previous_metadata_location = Some(previous.to_string());
            pointer.last_sequence_number = 1;
        }
        put(&storage, &ctx, &location, bytes.clone()).await;

        let prior: TableMetadata = serde_json::from_slice(&bytes).expect("pre-F7 REST reader");
        assert_eq!(serde_json::to_value(prior).unwrap(), raw, "{name}");
        let upstream_rejects = matches!(
            name,
            "register-v3" | "register-schemaless" | "commit-empty-summary" | "commit-upgrade-to-v3"
        );
        assert_eq!(
            serde_json::from_slice::<IcebergMetadata>(&bytes).is_err(),
            upstream_rejects,
            "{name}"
        );

        let result = load_metadata(&storage, &ctx, &pointer, &effective(&pointer)).await;
        match name {
            "register-v3" => {
                assert!(
                    matches!(result, Err(IcebergError::Internal { .. })),
                    "{name}"
                );
            }
            "commit-upgrade-to-v3" => {
                let normalized = result.expect("verified empty v2-to-v3 upgrade");
                assert_eq!(normalized.extra.get("next-row-id"), Some(&json!(0)));
            }
            _ => assert_eq!(
                serde_json::to_value(result.unwrap_or_else(|err| panic!("{name}: {err}")))
                    .expect("response"),
                raw,
                "{name}",
            ),
        }

        let path = resolve_metadata_path(&location, &ctx.tenant, &ctx.workspace).expect("path");
        assert_eq!(storage.get_raw(&path).await.expect("still readable"), bytes);
    }
    assert_eq!(
        count, 21,
        "exercise every frozen input, including the valid control"
    );
}

#[tokio::test]
async fn empty_v3_without_authoritative_upgrade_evidence_fails_closed() {
    let (ctx, storage) = context_and_storage();
    let upgrade: TableMetadata = serde_json::from_slice(UPGRADE).expect("historical metadata");
    let location = format!("{}/metadata/1-test.metadata.json", upgrade.location);
    let [log] = upgrade.metadata_log.as_slice() else {
        panic!("historical upgrade must have a predecessor");
    };
    put(&storage, &ctx, &location, Bytes::from_static(UPGRADE)).await;

    let mut pointer = IcebergTablePointer::new(*upgrade.table_uuid.as_uuid(), location);
    pointer.last_sequence_number = 1;
    assert!(
        load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
            .await
            .is_err()
    );

    pointer.previous_metadata_location = Some(log.metadata_file.clone());
    assert!(
        load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
            .await
            .is_err()
    );

    let mut wrong_predecessor = frozen("create-for-upgrade");
    wrong_predecessor["properties"] = json!({"owner": "different"});
    put(
        &storage,
        &ctx,
        &log.metadata_file,
        Bytes::from(wrong_predecessor.to_string()),
    )
    .await;
    assert!(
        load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
            .await
            .is_err()
    );

    put(
        &storage,
        &ctx,
        &log.metadata_file,
        Bytes::from_static(PREDECESSOR),
    )
    .await;
    pointer.table_uuid = Uuid::new_v4();
    assert!(
        load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn reads_upstream_output_with_f7_omissions_without_changing_writer_decode() {
    let (ctx, storage) = context_and_storage();
    let mut v3 = frozen("register-v3");
    v3["next-row-id"] = json!(10);
    v3["snapshots"][0]["first-row-id"] = json!(0);
    v3["snapshots"][0]["added-rows"] = json!(10);
    v3["schemas"][0]["fields"][2]["initial-default"] = json!("unknown");

    for input in [frozen("register-v1"), frozen("create-unpartitioned"), v3] {
        let modern: IcebergMetadata =
            serde_json::from_value(input.clone()).expect("upstream input");
        let bytes = Bytes::from(serde_json::to_vec(&modern).expect("upstream output"));
        let wire: Value = serde_json::from_slice(&bytes).expect("wire JSON");
        assert!(wire.get("metadata-log").is_none());
        assert!(serde_json::from_slice::<TableMetadata>(&bytes).is_err());
        let location = format!("{}/metadata/modern.metadata.json", modern.location());
        let pointer = IcebergTablePointer::new(modern.uuid(), location.clone());
        put(&storage, &ctx, &location, bytes).await;

        let parsed = load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
            .await
            .expect("normal load reads upstream output");
        assert_eq!(
            i64::from(parsed.format_version),
            input["format-version"].as_i64().unwrap()
        );
        assert!(parsed.metadata_log.is_empty());
        if parsed.format_version == 3 {
            assert_eq!(parsed.extra.get("next-row-id"), Some(&json!(10)));
            let [snapshot] = parsed.snapshots.as_slice() else {
                panic!("modern v3 must retain its snapshot");
            };
            assert_eq!(snapshot.extra.get("first-row-id"), Some(&json!(0)));
            assert_eq!(snapshot.extra.get("added-rows"), Some(&json!(10)));
            assert_eq!(
                serde_json::to_value(&parsed.schemas).unwrap(),
                wire["schemas"]
            );
        }
    }
}

#[tokio::test]
async fn rejects_malformed_and_out_of_contract_metadata() {
    let (ctx, storage) = context_and_storage();
    let location = "warehouse/bad/metadata/00001.metadata.json";
    let upgrade: Value = serde_json::from_slice(UPGRADE).expect("upgrade");
    let uuid: Uuid = serde_json::from_value(upgrade["table-uuid"].clone()).unwrap();
    let pointer = IcebergTablePointer::new(uuid, location.to_string());
    let invalid_fields = [
        ("format-version", json!(4)),
        ("schemas", Value::Null),
        ("last-sequence-number", Value::Null),
        ("snapshots", Value::Null),
        ("next-row-id", Value::Null),
        ("next-row-id", json!("0")),
        ("next-row-id", json!(-1)),
        ("next-row-id", json!(u64::MAX)),
    ];
    for (key, value) in invalid_fields {
        let mut invalid = upgrade.clone();
        invalid["next-row-id"] = json!(0);
        invalid[key] = value;
        put(&storage, &ctx, location, Bytes::from(invalid.to_string())).await;
        assert!(
            load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
                .await
                .is_err(),
            "{key}"
        );
    }
    let mut invalid = frozen("register-v3");
    invalid["table-uuid"] = json!(uuid);
    invalid["next-row-id"] = json!(1);
    invalid["snapshots"][0]["first-row-id"] = json!(0);
    for added_rows in [Value::Null, json!(2)] {
        invalid["snapshots"][0]["added-rows"] = added_rows;
        put(&storage, &ctx, location, Bytes::from(invalid.to_string())).await;
        assert!(
            load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
                .await
                .is_err()
        );
    }

    put(
        &storage,
        &ctx,
        location,
        Bytes::from_static(b"{\"format-version\":3,"),
    )
    .await;
    assert!(
        load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
            .await
            .is_err()
    );
}

#[tokio::test]
async fn f7_projection_preserves_duplicate_key_rejection() {
    let (ctx, storage) = context_and_storage();
    let location = "warehouse/duplicate/metadata/00001.metadata.json";
    let mut v1 = frozen("register-v1");
    v1.as_object_mut().unwrap().remove("metadata-log");
    let uuid = serde_json::from_value(v1["table-uuid"].clone()).unwrap();
    let pointer = IcebergTablePointer::new(uuid, location.to_string());
    let valid = v1.to_string();
    assert!(serde_json::from_str::<TableMetadata>(&valid).is_err());
    assert!(serde_json::from_str::<IcebergMetadata>(&valid).is_ok());
    put(&storage, &ctx, location, Bytes::from(valid.clone())).await;
    assert!(
        load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
            .await
            .is_ok()
    );

    // v1 iceberg-rust ignores refs, but the Arco wire reader must detect both keys.
    assert!(v1.get("refs").is_some());
    let duplicate = append_fields(valid.as_bytes(), [("refs", "{}")]).unwrap();
    assert!(serde_json::from_slice::<IcebergMetadata>(&duplicate).is_ok());
    let err = serde_json::from_slice::<TableMetadata>(&duplicate).unwrap_err();
    assert!(err.to_string().contains("duplicate field `refs`"));
    put(&storage, &ctx, location, Bytes::from(duplicate)).await;
    let err = load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
        .await
        .unwrap_err();
    assert!(err.message().contains("duplicate field `refs`"));
}

#[tokio::test]
async fn distinguishes_missing_predecessor_from_storage_failure() {
    use arco_test_utils::storage::{StorageOp, TracingMemoryBackend};

    let (ctx, _) = context_and_storage();
    let backend = Arc::new(TracingMemoryBackend::new());
    let storage = ctx.scoped_storage(backend.clone()).unwrap();
    let upgrade: TableMetadata = serde_json::from_slice(UPGRADE).unwrap();
    let location = format!("{}/metadata/1-upgrade.metadata.json", upgrade.location);
    let [log] = upgrade.metadata_log.as_slice() else {
        panic!("fixture requires a predecessor");
    };
    let mut pointer = IcebergTablePointer::new(*upgrade.table_uuid.as_uuid(), location.clone());
    pointer.previous_metadata_location = Some(log.metadata_file.clone());
    pointer.last_sequence_number = upgrade.last_sequence_number;
    put(&storage, &ctx, &location, Bytes::from_static(UPGRADE)).await;
    let err = load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
        .await
        .unwrap_err();
    assert!(
        err.message()
            .contains("requires a published v2 predecessor")
    );

    let previous_path =
        resolve_metadata_path(&log.metadata_file, &ctx.tenant, &ctx.workspace).unwrap();
    // Match the provider-facing key recorded by scoped storage.
    let failed_key = backend
        .operations()
        .into_iter()
        .find_map(|op| match op {
            StorageOp::Get { path } if path.ends_with(&previous_path) => Some(path),
            _ => None,
        })
        .expect("predecessor was read");
    backend.inject_failure(failed_key);
    backend.clear_operations();
    let err = load_metadata(&storage, &ctx, &pointer, &effective(&pointer))
        .await
        .unwrap_err();
    assert!(
        err.message()
            .contains("Failed to read the published Iceberg predecessor")
    );
    assert!(err.message().contains("Injected failure"));
    assert!(
        backend
            .operations()
            .iter()
            .all(|op| !matches!(op, StorageOp::Put { .. } | StorageOp::Delete { .. }))
    );
}

#[tokio::test]
async fn pending_upgrade_uses_published_registered_v2_despite_default_base_hints() {
    let (ctx, storage) = context_and_storage();
    let mut previous = frozen("register-v2");
    let uuid: Uuid = serde_json::from_value(previous["table-uuid"].clone()).unwrap();
    let location = format!("{}/", previous["location"].as_str().unwrap());
    previous["location"] = json!(location);
    let previous_path = format!("{location}/metadata/arco-registered-{uuid}.metadata.json");
    let current_path = format!("{location}metadata/3-upgrade.metadata.json");
    let mut current = previous.clone();
    current["format-version"] = json!(3);
    current["last-sequence-number"] = json!(previous["last-sequence-number"].as_i64().unwrap() + 1);
    current["metadata-log"].as_array_mut().unwrap().push(json!({
        "metadata-file": previous_path,
        "timestamp-ms": previous["last-updated-ms"],
    }));
    let pointer = IcebergTablePointer::new(uuid, previous_path.clone());
    assert!(previous["last-sequence-number"].as_i64().unwrap() > pointer.last_sequence_number);
    assert!(pointer.current_snapshot_id.is_none());

    let effective = EffectivePointer {
        metadata_location: current_path.clone(),
        snapshot_id: current["current-snapshot-id"].as_i64(),
        last_sequence_number: current["last-sequence-number"].as_i64().unwrap(),
        is_pending: true,
    };
    put(
        &storage,
        &ctx,
        &previous_path,
        Bytes::from(previous.to_string()),
    )
    .await;
    put(
        &storage,
        &ctx,
        &current_path,
        Bytes::from(current.to_string()),
    )
    .await;
    let metadata = load_metadata(&storage, &ctx, &pointer, &effective)
        .await
        .unwrap();
    assert_eq!(metadata.snapshots.len(), 2);
    assert_eq!(metadata.extra.get("next-row-id"), Some(&json!(0)));
}

#[test]
fn v3_passthrough_rejects_ambiguous_lineage_keys() {
    let mut v3 = frozen("register-v3");
    v3["next-row-id"] = json!(10);
    v3["snapshots"][0]["first-row-id"] = json!(0);
    v3["snapshots"][0]["added-rows"] = json!(10);
    v3["snapshots"][0]["summary"] = json!({});
    let valid = v3.to_string();
    let metadata: TableMetadata = serde_json::from_str(&valid).unwrap();
    assert!(serde_json::from_str::<IcebergMetadata>(&valid).is_err());
    assert!(validate_v3_lineage(&metadata, valid.as_bytes()).is_ok());

    for key in ["next-row-id", "first-row-id", "added-rows"] {
        let prefix = format!("\"{key}\":");
        assert_eq!(valid.matches(&prefix).count(), 1);
        let ambiguous = valid.replacen(&prefix, &format!("{prefix}0,{prefix}"), 1);
        let metadata =
            serde_json::from_str(&ambiguous).expect("wire model collapses flattened keys");
        let error = validate_v3_lineage(&metadata, ambiguous.as_bytes())
            .err()
            .unwrap();
        assert!(
            error.message().contains("duplicate field"),
            "{key}: {error}"
        );
    }
}
