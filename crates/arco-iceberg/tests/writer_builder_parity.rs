//! ADR-047 I2 comparison of the current single-table writer and iceberg-rust 0.11.0.
#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::print_stderr,
    reason = "fixture assertions use known JSON shapes and print the frozen decode inventory"
)]

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition, WriteResult};
use arco_iceberg::commit::{CommitError, CommitService};
use arco_iceberg::gc::MetadataGcPlanner;
use arco_iceberg::idempotency::canonical_request_hash;
use arco_iceberg::pointer::{
    CasResult, IcebergTablePointer, PointerStore, PointerStoreImpl, UpdateSource,
};
use arco_iceberg::router::iceberg_router;
use arco_iceberg::state::{IcebergConfig, IcebergState};
use arco_iceberg::types::{CommitTableRequest, CommitTableResponse, UpdateRequirement};
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use bytes::Bytes;
use chrono::Utc;
use iceberg::spec::{TableMetadata, TableMetadataBuildResult};
use iceberg::{TableRequirement, TableUpdate};
use serde_json::{Value, json};
use tower::ServiceExt;
use uuid::Uuid;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const SCOPE: &str = "tenant=acme/workspace=analytics/";
const CORPUS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/tests/fixtures/metadata-corpus"
);
const KEY: &str = "01a24a08-3333-7ab1-9398-b8c446005150";
const ARCO_MAX: &str = "metadata.previous-versions-max";
const ICEBERG_MAX: &str = "write.metadata.previous-versions-max";

fn frozen(name: &str) -> Value {
    let bytes = std::fs::read(Path::new(CORPUS).join(format!("{name}.metadata.json")))
        .expect("read frozen metadata");
    serde_json::from_slice(&bytes).expect("frozen JSON")
}

fn metadata_path(base: &Value, name: &str) -> String {
    format!(
        "{}/metadata/{name}.metadata.json",
        base["location"].as_str().expect("table location")
    )
}

fn local_path(path: &str) -> &str {
    path.strip_prefix(SCOPE)
        .expect("metadata inside fixture scope")
}

struct Published {
    storage: Arc<ScopedStorage>,
    uuid: Uuid,
}

impl Published {
    async fn seed(base: &Value, bytes: Bytes, location: &str, previous: Option<String>) -> Self {
        let storage = Arc::new(
            ScopedStorage::new(Arc::new(MemoryBackend::new()), TENANT, WORKSPACE)
                .expect("scoped memory"),
        );
        let uuid = serde_json::from_value(base["table-uuid"].clone()).expect("table UUID");
        let mut pointer = IcebergTablePointer::new(uuid, location.to_owned());
        pointer.current_snapshot_id = base["current-snapshot-id"].as_i64();
        pointer.last_sequence_number = base["last-sequence-number"].as_i64().expect("sequence");
        pointer.previous_metadata_location = previous;
        assert!(matches!(
            storage
                .put(local_path(location), bytes, WritePrecondition::DoesNotExist)
                .await
                .expect("seed metadata"),
            WriteResult::Success { .. }
        ));
        assert!(matches!(
            PointerStoreImpl::new(Arc::clone(&storage))
                .create(&uuid, &pointer)
                .await
                .expect("seed pointer"),
            CasResult::Success { .. }
        ));
        Self { storage, uuid }
    }

    async fn commit(&self, request: &Value) -> Result<CommitTableResponse, CommitError> {
        let response = CommitService::new(Arc::clone(&self.storage))
            .commit_table(
                self.uuid,
                "sales",
                "fixture",
                serde_json::from_value(request.clone()).expect("Arco request"),
                canonical_request_hash(request).expect("request hash"),
                KEY.to_owned(),
                UpdateSource::IcebergRest {
                    client_info: None,
                    principal: None,
                },
                TENANT,
                WORKSPACE,
            )
            .await?;
        let persisted = self
            .storage
            .get(local_path(&response.metadata_location))
            .await
            .expect("read Arco's published bytes");
        assert_eq!(
            response.metadata,
            serde_json::from_slice::<Value>(&persisted).expect("Arco JSON")
        );
        Ok(response)
    }

    async fn keep_set(&self) -> HashSet<String> {
        let pointers = Arc::new(PointerStoreImpl::new(Arc::clone(&self.storage)));
        MetadataGcPlanner::new(Arc::clone(&self.storage), pointers)
            .plan_for_table(&self.uuid, TENANT, WORKSPACE)
            .await
            .expect("production GC plan")
            .allowlist
    }

    async fn object_versions(&self) -> HashSet<(String, String)> {
        self.storage
            .list_meta("")
            .await
            .expect("fixture scope objects")
            .into_iter()
            .map(|object| (object.path.to_string(), object.version))
            .collect()
    }
}

fn as_bytes(value: &Value) -> Bytes {
    Bytes::from(serde_json::to_vec(value).expect("metadata JSON"))
}

fn request(base: &Value, updates: Value) -> Value {
    let mut request = json!({
        "requirements": [{"type": "assert-table-uuid", "uuid": base["table-uuid"]}]
    });
    request["updates"] = updates;
    request
}

fn owner_update() -> Value {
    json!([{"action": "set-properties", "updates": {"owner": "parity"}}])
}

async fn arco(base: &Value, location: &str, request: &Value) -> Result<Value, CommitError> {
    let table = Published::seed(base, as_bytes(base), location, None).await;
    Ok(table.commit(request).await?.metadata)
}

fn upstream(
    base: &Value,
    location: &str,
    request: &Value,
) -> iceberg::Result<TableMetadataBuildResult> {
    let base: TableMetadata = serde_json::from_value(base.clone()).expect("upstream base");
    let requirements: Vec<TableRequirement> =
        serde_json::from_value(request["requirements"].clone()).expect("upstream requirements");
    let updates: Vec<TableUpdate> =
        serde_json::from_value(request["updates"].clone()).expect("upstream updates");
    for requirement in requirements {
        requirement.check(Some(&base))?;
    }
    let builder = base.into_builder(Some(location.to_owned()));
    updates
        .into_iter()
        .try_fold(builder, |builder, update| update.apply(builder))?
        .build()
}

fn upstream_json(base: &Value, location: &str, request: &Value) -> Value {
    let built = upstream(base, location, request).expect("upstream write");
    assert!(built.expired_metadata_logs.is_empty());
    serde_json::to_value(built.metadata).expect("upstream JSON")
}

fn by_id<'a>(head: &'a Value, collection: &str, id_key: &str, id: i64) -> &'a Value {
    head[collection]
        .as_array()
        .expect(collection)
        .iter()
        .find(|entry| entry[id_key] == id)
        .expect("entry by ID")
}

#[tokio::test]
async fn frozen_decode_gate_records_each_input() {
    let refusals = [
        "commit-empty-summary",
        "commit-upgrade-to-v3",
        "register-schemaless",
        "register-v3",
    ];
    let mut files = std::fs::read_dir(CORPUS)
        .expect("frozen corpus")
        .map(|entry| entry.expect("directory entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect::<Vec<_>>();
    files.sort_unstable();
    assert_eq!(files.len(), 21);
    let mut rejected = Vec::new();
    for file in files {
        let name = file
            .file_name()
            .and_then(|name| name.to_str())
            .expect("fixture filename")
            .strip_suffix(".metadata.json")
            .expect("metadata filename");
        let bytes = Bytes::from(std::fs::read(&file).expect("frozen bytes"));
        let upstream = serde_json::from_slice::<TableMetadata>(&bytes);
        let raw: Value = serde_json::from_slice(&bytes).expect("frozen JSON");
        let location = metadata_path(&raw, "frozen");
        let table = Published::seed(&raw, bytes, &location, None).await;
        let arco = table.commit(&request(&raw, owner_update())).await;
        assert_eq!(arco.expect(name).metadata["properties"]["owner"], "parity");
        match upstream {
            Ok(_) => eprintln!("{name}: Arco accepts, iceberg-rust accepts"),
            Err(error) => {
                eprintln!("{name}: Arco accepts, iceberg-rust refuses: {error}");
                rejected.push(name.to_owned());
            }
        }
    }
    assert_eq!(rejected, refusals);
}

#[test]
fn assert_create_is_an_upstream_requirement() {
    let raw = json!({"type": "assert-create"});
    let requirement: TableRequirement = serde_json::from_value(raw.clone()).expect("requirement");
    assert_eq!(requirement, TableRequirement::NotExist);
    requirement.check(None).expect("table is absent");
    let existing = serde_json::from_value(frozen("create-unpartitioned")).expect("frozen table");
    let error = requirement
        .check(Some(&existing))
        .expect_err("existing table");
    assert!(error.to_string().contains("already exists"), "{error}");
    let error = serde_json::from_value::<UpdateRequirement>(raw).expect_err("Arco requirement gap");
    assert!(error.to_string().contains("unknown variant"), "{error}");
}

#[tokio::test]
async fn schema_spec_and_sort_ids_are_reassigned_but_sentinel_selects_them() {
    let base = frozen("commit-branch-and-tag");
    let location = metadata_path(&base, "base");
    let mut schema = frozen("commit-schema-evolution")["schemas"][1].clone();
    schema["schema-id"] = json!(17);
    schema["identifier-field-ids"] = json!([1]);
    schema["fields"][0]["doc"] = json!("order identifier");
    let mut spec = frozen("commit-partition-and-sort-evolution")["partition-specs"][1].clone();
    spec["spec-id"] = json!(17);
    let mut sort = frozen("commit-partition-and-sort-evolution")["sort-orders"][1].clone();
    sort["order-id"] = json!(17);
    let mut req = request(
        &base,
        json!([
            {"action": "add-schema", "schema": schema, "last-column-id": 40},
            {"action": "set-current-schema", "schema-id": -1},
            {"action": "add-spec", "spec": spec},
            {"action": "set-default-spec", "spec-id": -1},
            {"action": "add-sort-order", "sort-order": sort},
            {"action": "set-default-sort-order", "sort-order-id": -1}
        ]),
    );
    let current = arco(&base, &location, &req).await.expect("Arco evolution");
    let built = upstream_json(&base, &location, &req);

    assert_eq!(current["last-column-id"], 40);
    assert_eq!(built["last-column-id"], 12);
    assert_eq!(current["last-partition-id"], 1002);
    assert_eq!(built["last-partition-id"], 1002);
    for (selector, collection, id_key, upstream_id, mut value) in [
        ("current-schema-id", "schemas", "schema-id", 1, schema),
        ("default-spec-id", "partition-specs", "spec-id", 1, spec),
        ("default-sort-order-id", "sort-orders", "order-id", 2, sort),
    ] {
        assert_eq!(current[selector], 17);
        assert_eq!(built[selector], upstream_id);
        assert_eq!(*by_id(&current, collection, id_key, 17), value);
        value[id_key] = json!(upstream_id);
        assert_eq!(*by_id(&built, collection, id_key, upstream_id), value);
    }
    assert_eq!(current["metadata-log"], built["metadata-log"]);
    assert_eq!(current["last-sequence-number"], 3);
    assert_eq!(built["last-sequence-number"], 2);

    for (index, id_key) in [(1, "schema-id"), (3, "spec-id"), (5, "sort-order-id")] {
        let mut explicit = req.clone();
        explicit["updates"][index][id_key] = json!(17);
        let error = upstream(&base, &location, &explicit).expect_err("reassigned ID");
        assert!(error.to_string().contains("17"), "{id_key}: {error}");
        let head = arco(&base, &location, &explicit)
            .await
            .expect("Arco explicit ID");
        assert_eq!(head["current-schema-id"], 17);
        assert_eq!(head["default-spec-id"], 17);
        assert_eq!(head["default-sort-order-id"], 17);
    }

    let alias = json!({"action": "add-partition-spec", "spec": req["updates"][2]["spec"]});
    let error =
        serde_json::from_value::<TableUpdate>(alias.clone()).expect_err("upstream alias gap");
    assert!(error.to_string().contains("unknown variant"), "{error}");
    req["updates"][2] = alias;
    let head = arco(&base, &location, &req).await.expect("Arco alias");
    assert_eq!(head["partition-specs"], current["partition-specs"]);
}

#[tokio::test]
async fn uuid_properties_and_location_policy() {
    let base = frozen("commit-branch-and-tag");
    let location = metadata_path(&base, "base");
    let uuid = "0e5e157b-b0a3-4036-ba62-e3ad06feb71b";
    let req = request(
        &base,
        json!([
            {"action": "assign-uuid", "uuid": uuid},
            {"action": "set-properties", "updates": {"owner": "parity", "proof": "i2"}},
            {"action": "remove-properties", "removals": ["write.format.default", "proof"]}
        ]),
    );
    let current = arco(&base, &location, &req).await.expect("Arco properties");
    let built = upstream_json(&base, &location, &req);
    for head in [&current, &built] {
        assert_eq!(head["table-uuid"], uuid);
        assert_eq!(head["properties"], json!({"owner": "parity"}));
        assert_eq!(head["location"], base["location"]);
    }
    assert_eq!(current["metadata-log"], built["metadata-log"]);

    let moved = format!("{SCOPE}warehouse/sales/moved");
    let req = request(
        &base,
        json!([{"action": "set-location", "location": moved}]),
    );
    let error = arco(&base, &location, &req)
        .await
        .expect_err("Arco owns location");
    assert!(
        format!("{error:?}").contains("SetLocation is not permitted"),
        "{error:?}"
    );
    assert_eq!(upstream_json(&base, &location, &req)["location"], moved);

    for action in [
        json!({"action": "set-properties", "updates": {"format-version": "2"}}),
        json!({"action": "remove-properties", "removals": ["format-version"]}),
    ] {
        let req = request(&base, json!([action]));
        arco(&base, &location, &req)
            .await
            .expect("Arco permits the property action");
        let error = upstream(&base, &location, &req).expect_err("upstream reserves format-version");
        assert!(error.to_string().contains("reserved"), "{error}");
    }
}

#[tokio::test]
async fn commit_route_refuses_reserved_property_without_publication() {
    let base = frozen("commit-branch-and-tag");
    let location = metadata_path(&base, "base");
    let table = Published::seed(&base, as_bytes(&base), &location, None).await;
    let before = table.object_versions().await;
    assert_eq!(before.len(), 2, "base metadata and table pointer");
    let app = iceberg_router(
        IcebergState::with_config(
            Arc::clone(table.storage.backend()),
            IcebergConfig {
                allow_write: true,
                ..Default::default()
            },
        )
        .with_object_authorizer(Arc::new(arco_iceberg::state::UnrestrictedAccess)),
    );
    let req = request(
        &base,
        json!([{"action": "set-properties", "updates": {"ArCo.proof": "fixture"}}]),
    );
    let response = app
        .oneshot(
            Request::post("/v1/arco/namespaces/sales/tables/orders")
                .header("Content-Type", "application/json")
                .header("X-Tenant-Id", TENANT)
                .header("X-Workspace-Id", WORKSPACE)
                .header("Idempotency-Key", KEY)
                .body(Body::from(req.to_string()))
                .expect("commit request"),
        )
        .await
        .expect("commit response");
    let status = response.status();
    let body = to_bytes(response.into_body(), 8192)
        .await
        .expect("error body");
    let error: Value = serde_json::from_slice(&body).expect("Iceberg error");
    assert_eq!(status, StatusCode::BAD_REQUEST, "{error}");
    assert_eq!(error["error"]["type"], "BadRequestException");
    assert!(
        error["error"]["message"]
            .as_str()
            .expect("error message")
            .contains("reserved key 'ArCo.proof'"),
        "{error}"
    );
    assert_eq!(table.object_versions().await, before);
    assert_eq!(
        upstream_json(&base, &location, &req)["properties"]["ArCo.proof"],
        "fixture"
    );
}

#[tokio::test]
async fn property_only_commit_sequence() {
    let base = frozen("commit-branch-and-tag");
    let location = metadata_path(&base, "base");
    let req = request(&base, owner_update());
    let current = arco(&base, &location, &req)
        .await
        .expect("Arco property-only commit");
    let built = upstream_json(&base, &location, &req);
    assert_eq!(base["last-sequence-number"], 2);
    assert_eq!(current["last-sequence-number"], 3);
    assert_eq!(built["last-sequence-number"], 2);
    for head in [&current, &built] {
        assert_eq!(head["properties"]["owner"], "parity");
        assert_eq!(head["current-snapshot-id"], base["current-snapshot-id"]);
    }
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "the snapshot cases share the same append request"
)]
async fn snapshot_append_ref_retention_and_removal() {
    let base = frozen("commit-branch-and-tag");
    let location = metadata_path(&base, "base");
    let timestamp = base["last-updated-ms"].as_i64().expect("base timestamp") + 1;
    let append = json!({
        "snapshot-id": 3, "parent-snapshot-id": 2, "sequence-number": 3,
        "timestamp-ms": timestamp, "schema-id": 0,
        "manifest-list": format!("{SCOPE}warehouse/manifests/snap-3.avro"),
        "summary": {"operation": "append", "added-data-files": "1"}
    });
    let mut req = request(
        &base,
        json!([
            {"action": "add-snapshot", "snapshot": append},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 3},
            {"action": "set-snapshot-ref", "ref-name": "audit", "type": "branch", "snapshot-id": 2,
                "min-snapshots-to-keep": 2, "max-snapshot-age-ms": 86_400_000, "max-ref-age-ms": 604_800_000},
            {"action": "remove-snapshot-ref", "ref-name": "v1"},
            {"action": "remove-snapshots", "snapshot-ids": [1]}
        ]),
    );
    let start = Utc::now().timestamp_millis();
    let current = arco(&base, &location, &req).await.expect("Arco append");
    let end = Utc::now().timestamp_millis();
    let built = upstream_json(&base, &location, &req);
    for head in [&current, &built] {
        assert_eq!(head["snapshots"].as_array().expect("snapshots").len(), 2);
        assert_eq!(*by_id(head, "snapshots", "snapshot-id", 3), append);
        assert_eq!(
            *by_id(head, "snapshots", "snapshot-id", 2),
            base["snapshots"][1]
        );
        assert_eq!(head["last-sequence-number"], 3);
        assert_eq!(head["current-snapshot-id"], 3);
        assert_eq!(
            head["refs"]["audit"],
            json!({"type":"branch", "snapshot-id":2,
            "min-snapshots-to-keep":2, "max-snapshot-age-ms":86_400_000, "max-ref-age-ms":604_800_000})
        );
        assert!(head["refs"].get("v1").is_none());
        assert_eq!(
            head["snapshot-log"].as_array().expect("snapshot log").len(),
            2
        );
        assert_eq!(head["snapshot-log"][0], base["snapshot-log"][1]);
        assert_eq!(head["snapshot-log"][1]["snapshot-id"], 3);
    }
    assert_eq!(current["refs"], built["refs"]);
    assert_eq!(built["snapshot-log"][1]["timestamp-ms"], timestamp);
    assert_eq!(built["last-updated-ms"], timestamp);
    assert!(
        (start..=end).contains(
            &current["snapshot-log"][1]["timestamp-ms"]
                .as_i64()
                .expect("Arco clock")
        )
    );

    req["updates"].as_array_mut().expect("updates").push(json!({
        "action": "set-snapshot-ref", "ref-name": "audit", "type": "branch", "snapshot-id": 3,
        "arco-test-extension": "kept"
    }));
    let current = arco(&base, &location, &req)
        .await
        .expect("Arco ref replacement");
    let built = upstream_json(&base, &location, &req);
    assert_eq!(
        current["refs"]["audit"],
        json!({
            "type": "branch", "snapshot-id": 3, "min-snapshots-to-keep": 2,
            "max-snapshot-age-ms": 86_400_000, "max-ref-age-ms": 604_800_000,
            "arco-test-extension": "kept"
        })
    );
    assert_eq!(
        built["refs"]["audit"],
        json!({"type": "branch", "snapshot-id": 3})
    );

    let mut summary_missing = append;
    summary_missing["summary"] = json!({});
    let action = json!({"action": "add-snapshot", "snapshot": summary_missing});
    let error =
        serde_json::from_value::<TableUpdate>(action.clone()).expect_err("operation required");
    assert!(
        error.to_string().contains("missing field `operation`"),
        "{error}"
    );
    let req = request(&base, json!([action]));
    let head = arco(&base, &location, &req)
        .await
        .expect("Arco empty summary");
    assert_eq!(
        by_id(&head, "snapshots", "snapshot-id", 3)["summary"],
        json!({})
    );

    let req = request(
        &base,
        json!([{"action": "remove-snapshots", "snapshot-ids": [2]}]),
    );
    let head = arco(&base, &location, &req)
        .await
        .expect("Arco clears current snapshot");
    assert!(head["current-snapshot-id"].is_null());
    let error = upstream(&base, &location, &req).expect_err("upstream still points to snapshot 2");
    assert!(
        error
            .to_string()
            .contains("latest entry is not the current snapshot"),
        "{error}"
    );
}

#[tokio::test]
async fn statistics_survive_commits_arco_can_express() {
    let base = frozen("commit-branch-and-tag");
    let location = metadata_path(&base, "base");
    let statistics = json!({
        "snapshot-id": 2, "statistics-path": format!("{location}.puffin"),
        "file-size-in-bytes": 1024, "file-footer-size-in-bytes": 64,
        "blob-metadata": [{"type": "apache-datasketches-theta-v1", "snapshot-id": 2,
            "sequence-number": 2, "fields": [1], "properties": {"ndv": "10"}}]
    });
    let partition = json!({
        "snapshot-id": 2, "statistics-path": format!("{location}.parquet"),
        "file-size-in-bytes": 512
    });
    let added = json!([
        {"action": "set-statistics", "snapshot-id": 2, "statistics": statistics},
        {"action": "set-partition-statistics", "partition-statistics": partition}
    ]);
    let removed = json!([
        {"action": "remove-statistics", "snapshot-id": 2},
        {"action": "remove-partition-statistics", "snapshot-id": 2}
    ]);
    for action in added
        .as_array()
        .expect("add actions")
        .iter()
        .chain(removed.as_array().expect("remove actions"))
    {
        let error = serde_json::from_value::<CommitTableRequest>(request(&base, json!([action])))
            .expect_err("no Arco statistics action");
        assert!(error.to_string().contains("unknown variant"), "{error}");
    }

    // The historical files predate the preservation fix and lack statistics.
    let mut seeded = base.clone();
    seeded["statistics"] = json!([statistics]);
    seeded["partition-statistics"] = json!([partition]);
    seeded["arco-test-extension"] = json!({"kept": true});
    let req = request(&seeded, owner_update());
    let current = arco(&seeded, &location, &req)
        .await
        .expect("Arco statistics");
    let rebuilt = upstream_json(&seeded, &location, &req);
    let built = upstream_json(&base, &location, &request(&base, added));
    let cleared = upstream_json(&seeded, &location, &request(&seeded, removed));
    assert_eq!(
        current["arco-test-extension"],
        seeded["arco-test-extension"]
    );
    assert!(rebuilt.get("arco-test-extension").is_none());
    for field in ["statistics", "partition-statistics"] {
        assert_eq!(current[field], seeded[field]);
        assert_eq!(rebuilt[field], seeded[field]);
        assert_eq!(built[field], seeded[field]);
        assert!(cleared.get(field).is_none(), "{field}: {cleared}");
    }
}

#[tokio::test]
async fn upgrades_and_v3_row_counter() {
    let v1 = frozen("commit-v1-append-and-branch");
    let location = metadata_path(&v1, "base");
    let req = request(
        &v1,
        json!([{"action": "upgrade-format-version", "format-version": 2}]),
    );
    let current = arco(&v1, &location, &req)
        .await
        .expect("Arco upgrades to v2");
    let built = upstream_json(&v1, &location, &req);
    for head in [&current, &built] {
        assert_eq!(head["format-version"], 2);
        assert_eq!(head["current-snapshot-id"], 3);
    }
    assert_eq!(current["refs"]["audit"], v1["refs"]["audit"]);
    assert!(built["refs"].get("audit").is_none());
    assert_eq!(current["last-sequence-number"], 2);
    assert_eq!(built["last-sequence-number"], 0);

    let v2 = frozen("create-for-upgrade");
    let location = metadata_path(&v2, "base");
    let req = request(
        &v2,
        json!([{"action": "upgrade-format-version", "format-version": 3}]),
    );
    let error = arco(&v2, &location, &req)
        .await
        .expect_err("Arco requires row-lineage support");
    assert!(
        format!("{error:?}").contains("requires row-lineage support"),
        "{error:?}"
    );
    let built = upstream_json(&v2, &location, &req);
    assert_eq!(built["format-version"], 3);
    assert_eq!(built["next-row-id"], 0);

    // This in-memory derivative supplies lineage absent from the frozen register output.
    let mut v3 = frozen("register-v3");
    let location = metadata_path(&v3, "base");
    v3["next-row-id"] = json!(10);
    v3["snapshots"][0]["first-row-id"] = json!(0);
    v3["snapshots"][0]["added-rows"] = json!(10);
    let req = request(&v3, owner_update());
    let current = arco(&v3, &location, &req)
        .await
        .expect("Arco v3 property commit");
    let built = upstream_json(&v3, &location, &req);
    for head in [&current, &built] {
        assert_eq!(head["next-row-id"], 10);
        assert_eq!(head["snapshots"], v3["snapshots"]);
    }

    let mut snapshot = v3["snapshots"][0].clone();
    snapshot["snapshot-id"] = json!(2);
    snapshot["parent-snapshot-id"] = json!(1);
    snapshot["sequence-number"] = json!(2);
    snapshot["timestamp-ms"] = json!(v3["last-updated-ms"].as_i64().expect("base timestamp") + 1);
    snapshot["first-row-id"] = json!(10);
    snapshot["added-rows"] = json!(5);
    let req = request(
        &v3,
        json!([
            {"action": "add-snapshot", "snapshot": snapshot},
            {"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": 2}
        ]),
    );
    let error = arco(&v3, &location, &req)
        .await
        .expect_err("Arco blocks v3 append");
    assert!(
        format!("{error:?}").contains("requires row-lineage support"),
        "{error:?}"
    );
    let built = upstream_json(&v3, &location, &req);
    assert_eq!(built["next-row-id"], 15);
    assert_eq!(*by_id(&built, "snapshots", "snapshot-id", 2), snapshot);
}

#[tokio::test]
#[allow(
    clippy::too_many_lines,
    reason = "retention inputs and their exact keep sets stay together"
)]
async fn metadata_log_trimming_changes_gc_keep_sets() {
    // The ranges below reproduce #617. Only the head is needed for a GC plan.
    let default_keep = (2..=102).collect::<Vec<_>>();
    for (properties, base_version, first_version, skew_ms, trim, arco_keep, upstream_keep) in [
        (
            json!({}),
            101,
            0,
            0,
            2,
            default_keep.as_slice(),
            default_keep.as_slice(),
        ),
        (json!({(ARCO_MAX): "1"}), 3, 1, 0, 0, &[3, 4], &[3, 4]),
        (
            json!({(ICEBERG_MAX): "1"}),
            3,
            1,
            0,
            2,
            &[1, 2, 3, 4],
            &[3, 4],
        ),
        (
            json!({(ARCO_MAX): "2", (ICEBERG_MAX): "2"}),
            3,
            1,
            2_000,
            1,
            &[1, 3, 4],
            &[2, 3, 4],
        ),
        (
            json!({(ARCO_MAX): "0", (ICEBERG_MAX): "0"}),
            2,
            1,
            0,
            1,
            &[2, 3],
            &[2, 3],
        ),
    ] {
        let mut base = frozen("commit-branch-and-tag");
        let path = |version| metadata_path(&base, &format!("v{version}"));
        let predecessor = path(base_version);
        let candidate_location = path(base_version + 1);
        let log = (first_version..base_version).map(|version| {
            let offset = if version == first_version { skew_ms } else { 0 };
            json!({"metadata-file": path(version), "timestamp-ms": 1_700_000_000_000_i64 + version * 1_000 + offset})
        }).collect::<Vec<_>>();
        base["properties"] = properties;
        base["properties"]["metadata.delete-after-commit"] = json!("true");
        base["metadata-log"] = json!(log);
        let table = Published::seed(&base, as_bytes(&base), &predecessor, None).await;
        let req = request(&base, owner_update());
        let response = table.commit(&req).await.expect("Arco retention baseline");
        let built = upstream(&base, &predecessor, &req).expect("builder retention candidate");
        let head = serde_json::to_value(&built.metadata).expect("builder JSON");

        let mut full = log;
        full.push(json!({"metadata-file": predecessor, "timestamp-ms": base["last-updated-ms"]}));
        assert_eq!(response.metadata["metadata-log"], json!(full));
        assert_eq!(head["metadata-log"], json!(full[trim..]));
        assert_eq!(
            serde_json::to_value(built.expired_metadata_logs).expect("expired log"),
            json!(full[..trim])
        );

        let keep_paths = |versions: &[i64], head_location: &str| {
            versions
                .iter()
                .map(|&version| {
                    if version == base_version + 1 {
                        local_path(head_location).to_owned()
                    } else {
                        local_path(&metadata_path(&base, &format!("v{version}"))).to_owned()
                    }
                })
                .collect::<HashSet<_>>()
        };
        assert_eq!(
            table.keep_set().await,
            keep_paths(arco_keep, &response.metadata_location)
        );
        let candidate = Published::seed(
            &head,
            as_bytes(&head),
            &candidate_location,
            Some(predecessor),
        )
        .await;
        assert_eq!(
            candidate.keep_set().await,
            keep_paths(upstream_keep, &candidate_location)
        );

        if base["properties"][ARCO_MAX] == "0" {
            let no_previous =
                Published::seed(&head, as_bytes(&head), &candidate_location, None).await;
            assert_eq!(
                no_previous.keep_set().await,
                keep_paths(&[3], &candidate_location)
            );
        }
    }
}
