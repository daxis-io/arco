//! I1 metadata corpus for ADR-047 (PR #564): iceberg-rust against every
//! `TableMetadata` shape Arco writes or has written.
//!
//! Each corpus entry is checked three ways:
//!
//! - (a) it parses with `iceberg::spec::TableMetadata`;
//! - (b) it round-trips through iceberg-rust (parse, then serialize) without
//!   losing anything Arco's model has;
//! - (c) iceberg-rust's typed model gives the same value as Arco's model for
//!   every field Arco models.
//!
//! It also records which keys Arco's current model requires that
//! iceberg-rust's serialization of the entry leaves out, which matters for
//! rolling back once Arco writes metadata through iceberg-rust.
//!
//! The corpus has four sources:
//!
//! - **Fixtures**: the metadata shapes Arco's existing tests seed.
//! - **Live**: files written by Arco's own create, register, single-table
//!   commit and multi-table transaction routes, driven in-process through
//!   `iceberg_router` (v1, v2 and v3; partitioned and unpartitioned; with
//!   snapshots, branches and tags; after schema, partition and sort-order
//!   evolution). A scenario Arco now refuses, such as the upgrade to v3 the
//!   interim stopgap (#566) blocks, is recorded as an expected refusal.
//! - **Frozen**: copies of the live files as Arco wrote them at `b6a71f36`,
//!   before the interim field-preservation fix, in
//!   `tests/fixtures/metadata-corpus/`. They stay as the "written before
//!   adoption" corpus after Arco's writers move onto iceberg-rust.
//! - **Engine inputs**: the files the register scenarios start from, as an
//!   engine would write them, including the fields Arco's model drops.
//!
//! Every entry needs an entry in `EXPECTATIONS`. A shape iceberg-rust rejects,
//! or a field it drops, adds or reads differently, is therefore a reviewed and
//! named finding rather than a silent pass. Run with `--nocapture` to print
//! the report. Set `ARCO_ICEBERG_METADATA_CORPUS_DUMP=<dir>` to write the live
//! Arco-written files to a new directory. Its parent must already exist.

#![allow(
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::print_stderr,
    clippy::too_many_lines,
    clippy::needless_pass_by_value,
    reason = "corpus harness: owns and indexes JSON fixtures, fails fast on setup errors and prints its findings report"
)]

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::io::Write as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arco_catalog::write_options::WriteOptions;
use arco_catalog::{CatalogWriter, Tier1Compactor};
use arco_core::ScopedStorage;
use arco_core::storage::{MemoryBackend, StorageBackend, WritePrecondition};
use arco_iceberg::commit::validate_requirements;
use arco_iceberg::router::iceberg_router;
use arco_iceberg::state::{IcebergConfig, IcebergState, Tier1CompactorFactory};
use arco_iceberg::types::{TableMetadata as ArcoMetadata, UpdateRequirement};
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use iceberg::TableRequirement;
use iceberg::spec::{
    FormatVersion, PartitionSpec, Schema as IcebergSchema, SnapshotReference, SortOrder, Summary,
    TableMetadata as IcebergMetadata, TableMetadataBuilder,
};
use serde_json::{Value, json};
use tower::ServiceExt;

const TENANT: &str = "acme";
const WORKSPACE: &str = "analytics";
const SCOPE: &str = "tenant=acme/workspace=analytics";
const DUMP_ENV: &str = "ARCO_ICEBERG_METADATA_CORPUS_DUMP";

// ---------------------------------------------------------------------------
// Expectations: one per corpus entry, keyed by entry name.
// ---------------------------------------------------------------------------

/// What the corpus check is expected to find for one entry.
///
/// Paths name modeled fields by ID, not by array position: for example
/// `refs/audit`, `snapshots/3/sequence-number` or
/// `schemas/0/fields/3/type`. Field order inside a schema or partition spec
/// is its own path, `schemas/0/field-ids` or `partition-specs/0/field-ids`.
/// Only the logs and sort-order fields are positional.
#[derive(Debug, Clone, Copy)]
struct Expectation {
    name: &'static str,
    /// Arco's model cannot parse the entry (only engine inputs); the text is
    /// a substring of serde's error.
    arco_rejects: Option<&'static str>,
    /// (a) iceberg-rust rejects the entry; the text is a substring of the
    /// diagnosed reason.
    iceberg_rejects: Option<&'static str>,
    /// (b) modeled paths the iceberg-rust round trip drops.
    lost: &'static [&'static str],
    /// (b) modeled paths whose value the round trip changes.
    changed: &'static [&'static str],
    /// (b) modeled paths the round trip adds (normalization).
    added: &'static [&'static str],
    /// (c) modeled paths where iceberg-rust's typed model disagrees with
    /// Arco's model.
    disagreements: &'static [&'static str],
    /// Top-level keys Arco's current model requires that iceberg-rust's
    /// serialization leaves out. Arco's model reads iceberg-rust's output
    /// exactly when this is empty; the check fails if it rejects the output
    /// for any other reason.
    iceberg_output_omits: &'static [&'static str],
}

const fn expect(name: &'static str) -> Expectation {
    Expectation {
        name,
        arco_rejects: None,
        iceberg_rejects: None,
        lost: &[],
        changed: &[],
        added: &[],
        disagreements: &[],
        iceberg_output_omits: &[],
    }
}

/// Empty logs and snapshots are omitted by iceberg-rust and required by Arco.
const EMPTY_TABLE_OMITS: &[&str] = &["metadata-log", "snapshot-log", "snapshots"];
/// As [`EMPTY_TABLE_OMITS`], plus v1's omitted `last-sequence-number`.
const V1_EMPTY_TABLE_OMITS: &[&str] = &[
    "last-sequence-number",
    "metadata-log",
    "snapshot-log",
    "snapshots",
];

/// Older Arco versions wrote `"partition-specs": []` and `"sort-orders": []` when
/// the create request omitted them. iceberg-rust reads them as the unpartitioned spec 0
/// and the unsorted order 0, which the spec says they mean.
const DEFAULT_SPEC_AND_ORDER: &[&str] = &[
    "partition-specs/0",
    "partition-specs/0/field-ids",
    "sort-orders/0",
];

const fn empty_spec_and_order(name: &'static str, omits: &'static [&'static str]) -> Expectation {
    Expectation {
        added: DEFAULT_SPEC_AND_ORDER,
        disagreements: DEFAULT_SPEC_AND_ORDER,
        iceberg_output_omits: omits,
        ..expect(name)
    }
}

/// A v1 file with the `-1` current-snapshot sentinel and Arco's
/// `last-sequence-number: 0`. iceberg-rust reads `-1` as "no current
/// snapshot", and its v1 writer omits `last-sequence-number`, which v1 does
/// not have. Arco keeps the literal `-1` in the file, and its requirement
/// check reads it (see
/// `frozen_register_v1_sentinel_diverges_on_a_main_must_not_exist_requirement`).
const fn v1_without_snapshots(name: &'static str) -> Expectation {
    Expectation {
        lost: &["current-snapshot-id", "last-sequence-number"],
        disagreements: &["current-snapshot-id"],
        iceberg_output_omits: V1_EMPTY_TABLE_OMITS,
        ..expect(name)
    }
}

/// `current-schema-id` 0 with `"schemas": []`. The spec requires the current
/// schema to exist, and iceberg-rust rejects the file.
const NO_CURRENT_SCHEMA: &str = "No schema exists with the current schema id 0";

/// Before the stopgap, Arco's v3 writers kept only modeled fields.
/// iceberg-rust requires `next-row-id`, and with one added the file parses, so
/// nothing else Arco wrote blocks it
/// (`frozen_v3_output_loses_row_lineage_and_field_defaults` pins the other v3
/// fields Arco dropped).
const V3_ONLY_NEXT_ROW_ID: &str = "v3 metadata has no next-row-id; it parses once one is added";

/// Findings, entry by entry.
const EXPECTATIONS: &[Expectation] = &[
    // Existing test fixtures.
    Expectation {
        iceberg_output_omits: EMPTY_TABLE_OMITS,
        ..expect("fixture-governed-locations-registerable")
    },
    Expectation {
        iceberg_output_omits: EMPTY_TABLE_OMITS,
        ..expect("fixture-commit-flow-base")
    },
    // The GC, reconciler, roundtrip and types unit tests seed this shape, and
    // register persists it too (`register-schemaless`).
    Expectation {
        iceberg_rejects: Some(NO_CURRENT_SCHEMA),
        ..expect("fixture-schemaless")
    },
    // Create.
    Expectation {
        iceberg_output_omits: EMPTY_TABLE_OMITS,
        ..expect("create-unpartitioned")
    },
    Expectation {
        iceberg_output_omits: EMPTY_TABLE_OMITS,
        ..expect("create-partitioned-sorted")
    },
    Expectation {
        iceberg_output_omits: EMPTY_TABLE_OMITS,
        ..expect("create-for-upgrade")
    },
    // Single-table commits on a partitioned, sorted table.
    expect("commit-append"),
    expect("commit-branch-and-tag"),
    expect("commit-schema-evolution"),
    expect("commit-partition-and-sort-evolution"),
    expect("commit-properties"),
    expect("commit-remove-snapshots"),
    // Arco accepts and writes a snapshot whose summary has no `operation`.
    // The spec requires it from v2 on, and iceberg-rust rejects the file.
    Expectation {
        iceberg_rejects: Some("snapshot 5 summary: missing field `operation`"),
        ..expect("commit-empty-summary")
    },
    // `commit-upgrade-to-v3` has no live file: the stopgap refuses it
    // (`STOPGAP_REFUSED`). Its frozen copy is in `PRE_STOPGAP_EXPECTATIONS`.
    //
    // Register v2: since the stopgap, register and commit keep the fields
    // Arco does not model (`live_writes_keep_unmodeled_fields`); the frozen
    // copies lack them
    // (`frozen_register_output_lacks_unmodeled_fields_and_still_parses`).
    // Either way, what Arco models reads back identically.
    expect("engine-v2-input"),
    expect("register-v2"),
    expect("commit-after-register-v2"),
    // A spec-valid v1 file: Arco's model requires `last-sequence-number`, so
    // Arco's register rejects it. iceberg-rust reads it.
    Expectation {
        arco_rejects: Some("missing field `last-sequence-number`"),
        iceberg_output_omits: V1_EMPTY_TABLE_OMITS,
        ..expect("engine-v1-java-input")
    },
    v1_without_snapshots("engine-v1-arco-readable-input"),
    v1_without_snapshots("register-v1"),
    // A v1 commit with a snapshot, `main` and a second branch, all written by
    // Arco. The spec defines `refs` only from v2 on, and iceberg-rust's v1
    // form has none: reading keeps only the `main` it rebuilds from
    // `current-snapshot-id`, so the `audit` branch Arco wrote is lost on
    // parse, and writing v1 drops every ref. Upgrading to v2 after the parse
    // cannot bring `audit` back. v1 has no sequence numbers, so Arco's
    // `last-sequence-number` 1 reads as 0.
    Expectation {
        lost: &[
            "last-sequence-number",
            "refs/audit",
            "refs/audit/snapshot-id",
            "refs/audit/type",
            "refs/main",
            "refs/main/snapshot-id",
            "refs/main/type",
            "snapshots/3/sequence-number",
        ],
        disagreements: &[
            "last-sequence-number",
            "refs/audit",
            "refs/audit/snapshot-id",
            "refs/audit/type",
        ],
        iceberg_output_omits: &["last-sequence-number"],
        ..expect("commit-v1-append-and-branch")
    },
    expect("commit-v1-upgrade-to-v2"),
    // Register v3. Since the stopgap, Arco's rewrite keeps `next-row-id`,
    // row lineage and field defaults, so iceberg-rust reads it like the engine
    // file. The frozen copy, which lacks them, is in
    // `PRE_STOPGAP_EXPECTATIONS`.
    Expectation {
        iceberg_output_omits: &["metadata-log"],
        ..expect("engine-v3-input")
    },
    Expectation {
        iceberg_output_omits: &["metadata-log"],
        ..expect("register-v3")
    },
    // Register does not check that the current schema exists, so it persists
    // the schemaless shape its own route test registers and commits against
    // (`src/routes/tables.rs`
    // `test_register_table_then_commit_with_uuid_assert_succeeds`). A table
    // registered this way cannot be loaded by iceberg-rust.
    Expectation {
        iceberg_rejects: Some(NO_CURRENT_SCHEMA),
        ..expect("register-schemaless")
    },
    // The multi-table coordinator and the one-table transaction route, on
    // tables created without a spec or order.
    expect("transaction-two-tables-a"),
    expect("transaction-two-tables-b"),
    expect("transaction-one-table"),
];

/// Frozen files whose findings differ from what Arco writes now. Before the
/// interim stopgap (#566), Arco's commit and register paths kept only modeled
/// fields and accepted an upgrade to v3. These files are still in storage.
const PRE_STOPGAP_EXPECTATIONS: &[Expectation] = &[
    // These tables predate explicit unpartitioned and unsorted defaults on create.
    empty_spec_and_order("create-unpartitioned", EMPTY_TABLE_OMITS),
    empty_spec_and_order("create-for-upgrade", EMPTY_TABLE_OMITS),
    empty_spec_and_order("transaction-two-tables-a", &[]),
    empty_spec_and_order("transaction-two-tables-b", &[]),
    empty_spec_and_order("transaction-one-table", &[]),
    // Arco accepted `upgrade-format-version` to 3 and kept only its modeled
    // fields, so it wrote v3 without the required `next-row-id`.
    Expectation {
        iceberg_rejects: Some(V3_ONLY_NEXT_ROW_ID),
        ..expect("commit-upgrade-to-v3")
    },
    // Arco's register rewrite dropped `next-row-id`.
    Expectation {
        iceberg_rejects: Some(V3_ONLY_NEXT_ROW_ID),
        ..expect("register-v3")
    },
];

// ---------------------------------------------------------------------------
// Corpus entries and the checks.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
    Fixture,
    Live,
    Frozen,
    EngineInput,
}

#[derive(Debug, Clone)]
struct Entry {
    name: String,
    origin: Origin,
    bytes: Vec<u8>,
}

impl Entry {
    fn new(name: &str, origin: Origin, bytes: impl Into<Vec<u8>>) -> Self {
        Self {
            name: name.to_string(),
            origin,
            bytes: bytes.into(),
        }
    }

    fn json(name: &str, origin: Origin, value: &Value) -> Self {
        Self::new(
            name,
            origin,
            serde_json::to_vec(value).expect("serialize fixture"),
        )
    }
}

#[derive(Debug, Default)]
struct Outcome {
    arco_rejected: Option<String>,
    iceberg_rejected: Option<String>,
    lost: BTreeSet<String>,
    changed: BTreeSet<String>,
    added: BTreeSet<String>,
    disagreements: BTreeSet<String>,
    /// iceberg-rust's own output does not parse back to the same metadata.
    unstable: Option<String>,
    arco_rejects_iceberg_output: Option<String>,
    /// Keys from [`arco_required_keys`] missing from iceberg-rust's output.
    iceberg_output_omits: BTreeSet<String>,
    details: Vec<String>,
}

type View = BTreeMap<String, Value>;

/// Runs checks (a), (b) and (c) on one entry.
fn check(entry: &Entry) -> Outcome {
    let mut outcome = Outcome::default();
    let raw: Value = serde_json::from_slice(&entry.bytes).expect("corpus entry is JSON");

    let arco = match serde_json::from_slice::<ArcoMetadata>(&entry.bytes) {
        Ok(arco) => Some(arco),
        Err(err) => {
            outcome.arco_rejected = Some(err.to_string());
            None
        }
    };

    // (a) iceberg-rust parses the entry.
    let iceberg = match serde_json::from_slice::<IcebergMetadata>(&entry.bytes) {
        Ok(iceberg) => iceberg,
        Err(err) => {
            outcome.iceberg_rejected = Some(diagnose_rejection(&raw, &err));
            return outcome;
        }
    };

    let round_trip = serde_json::to_value(&iceberg).expect("iceberg-rust serializes its metadata");
    match serde_json::from_value::<IcebergMetadata>(round_trip.clone()) {
        Ok(reparsed) if reparsed == iceberg => {}
        Ok(_) => outcome.unstable = Some("re-parse differs from the first parse".to_string()),
        Err(err) => outcome.unstable = Some(err.to_string()),
    }
    if let Err(err) = serde_json::from_value::<ArcoMetadata>(round_trip.clone()) {
        outcome.arco_rejects_iceberg_output = Some(err.to_string());
    }
    outcome.iceberg_output_omits = arco_required_keys()
        .into_iter()
        .filter(|key| round_trip.get(key).is_none())
        .collect();

    let Some(arco) = arco else {
        return outcome;
    };
    let arco_view = modeled_view(&serde_json::to_value(&arco).expect("serialize Arco metadata"));

    // (b) The round trip keeps everything Arco's model has.
    let diff = diff_views(&arco_view, &modeled_view(&round_trip));
    outcome.lost = diff.lost;
    outcome.changed = diff.changed;
    outcome.added = diff.added;
    outcome.details.extend(
        diff.details
            .into_iter()
            .map(|detail| format!("(b) {detail}")),
    );

    // (c) iceberg-rust's typed model agrees with Arco's on every modeled field.
    let typed = typed_view(&iceberg);
    let paths: BTreeSet<&String> = arco_view.keys().chain(typed.keys()).collect();
    for path in paths {
        let (left, right) = (arco_view.get(path), typed.get(path));
        if left != right {
            outcome.disagreements.insert(path.clone());
            outcome.details.push(format!(
                "(c) {path}: Arco {}, iceberg-rust {}",
                show(left),
                show(right)
            ));
        }
    }
    outcome
}

/// What a view loses, changes and adds on its way from `before` to `after`.
#[derive(Debug, Default)]
struct ViewDiff {
    lost: BTreeSet<String>,
    changed: BTreeSet<String>,
    added: BTreeSet<String>,
    details: Vec<String>,
}

fn diff_views(before: &View, after: &View) -> ViewDiff {
    let mut diff = ViewDiff::default();
    for (path, value) in before {
        match after.get(path) {
            None => {
                diff.lost.insert(path.clone());
                diff.details.push(format!("lost {path}: Arco {value}"));
            }
            Some(other) if other != value => {
                diff.changed.insert(path.clone());
                diff.details.push(format!(
                    "changed {path}: Arco {value}, iceberg-rust {other}"
                ));
            }
            Some(_) => {}
        }
    }
    for (path, value) in after {
        if !before.contains_key(path) {
            diff.added.insert(path.clone());
            diff.details
                .push(format!("added {path}: iceberg-rust {value}"));
        }
    }
    diff
}

#[test]
fn strict_metadata_properties_default_only_for_omission() {
    let mut metadata = commit_flow_base();
    for invalid in [
        Value::Null,
        json!("owner"),
        json!([]),
        json!(true),
        json!({"owner": 42}),
        json!({"owner": null}),
        json!({"owner": {}}),
        json!({"owner": []}),
    ] {
        metadata["properties"] = invalid.clone();
        let bytes = serde_json::to_vec(&metadata).expect("metadata JSON");
        assert!(
            serde_json::from_slice::<ArcoMetadata>(&bytes).is_err(),
            "accepted properties {invalid}"
        );
    }

    metadata
        .as_object_mut()
        .expect("metadata object")
        .remove("properties");
    let bytes = serde_json::to_vec(&metadata).expect("metadata JSON");
    let decoded: ArcoMetadata = serde_json::from_slice(&bytes).expect("omitted properties");
    assert!(decoded.properties.is_empty());
    let encoded = serde_json::to_value(decoded).expect("Arco metadata");
    assert_eq!(encoded["properties"], json!({}));
}

/// The top-level keys Arco's `TableMetadata` cannot be read without, found by
/// removing each key in turn from a complete file Arco's model wrote.
fn arco_required_keys() -> BTreeSet<String> {
    let complete = serde_json::to_value(
        serde_json::from_value::<ArcoMetadata>(commit_flow_base()).expect("Arco reads its fixture"),
    )
    .expect("serialize Arco metadata");
    let keys = complete.as_object().expect("metadata is an object").keys();
    keys.filter(|key| {
        let mut without = complete.clone();
        without
            .as_object_mut()
            .expect("metadata is an object")
            .remove(*key);
        serde_json::from_value::<ArcoMetadata>(without).is_err()
    })
    .cloned()
    .collect()
}

fn show(value: Option<&Value>) -> String {
    value.map_or_else(|| "<absent>".to_string(), ToString::to_string)
}

/// Names the cause when iceberg-rust rejects an entry.
///
/// iceberg-rust deserializes metadata through an untagged enum, so a
/// structural mismatch only reports "did not match any variant". Parsing the
/// components on their own names the cause.
fn diagnose_rejection(raw: &Value, err: &serde_json::Error) -> String {
    let message = err.to_string();
    if !message.contains("did not match any variant") {
        return message;
    }
    let format_version = raw["format-version"].as_i64();
    if format_version == Some(3) && raw.get("next-row-id").is_none() {
        // Name every cause, not just the first: retry with a `next-row-id`.
        let mut with_next_row_id = raw.clone();
        with_next_row_id["next-row-id"] = json!(0);
        return match serde_json::from_value::<IcebergMetadata>(with_next_row_id.clone()) {
            Ok(_) => "v3 metadata has no next-row-id; it parses once one is added".to_string(),
            Err(err) => format!(
                "v3 metadata has no next-row-id; with one added: {}",
                diagnose_rejection(&with_next_row_id, &err)
            ),
        };
    }
    for schema in array(raw, "schemas") {
        if let Err(err) = serde_json::from_value::<IcebergSchema>(schema.clone()) {
            return format!("schema {}: {err}", schema["schema-id"]);
        }
    }
    for spec in array(raw, "partition-specs") {
        if let Err(err) = serde_json::from_value::<PartitionSpec>(spec.clone()) {
            return format!("partition spec {}: {err}", spec["spec-id"]);
        }
    }
    for order in array(raw, "sort-orders") {
        if let Err(err) = serde_json::from_value::<SortOrder>(order.clone()) {
            return format!("sort order {}: {err}", order["order-id"]);
        }
    }
    if format_version.is_some_and(|version| version >= 2) {
        for snapshot in array(raw, "snapshots") {
            let summary = snapshot.get("summary").cloned().unwrap_or(Value::Null);
            if let Err(err) = serde_json::from_value::<Summary>(summary) {
                return format!("snapshot {} summary: {err}", snapshot["snapshot-id"]);
            }
        }
    }
    if let Some(refs) = raw.get("refs").and_then(Value::as_object) {
        for (name, reference) in refs {
            if let Err(err) = serde_json::from_value::<SnapshotReference>(reference.clone()) {
                return format!("ref {name}: {err}");
            }
        }
    }
    message
}

fn array<'a>(value: &'a Value, key: &str) -> impl Iterator<Item = &'a Value> {
    value
        .get(key)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
}

fn insert(view: &mut View, path: String, value: Option<&Value>) {
    if let Some(value) = value.filter(|value| !value.is_null()) {
        view.insert(path, value.clone());
    }
}

/// The fields Arco's `TableMetadata` models, flattened from metadata JSON.
///
/// Objects identified by an ID (schemas, fields, specs, sort orders,
/// snapshots, refs) are keyed by that ID, so the order of the schemas, specs,
/// sort orders and snapshots does not matter; iceberg-rust keeps them in hash
/// maps. Each such object also gets a marker path, so an object without
/// modeled children still counts. Field order does matter, so each schema and
/// partition spec also records its ordered field IDs under `field-ids`. JSON
/// `null` is treated as absent: Arco writes `"current-snapshot-id": null`
/// where iceberg-rust omits the key.
fn modeled_view(metadata: &Value) -> View {
    let mut view = View::new();
    for key in [
        "format-version",
        "table-uuid",
        "location",
        "last-sequence-number",
        "last-updated-ms",
        "last-column-id",
        "current-schema-id",
        "current-snapshot-id",
        "default-spec-id",
        "last-partition-id",
        "default-sort-order-id",
    ] {
        insert(&mut view, key.to_string(), metadata.get(key));
    }
    if let Some(properties) = metadata.get("properties").and_then(Value::as_object) {
        for (key, value) in properties {
            insert(&mut view, format!("properties/{key}"), Some(value));
        }
    }
    for schema in array(metadata, "schemas") {
        let id = &schema["schema-id"];
        view.insert(format!("schemas/{id}"), Value::Bool(true));
        insert(&mut view, format!("schemas/{id}/type"), schema.get("type"));
        let field_ids: Vec<&Value> = array(schema, "fields").map(|field| &field["id"]).collect();
        view.insert(format!("schemas/{id}/field-ids"), json!(field_ids));
        for field in array(schema, "fields") {
            let field_id = &field["id"];
            for key in ["name", "required", "type"] {
                insert(
                    &mut view,
                    format!("schemas/{id}/fields/{field_id}/{key}"),
                    field.get(key),
                );
            }
        }
    }
    for spec in array(metadata, "partition-specs") {
        let id = &spec["spec-id"];
        view.insert(format!("partition-specs/{id}"), Value::Bool(true));
        let field_ids: Vec<&Value> = array(spec, "fields")
            .map(|field| &field["field-id"])
            .collect();
        view.insert(format!("partition-specs/{id}/field-ids"), json!(field_ids));
        for field in array(spec, "fields") {
            let field_id = &field["field-id"];
            for key in ["source-id", "name", "transform"] {
                insert(
                    &mut view,
                    format!("partition-specs/{id}/fields/{field_id}/{key}"),
                    field.get(key),
                );
            }
        }
    }
    for order in array(metadata, "sort-orders") {
        let id = &order["order-id"];
        view.insert(format!("sort-orders/{id}"), Value::Bool(true));
        for (position, field) in array(order, "fields").enumerate() {
            for key in ["source-id", "transform", "direction", "null-order"] {
                insert(
                    &mut view,
                    format!("sort-orders/{id}/fields/{position}/{key}"),
                    field.get(key),
                );
            }
        }
    }
    for snapshot in array(metadata, "snapshots") {
        let id = &snapshot["snapshot-id"];
        view.insert(format!("snapshots/{id}"), Value::Bool(true));
        for key in [
            "parent-snapshot-id",
            "sequence-number",
            "timestamp-ms",
            "manifest-list",
            "schema-id",
        ] {
            insert(
                &mut view,
                format!("snapshots/{id}/{key}"),
                snapshot.get(key),
            );
        }
        if let Some(summary) = snapshot.get("summary").and_then(Value::as_object) {
            for (key, value) in summary {
                insert(
                    &mut view,
                    format!("snapshots/{id}/summary/{key}"),
                    Some(value),
                );
            }
        }
    }
    for (position, entry) in array(metadata, "snapshot-log").enumerate() {
        for key in ["snapshot-id", "timestamp-ms"] {
            insert(
                &mut view,
                format!("snapshot-log/{position}/{key}"),
                entry.get(key),
            );
        }
    }
    for (position, entry) in array(metadata, "metadata-log").enumerate() {
        for key in ["metadata-file", "timestamp-ms"] {
            insert(
                &mut view,
                format!("metadata-log/{position}/{key}"),
                entry.get(key),
            );
        }
    }
    if let Some(refs) = metadata.get("refs").and_then(Value::as_object) {
        for (name, reference) in refs {
            view.insert(format!("refs/{name}"), Value::Bool(true));
            for key in ["snapshot-id", "type"] {
                insert(&mut view, format!("refs/{name}/{key}"), reference.get(key));
            }
        }
    }
    view
}

/// The same paths as [`modeled_view`], read from iceberg-rust's typed model
/// through its accessors rather than from its JSON form.
fn typed_view(metadata: &IcebergMetadata) -> View {
    let mut view = View::new();
    let format_version = match metadata.format_version() {
        FormatVersion::V1 => 1,
        FormatVersion::V2 => 2,
        FormatVersion::V3 => 3,
    };
    view.insert("format-version".to_string(), json!(format_version));
    view.insert("table-uuid".to_string(), json!(metadata.uuid().to_string()));
    view.insert("location".to_string(), json!(metadata.location()));
    view.insert(
        "last-sequence-number".to_string(),
        json!(metadata.last_sequence_number()),
    );
    view.insert(
        "last-updated-ms".to_string(),
        json!(metadata.last_updated_ms()),
    );
    view.insert(
        "last-column-id".to_string(),
        json!(metadata.last_column_id()),
    );
    view.insert(
        "current-schema-id".to_string(),
        json!(metadata.current_schema_id()),
    );
    if let Some(snapshot_id) = metadata.current_snapshot_id() {
        view.insert("current-snapshot-id".to_string(), json!(snapshot_id));
    }
    view.insert(
        "default-spec-id".to_string(),
        json!(metadata.default_partition_spec_id()),
    );
    view.insert(
        "last-partition-id".to_string(),
        json!(metadata.last_partition_id()),
    );
    view.insert(
        "default-sort-order-id".to_string(),
        json!(metadata.default_sort_order_id()),
    );
    for (key, value) in metadata.properties() {
        view.insert(format!("properties/{key}"), json!(value));
    }
    for schema in metadata.schemas_iter() {
        let id = schema.schema_id();
        view.insert(format!("schemas/{id}"), Value::Bool(true));
        view.insert(format!("schemas/{id}/type"), json!("struct"));
        let field_ids: Vec<i32> = schema
            .as_struct()
            .fields()
            .iter()
            .map(|field| field.id)
            .collect();
        view.insert(format!("schemas/{id}/field-ids"), json!(field_ids));
        for field in schema.as_struct().fields() {
            let prefix = format!("schemas/{id}/fields/{}", field.id);
            view.insert(format!("{prefix}/name"), json!(field.name));
            view.insert(format!("{prefix}/required"), json!(field.required));
            view.insert(
                format!("{prefix}/type"),
                serde_json::to_value(field.field_type.as_ref()).expect("serialize field type"),
            );
        }
    }
    for spec in metadata.partition_specs_iter() {
        let id = spec.spec_id();
        view.insert(format!("partition-specs/{id}"), Value::Bool(true));
        let field_ids: Vec<i32> = spec.fields().iter().map(|field| field.field_id).collect();
        view.insert(format!("partition-specs/{id}/field-ids"), json!(field_ids));
        for field in spec.fields() {
            let prefix = format!("partition-specs/{id}/fields/{}", field.field_id);
            view.insert(format!("{prefix}/source-id"), json!(field.source_id));
            view.insert(format!("{prefix}/name"), json!(field.name));
            view.insert(
                format!("{prefix}/transform"),
                json!(field.transform.to_string()),
            );
        }
    }
    for order in metadata.sort_orders_iter() {
        let id = order.order_id;
        view.insert(format!("sort-orders/{id}"), Value::Bool(true));
        for (position, field) in order.fields.iter().enumerate() {
            let prefix = format!("sort-orders/{id}/fields/{position}");
            view.insert(format!("{prefix}/source-id"), json!(field.source_id));
            view.insert(
                format!("{prefix}/transform"),
                json!(field.transform.to_string()),
            );
            view.insert(
                format!("{prefix}/direction"),
                serde_json::to_value(field.direction).expect("serialize sort direction"),
            );
            view.insert(
                format!("{prefix}/null-order"),
                serde_json::to_value(field.null_order).expect("serialize null order"),
            );
        }
    }
    for snapshot in metadata.snapshots() {
        let prefix = format!("snapshots/{}", snapshot.snapshot_id());
        view.insert(prefix.clone(), Value::Bool(true));
        if let Some(parent) = snapshot.parent_snapshot_id() {
            view.insert(format!("{prefix}/parent-snapshot-id"), json!(parent));
        }
        view.insert(
            format!("{prefix}/sequence-number"),
            json!(snapshot.sequence_number()),
        );
        view.insert(
            format!("{prefix}/timestamp-ms"),
            json!(snapshot.timestamp_ms()),
        );
        view.insert(
            format!("{prefix}/manifest-list"),
            json!(snapshot.manifest_list()),
        );
        if let Some(schema_id) = snapshot.schema_id() {
            view.insert(format!("{prefix}/schema-id"), json!(schema_id));
        }
        let summary = snapshot.summary();
        view.insert(
            format!("{prefix}/summary/operation"),
            serde_json::to_value(&summary.operation).expect("serialize operation"),
        );
        for (key, value) in &summary.additional_properties {
            view.insert(format!("{prefix}/summary/{key}"), json!(value));
        }
    }
    for (position, entry) in metadata.history().iter().enumerate() {
        view.insert(
            format!("snapshot-log/{position}/snapshot-id"),
            json!(entry.snapshot_id),
        );
        view.insert(
            format!("snapshot-log/{position}/timestamp-ms"),
            json!(entry.timestamp_ms),
        );
    }
    for (position, entry) in metadata.metadata_log().iter().enumerate() {
        view.insert(
            format!("metadata-log/{position}/metadata-file"),
            json!(entry.metadata_file),
        );
        view.insert(
            format!("metadata-log/{position}/timestamp-ms"),
            json!(entry.timestamp_ms),
        );
    }
    // TableMetadata has no public accessor for the whole refs map. Its v2 and
    // v3 serializations write the in-memory map unchanged, but the v1 form has
    // no refs field, so a v1 table is first upgraded in memory with the
    // library's own builder, which changes no ref. That shows the refs the v1
    // parse kept: only the `main` it rebuilds from `current-snapshot-id`. Any
    // other ref in the file is already gone, and the upgrade cannot restore
    // it.
    let with_refs = if metadata.format_version() == FormatVersion::V1 {
        TableMetadataBuilder::new_from_metadata(metadata.clone(), None)
            .upgrade_format_version(FormatVersion::V2)
            .expect("upgrade v1 metadata in memory")
            .build()
            .expect("build the upgraded metadata")
            .metadata
    } else {
        metadata.clone()
    };
    let serialized = serde_json::to_value(&with_refs).expect("serialize iceberg metadata");
    if let Some(refs) = serialized.get("refs").and_then(Value::as_object) {
        for (name, reference) in refs {
            let reference: SnapshotReference =
                serde_json::from_value(reference.clone()).expect("typed snapshot reference");
            view.insert(format!("refs/{name}"), Value::Bool(true));
            view.insert(
                format!("refs/{name}/snapshot-id"),
                json!(reference.snapshot_id),
            );
            let kind = if reference.is_branch() {
                "branch"
            } else {
                "tag"
            };
            view.insert(format!("refs/{name}/type"), json!(kind));
        }
    }
    view
}

/// Checks every entry against its expectation, prints the report and fails
/// on any mismatch or on an entry without an expectation.
fn assert_corpus(entries: &[Entry]) {
    assert!(!entries.is_empty(), "the corpus must not be empty");
    let mut report = String::new();
    let mut mismatches = Vec::new();
    for entry in entries {
        let outcome = check(entry);
        let _ = writeln!(
            report,
            "\n== {} [{:?}] arco-parses={} iceberg-parses={}",
            entry.name,
            entry.origin,
            outcome.arco_rejected.is_none(),
            outcome.iceberg_rejected.is_none()
        );
        if let Some(reason) = &outcome.arco_rejected {
            let _ = writeln!(report, "   Arco's model rejects it: {reason}");
        }
        if let Some(reason) = &outcome.iceberg_rejected {
            let _ = writeln!(report, "   (a) iceberg-rust rejects it: {reason}");
        }
        if let Some(reason) = &outcome.unstable {
            let _ = writeln!(report, "   iceberg-rust round trip is unstable: {reason}");
        }
        if let Some(reason) = &outcome.arco_rejects_iceberg_output {
            let _ = writeln!(
                report,
                "   Arco's model cannot read iceberg-rust's output: {reason}; omitted {:?}",
                outcome.iceberg_output_omits
            );
        }
        for detail in &outcome.details {
            let _ = writeln!(report, "   {detail}");
        }
        let _ = writeln!(
            report,
            "   observed: lost={:?} changed={:?} added={:?} disagreements={:?}",
            outcome.lost, outcome.changed, outcome.added, outcome.disagreements
        );

        let Some(expected) = expectation_for(entry) else {
            mismatches.push(format!(
                "{}: no expectation for this corpus entry",
                entry.name
            ));
            continue;
        };
        mismatches.extend(compare(entry, expected, &outcome));
    }
    eprintln!("{report}");
    assert!(
        mismatches.is_empty(),
        "metadata corpus findings differ from EXPECTATIONS:\n  {}",
        mismatches.join("\n  ")
    );
}

/// The expectation for `entry`. A frozen file is checked against
/// [`PRE_STOPGAP_EXPECTATIONS`] first, where what Arco wrote before the
/// stopgap differs from what it writes now.
fn expectation_for(entry: &Entry) -> Option<&'static Expectation> {
    let pre_stopgap = PRE_STOPGAP_EXPECTATIONS
        .iter()
        .filter(|_| entry.origin == Origin::Frozen);
    pre_stopgap
        .chain(EXPECTATIONS)
        .find(|expected| expected.name == entry.name)
}

fn compare(entry: &Entry, expected: &Expectation, outcome: &Outcome) -> Vec<String> {
    let mut mismatches = Vec::new();
    let name = &entry.name;
    match (expected.arco_rejects, &outcome.arco_rejected) {
        (None, None) => {}
        (Some(needle), Some(reason)) if reason.contains(needle) => {}
        (expected, observed) => mismatches.push(format!(
            "{name}: Arco's model rejection: expected {expected:?}, observed {observed:?}"
        )),
    }
    match (expected.iceberg_rejects, &outcome.iceberg_rejected) {
        (None, None) => {}
        (Some(needle), Some(reason)) if reason.contains(needle) => {}
        (expected, observed) => mismatches.push(format!(
            "{name}: (a) iceberg-rust rejection: expected {expected:?}, observed {observed:?}"
        )),
    }
    if let Some(reason) = &outcome.unstable {
        mismatches.push(format!(
            "{name}: iceberg-rust round trip is unstable: {reason}"
        ));
    }
    for (label, expected, observed) in [
        ("(b) lost", expected.lost, &outcome.lost),
        ("(b) changed", expected.changed, &outcome.changed),
        ("(b) added", expected.added, &outcome.added),
        (
            "(c) disagreements",
            expected.disagreements,
            &outcome.disagreements,
        ),
    ] {
        let expected: BTreeSet<String> = expected.iter().map(ToString::to_string).collect();
        if &expected != observed {
            mismatches.push(format!(
                "{name}: {label}: expected {expected:?}, observed {observed:?}"
            ));
        }
    }
    if outcome.iceberg_rejected.is_none() {
        let expected: BTreeSet<String> = expected
            .iceberg_output_omits
            .iter()
            .map(ToString::to_string)
            .collect();
        if expected != outcome.iceberg_output_omits {
            mismatches.push(format!(
                "{name}: iceberg-rust's output omits Arco-required keys: expected {expected:?}, observed {:?}",
                outcome.iceberg_output_omits
            ));
        }
        // Check the raw output before restoring any omitted fields.
        if outcome.iceberg_output_omits.is_empty() != outcome.arco_rejects_iceberg_output.is_none()
        {
            mismatches.push(format!(
                "{name}: Arco's model reading iceberg-rust's output: omitted keys {:?}, error {:?}",
                outcome.iceberg_output_omits, outcome.arco_rejects_iceberg_output
            ));
        }
    }
    mismatches
}

// ---------------------------------------------------------------------------
// Fixtures and engine inputs.
// ---------------------------------------------------------------------------

fn loc(table: &str) -> String {
    format!("{SCOPE}/warehouse/sales/{table}")
}

/// Shapes Arco's existing tests seed as table metadata.
fn existing_fixtures() -> Vec<Entry> {
    vec![
        // tests/governed_locations.rs `put_registerable_metadata`.
        Entry::json(
            "fixture-governed-locations-registerable",
            Origin::Fixture,
            &json!({
                "format-version": 2,
                "table-uuid": "550e8400-e29b-41d4-a716-446655440000",
                "location": "gs://bucket/warehouse/orders/staged",
                "last-sequence-number": 0,
                "last-updated-ms": 1_700_000_000_000_i64,
                "last-column-id": 1,
                "current-schema-id": 0,
                "schemas": [{
                    "schema-id": 0,
                    "type": "struct",
                    "fields": [{"id": 1, "name": "id", "type": "long", "required": true}]
                }],
                "current-snapshot-id": null,
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": [],
                "properties": {},
                "default-spec-id": 0,
                "partition-specs": [{"spec-id": 0, "fields": []}],
                "last-partition-id": 0,
                "refs": {},
                "default-sort-order-id": 0,
                "sort-orders": [{"order-id": 0, "fields": []}]
            }),
        ),
        Entry::json(
            "fixture-commit-flow-base",
            Origin::Fixture,
            &commit_flow_base(),
        ),
        // The schemaless shape the GC, reconciler, roundtrip and types unit
        // tests seed (src/gc.rs `metadata_json`, tests/reconciliation_tests.rs,
        // tests/roundtrip.rs, src/types/table.rs). Not only a test shape:
        // register persists it (`register-schemaless`).
        Entry::json(
            "fixture-schemaless",
            Origin::Fixture,
            &json!({
                "format-version": 2,
                "table-uuid": "550e8400-e29b-41d4-a716-446655440000",
                "location": "gs://bucket/warehouse/table",
                "last-sequence-number": 3,
                "last-updated-ms": 1_704_067_200_000_i64,
                "last-column-id": 3,
                "current-schema-id": 0,
                "schemas": [],
                "snapshots": [],
                "snapshot-log": [],
                "metadata-log": [
                    {"timestamp-ms": 1_704_067_100_000_i64, "metadata-file": "metadata/v1.metadata.json"}
                ],
                "properties": {},
                "default-spec-id": 0,
                "partition-specs": [],
                "last-partition-id": 0,
                "default-sort-order-id": 0,
                "sort-orders": []
            }),
        ),
    ]
}

/// `tests/commit_flow.rs` `base_metadata`, as Arco's model serializes it.
/// arco-integration-tests' `seed_iceberg_table` writes the same shape.
fn commit_flow_base() -> Value {
    json!({
        "format-version": 2,
        "table-uuid": "0b8f5b1e-2f43-4a39-8a6f-3c2d1e0f9a87",
        "location": loc("orders"),
        "last-sequence-number": 0,
        "last-updated-ms": 1_700_000_000_000_i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [{
            "schema-id": 0,
            "type": "struct",
            "fields": [{"id": 1, "name": "id", "required": false, "type": "string"}]
        }],
        "current-snapshot-id": null,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "properties": {},
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 0,
        "refs": {},
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}]
    })
}

/// The metadata `test_register_table_then_commit_with_uuid_assert_succeeds`
/// in `src/routes/tables.rs` registers, as Arco's model serializes it:
/// `current-schema-id` 0, no schemas, no specs, no sort orders.
fn schemaless_register_input() -> Value {
    json!({
        "format-version": 2,
        "table-uuid": "5d2c1b0a-9f8e-4d7c-a6b5-c4d3e2f1a0b9",
        "location": loc("imported_schemaless"),
        "last-sequence-number": 0,
        "last-updated-ms": 1_234_567_890_000_i64,
        "last-column-id": 1,
        "current-schema-id": 0,
        "schemas": [],
        "current-snapshot-id": null,
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "properties": {},
        "default-spec-id": 0,
        "partition-specs": [],
        "last-partition-id": 0,
        "refs": {},
        "default-sort-order-id": 0,
        "sort-orders": []
    })
}

/// A v2 file as an engine writes it, with the fields Arco's model drops:
/// a field doc, identifier-field-ids, statistics, partition statistics and
/// ref retention. The decimal type uses the Java writer's spelling.
fn engine_v2_input() -> Value {
    let location = loc("imported_v2");
    json!({
        "format-version": 2,
        "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
        "location": location,
        "last-sequence-number": 2,
        "last-updated-ms": 1_700_000_200_000_i64,
        "last-column-id": 4,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "identifier-field-ids": [1],
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long", "doc": "order id"},
                {"id": 2, "name": "amount", "required": false, "type": "decimal(10, 2)"},
                {"id": 3, "name": "placed_at", "required": false, "type": "timestamptz"},
                {"id": 4, "name": "region", "required": false, "type": "string"}
            ]
        }],
        "default-spec-id": 0,
        "partition-specs": [{
            "spec-id": 0,
            "fields": [{"name": "placed_at_day", "transform": "day", "source-id": 3, "field-id": 1000}]
        }],
        "last-partition-id": 1000,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {"owner": "engine", "write.parquet.compression-codec": "zstd"},
        "current-snapshot-id": 2,
        "refs": {
            "main": {"snapshot-id": 2, "type": "branch"},
            "audit": {
                "snapshot-id": 1,
                "type": "branch",
                "min-snapshots-to-keep": 2,
                "max-snapshot-age-ms": 86_400_000
            },
            "release": {"snapshot-id": 1, "type": "tag", "max-ref-age-ms": 604_800_000}
        },
        "snapshots": [
            {
                "sequence-number": 1,
                "snapshot-id": 1,
                "timestamp-ms": 1_700_000_100_000_i64,
                "summary": {"operation": "append", "added-data-files": "1", "added-records": "10"},
                "manifest-list": format!("{location}/metadata/snap-1.avro"),
                "schema-id": 0
            },
            {
                "sequence-number": 2,
                "snapshot-id": 2,
                "parent-snapshot-id": 1,
                "timestamp-ms": 1_700_000_200_000_i64,
                "summary": {"operation": "overwrite"},
                "manifest-list": format!("{location}/metadata/snap-2.avro"),
                "schema-id": 0
            }
        ],
        "statistics": [{
            "snapshot-id": 2,
            "statistics-path": format!("{location}/metadata/stats-2.puffin"),
            "file-size-in-bytes": 1024,
            "file-footer-size-in-bytes": 64,
            "blob-metadata": [{
                "type": "apache-datasketches-theta-v1",
                "snapshot-id": 2,
                "sequence-number": 2,
                "fields": [1],
                "properties": {"ndv": "10"}
            }]
        }],
        "partition-statistics": [{
            "snapshot-id": 2,
            "statistics-path": format!("{location}/metadata/partition-stats-2.parquet"),
            "file-size-in-bytes": 512
        }],
        "snapshot-log": [
            {"timestamp-ms": 1_700_000_100_000_i64, "snapshot-id": 1},
            {"timestamp-ms": 1_700_000_200_000_i64, "snapshot-id": 2}
        ],
        "metadata-log": [
            {"timestamp-ms": 1_700_000_000_000_i64, "metadata-file": format!("{location}/metadata/00001-3d2ba1c5.metadata.json")}
        ]
    })
}

/// A v1 file as a Java writer produces it: `schema` and `partition-spec`
/// alongside the lists, the `-1` current-snapshot sentinel, and no
/// `last-sequence-number` (v1 has no sequence numbers).
fn engine_v1_java_input() -> Value {
    json!({
        "format-version": 1,
        "table-uuid": "4b1f8f0e-6a55-4c38-9a8c-2f2c7d7a1e10",
        "location": loc("imported_v1_java"),
        "last-updated-ms": 1_700_000_000_000_i64,
        "last-column-id": 2,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "data", "required": false, "type": "string"}
            ]
        },
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "data", "required": false, "type": "string"}
            ]
        }],
        "partition-spec": [],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": -1,
        "refs": {},
        "snapshots": [],
        "statistics": [],
        "partition-statistics": [],
        "snapshot-log": [],
        "metadata-log": []
    })
}

/// The v1 Java file plus `last-sequence-number: 0`, which Arco's model
/// requires: the only kind of v1 file Arco's register route accepts.
fn engine_v1_arco_readable_input() -> Value {
    let mut value = engine_v1_java_input();
    value["table-uuid"] = json!("7e0c1b7a-9d34-4f5e-8c1d-5b6a7f8e9d0c");
    value["location"] = json!(loc("imported_v1"));
    value["last-sequence-number"] = json!(0);
    value
}

/// A v3 file with row lineage (`next-row-id`, `first-row-id`,
/// `added-rows`), field defaults and a v3-only type.
fn engine_v3_input() -> Value {
    let location = loc("imported_v3");
    json!({
        "format-version": 3,
        "table-uuid": "1f6d3c2b-8a9e-4b7c-9d0e-2a3b4c5d6e7f",
        "location": location,
        "last-sequence-number": 1,
        "last-updated-ms": 1_700_000_100_000_i64,
        "last-column-id": 3,
        "current-schema-id": 0,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"},
                {"id": 2, "name": "event_ts", "required": false, "type": "timestamp_ns"},
                {
                    "id": 3,
                    "name": "region",
                    "required": false,
                    "type": "string",
                    "initial-default": "unknown",
                    "write-default": "unknown"
                }
            ]
        }],
        "default-spec-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "last-partition-id": 999,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {},
        "current-snapshot-id": 1,
        "refs": {"main": {"snapshot-id": 1, "type": "branch"}},
        "snapshots": [{
            "sequence-number": 1,
            "snapshot-id": 1,
            "timestamp-ms": 1_700_000_100_000_i64,
            "summary": {"operation": "append"},
            "manifest-list": format!("{location}/metadata/snap-1.avro"),
            "schema-id": 0,
            "first-row-id": 0,
            "added-rows": 10
        }],
        "next-row-id": 10,
        "snapshot-log": [{"timestamp-ms": 1_700_000_100_000_i64, "snapshot-id": 1}],
        "metadata-log": []
    })
}

// ---------------------------------------------------------------------------
// Live harness: Arco's own routes over an in-memory backend.
// ---------------------------------------------------------------------------

struct Harness {
    backend: Arc<dyn StorageBackend>,
    app: Router,
    entries: Vec<Entry>,
    /// Historical corpus files whose commits Arco now refuses.
    refused: Vec<&'static str>,
}

impl Harness {
    async fn new() -> Self {
        let backend: Arc<dyn StorageBackend> = Arc::new(MemoryBackend::new());
        let scoped =
            ScopedStorage::new(Arc::clone(&backend), TENANT, WORKSPACE).expect("scoped storage");
        let compactor = Arc::new(Tier1Compactor::new(scoped.clone()));
        let writer = CatalogWriter::new(scoped).with_sync_compactor(compactor);
        writer.initialize().await.expect("init catalog");
        writer
            .create_namespace("sales", None, WriteOptions::default())
            .await
            .expect("create namespace");
        let config = IcebergConfig {
            allow_write: true,
            allow_table_crud: true,
            allow_multi_table_transactions: true,
            ..Default::default()
        };
        let state = IcebergState::with_config(Arc::clone(&backend), config)
            .with_compactor_factory(Arc::new(Tier1CompactorFactory));
        Self {
            backend,
            app: iceberg_router(state),
            entries: Vec::new(),
            refused: Vec::new(),
        }
    }

    async fn send(&self, method: &str, uri: &str, body: Option<&Value>) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("X-Tenant-Id", TENANT)
            .header("X-Workspace-Id", WORKSPACE)
            .header("Idempotency-Key", uuid::Uuid::now_v7().to_string())
            .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
            .expect("request");
        let response = self.app.clone().oneshot(request).await.expect("response");
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let value = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes)
                .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).to_string()))
        };
        (status, value)
    }

    async fn ok(&self, method: &str, uri: &str, body: Option<&Value>) -> Value {
        let (status, value) = self.send(method, uri, body).await;
        assert!(
            status.is_success(),
            "{method} {uri} failed with {status}: {value}"
        );
        value
    }

    /// Records the file at `metadata_location` under `name`.
    async fn record(&mut self, name: &str, metadata_location: &str) {
        let bytes = self
            .backend
            .get(metadata_location)
            .await
            .unwrap_or_else(|err| panic!("read {metadata_location}: {err}"));
        self.entries
            .push(Entry::new(name, Origin::Live, bytes.to_vec()));
    }

    async fn create(&mut self, name: &str, body: Value) {
        let response = self
            .ok("POST", "/v1/arco/namespaces/sales/tables", Some(&body))
            .await;
        let location = location_of(&response);
        self.record(name, &location).await;
    }

    async fn commit(&mut self, name: &str, table: &str, updates: Value) {
        let body = json!({"requirements": [], "updates": updates});
        let response = self
            .ok(
                "POST",
                &format!("/v1/arco/namespaces/sales/tables/{table}"),
                Some(&body),
            )
            .await;
        let location = location_of(&response);
        self.record(name, &location).await;
    }

    async fn assert_commit_refused(&self, table: &str, updates: Value, message: &str) {
        let before = self.current_location(table).await;
        let body = json!({"requirements": [], "updates": updates});
        let (status, response) = self
            .send(
                "POST",
                &format!("/v1/arco/namespaces/sales/tables/{table}"),
                Some(&body),
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{table}: {response}");
        assert_eq!(
            response,
            json!({"error": {"code": 400, "type": "BadRequestException", "message": message}}),
            "{table}"
        );
        assert_eq!(self.current_location(table).await, before, "{table}");
    }

    async fn stage(&self, path: &str, metadata: &Value) {
        self.backend
            .put(
                path,
                bytes::Bytes::from(serde_json::to_vec(metadata).expect("serialize metadata")),
                WritePrecondition::None,
            )
            .await
            .expect("stage metadata file");
    }

    async fn register(&mut self, name: &str, table: &str, input: &Value) {
        let input_path = format!("{}/metadata/00003-engine.metadata.json", loc(table));
        self.stage(&input_path, input).await;
        let body = json!({"name": table, "metadata-location": input_path});
        let response = self
            .ok("POST", "/v1/arco/namespaces/sales/register", Some(&body))
            .await;
        let location = location_of(&response);
        self.record(name, &location).await;
    }

    async fn current_location(&self, table: &str) -> String {
        let response = self
            .ok(
                "GET",
                &format!("/v1/arco/namespaces/sales/tables/{table}"),
                None,
            )
            .await;
        location_of(&response)
    }
}

fn location_of(response: &Value) -> String {
    response["metadata-location"]
        .as_str()
        .unwrap_or_else(|| panic!("response has no metadata-location: {response}"))
        .to_string()
}

fn simple_schema() -> Value {
    json!({
        "type": "struct",
        "schema-id": 0,
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long"},
            {"id": 2, "name": "data", "required": false, "type": "string"}
        ]
    })
}

/// A schema with docs, identifier fields, a decimal and nested struct, list
/// and map columns whose IDs are above the top-level ones.
fn rich_schema() -> Value {
    json!({
        "type": "struct",
        "schema-id": 0,
        "identifier-field-ids": [1],
        "fields": [
            {"id": 1, "name": "id", "required": true, "type": "long", "doc": "order id"},
            {"id": 2, "name": "placed_at", "required": false, "type": "timestamptz"},
            {"id": 3, "name": "amount", "required": false, "type": "decimal(10, 2)"},
            {
                "id": 4,
                "name": "location",
                "required": false,
                "type": {
                    "type": "struct",
                    "fields": [
                        {"id": 7, "name": "lat", "required": false, "type": "double", "doc": "latitude"},
                        {"id": 8, "name": "lon", "required": false, "type": "double"}
                    ]
                }
            },
            {
                "id": 5,
                "name": "tags",
                "required": false,
                "type": {"type": "list", "element-id": 9, "element": "string", "element-required": false}
            },
            {
                "id": 6,
                "name": "attributes",
                "required": false,
                "type": {
                    "type": "map",
                    "key-id": 10,
                    "key": "string",
                    "value-id": 11,
                    "value": "string",
                    "value-required": false
                }
            }
        ]
    })
}

fn snapshot(id: i64, parent: Option<i64>, sequence: Option<i64>, summary: Value) -> Value {
    let mut snapshot = json!({
        "snapshot-id": id,
        "timestamp-ms": 1_700_000_000_000_i64 + id * 1_000,
        "manifest-list": format!("{SCOPE}/warehouse/manifests/snap-{id}.avro"),
        "summary": summary,
        "schema-id": 0
    });
    if let Some(parent) = parent {
        snapshot["parent-snapshot-id"] = json!(parent);
    }
    if let Some(sequence) = sequence {
        snapshot["sequence-number"] = json!(sequence);
    }
    snapshot
}

fn set_ref(name: &str, kind: &str, snapshot_id: i64) -> Value {
    json!({"action": "set-snapshot-ref", "ref-name": name, "type": kind, "snapshot-id": snapshot_id})
}

/// What the live scenarios produced.
struct LiveCorpus {
    /// The files Arco wrote, plus the register inputs.
    entries: Vec<Entry>,
    /// Historical corpus files whose commits Arco now refuses.
    refused: Vec<&'static str>,
}

impl LiveCorpus {
    fn dump(&self) {
        let Some(dir) = std::env::var_os(DUMP_ENV) else {
            return;
        };
        let dir = PathBuf::from(dir);
        std::fs::create_dir(&dir).expect("dump requires a new directory in an existing parent");
        for entry in self.entries.iter().filter(|e| e.origin == Origin::Live) {
            let path = dir.join(format!("{}.metadata.json", entry.name));
            std::fs::File::create_new(path)
                .expect("create new dump file")
                .write_all(&entry.bytes)
                .expect("write dumped metadata");
        }
    }
}

/// Scenarios the interim stopgap (#566) refuses with a 400 naming ADR-047.
/// Each still has a frozen file: what Arco wrote before the stopgap.
const STOPGAP_REFUSED: &[&str] = &["commit-upgrade-to-v3"];

/// Drives every write path that produces table metadata and returns the
/// files it wrote, plus the register inputs and the refused scenarios.
async fn live_corpus() -> LiveCorpus {
    let mut h = Harness::new().await;
    create_and_commit_scenarios(&mut h).await;
    register_scenarios(&mut h).await;
    transaction_scenarios(&mut h).await;
    LiveCorpus {
        entries: h.entries,
        refused: h.refused,
    }
}

/// Create, then single-table commits, including the shapes iceberg-rust
/// rejects.
async fn create_and_commit_scenarios(h: &mut Harness) {
    // Create: no spec or order (explicit defaults), then partitioned and sorted with
    // nested types (last-partition-id 0, last-column-id from top level only).
    h.create(
        "create-unpartitioned",
        json!({"name": "events", "schema": simple_schema()}),
    )
    .await;
    h.create(
        "create-partitioned-sorted",
        json!({
            "name": "orders",
            "schema": rich_schema(),
            "partition-spec": {
                "spec-id": 0,
                "fields": [
                    {"field-id": 1000, "source-id": 2, "name": "placed_at_day", "transform": "day"},
                    {"field-id": 1001, "source-id": 1, "name": "id_bucket", "transform": "bucket[16]"}
                ]
            },
            "write-order": {
                "order-id": 1,
                "fields": [
                    {"source-id": 1, "transform": "identity", "direction": "asc", "null-order": "nulls-first"}
                ]
            },
            "properties": {"owner": "data-eng", "write.format.default": "parquet"}
        }),
    )
    .await;

    // Single-table commits on the partitioned table.
    h.commit(
        "commit-append",
        "orders",
        json!([
            {
                "action": "add-snapshot",
                "snapshot": snapshot(1, None, Some(1), json!({"operation": "append", "added-data-files": "1"}))
            },
            set_ref("main", "branch", 1)
        ]),
    )
    .await;
    h.commit(
        "commit-branch-and-tag",
        "orders",
        json!([
            {
                "action": "add-snapshot",
                "snapshot": snapshot(2, Some(1), Some(2), json!({"operation": "overwrite"}))
            },
            set_ref("main", "branch", 2),
            {
                "action": "set-snapshot-ref",
                "ref-name": "audit",
                "type": "branch",
                "snapshot-id": 1,
                "min-snapshots-to-keep": 3,
                "max-snapshot-age-ms": 86_400_000
            },
            {
                "action": "set-snapshot-ref",
                "ref-name": "v1",
                "type": "tag",
                "snapshot-id": 1,
                "max-ref-age-ms": 604_800_000
            }
        ]),
    )
    .await;
    let mut evolved = rich_schema();
    evolved["schema-id"] = json!(1);
    evolved["fields"].as_array_mut().expect("fields").push(
        json!({"id": 12, "name": "note", "required": false, "type": "string", "doc": "free text"}),
    );
    h.commit(
        "commit-schema-evolution",
        "orders",
        json!([
            {"action": "add-schema", "schema": evolved, "last-column-id": 12},
            {"action": "set-current-schema", "schema-id": 1}
        ]),
    )
    .await;
    // `add-partition-spec` is the action name Arco accepts before the interim
    // fix; the spec name is `add-spec`.
    h.commit(
        "commit-partition-and-sort-evolution",
        "orders",
        json!([
            {
                "action": "add-partition-spec",
                "spec": {
                    "spec-id": 1,
                    "fields": [{"field-id": 1002, "source-id": 1, "name": "id_trunc", "transform": "truncate[4]"}]
                }
            },
            {"action": "set-default-spec", "spec-id": 1},
            {
                "action": "add-sort-order",
                "sort-order": {
                    "order-id": 2,
                    "fields": [
                        {"source-id": 2, "transform": "day", "direction": "desc", "null-order": "nulls-last"}
                    ]
                }
            },
            {"action": "set-default-sort-order", "sort-order-id": 2}
        ]),
    )
    .await;
    h.commit(
        "commit-properties",
        "orders",
        json!([
            {"action": "set-properties", "updates": {"commit.retry.num-retries": "4"}},
            {"action": "remove-properties", "removals": ["owner"]}
        ]),
    )
    .await;
    h.commit(
        "commit-remove-snapshots",
        "orders",
        json!([{"action": "remove-snapshots", "snapshot-ids": [1]}]),
    )
    .await;

    // Arco accepts a snapshot whose summary has no `operation`; its own tests
    // send `"summary": {}`.
    h.commit(
        "commit-empty-summary",
        "events",
        json!([
            {"action": "add-snapshot", "snapshot": snapshot(5, None, Some(1), json!({}))},
            set_ref("main", "branch", 5)
        ]),
    )
    .await;

    // Before the stopgap, Arco accepted any format-version upgrade and kept
    // only its modeled fields, so an upgrade to v3 wrote no next-row-id (the
    // frozen copy). The stopgap (#566) refuses upgrades to v3 and above.
    h.create(
        "create-for-upgrade",
        json!({"name": "upgraded", "schema": simple_schema()}),
    )
    .await;
    h.assert_commit_refused(
        "upgraded",
        json!([{"action": "upgrade-format-version", "format-version": 3}]),
        "Upgrading to Iceberg v3 or higher requires row-lineage support (ADR-047)",
    )
    .await;
    h.refused.push("commit-upgrade-to-v3");
}

/// Register v1, v2, v3 and schemaless files, and commits on the registered
/// tables.
async fn register_scenarios(h: &mut Harness) {
    // Commit a property update on the metadata published by register.
    let v2 = engine_v2_input();
    h.entries
        .push(Entry::json("engine-v2-input", Origin::EngineInput, &v2));
    h.register("register-v2", "imported_v2", &v2).await;
    h.commit(
        "commit-after-register-v2",
        "imported_v2",
        json!([{"action": "set-properties", "updates": {"owner": "arco"}}]),
    )
    .await;

    // A spec-valid Java v1 file: Arco's register rejects it.
    let v1_java = engine_v1_java_input();
    h.entries.push(Entry::json(
        "engine-v1-java-input",
        Origin::EngineInput,
        &v1_java,
    ));
    let input_path = format!(
        "{}/metadata/00000-engine.metadata.json",
        loc("imported_v1_java")
    );
    h.stage(&input_path, &v1_java).await;
    let (status, body) = h
        .send(
            "POST",
            "/v1/arco/namespaces/sales/register",
            Some(&json!({"name": "imported_v1_java", "metadata-location": input_path})),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "Arco's register rejects spec-valid v1 metadata without last-sequence-number: {body}"
    );
    assert!(
        body.to_string()
            .contains("missing field `last-sequence-number`"),
        "the rejection names the missing field: {body}"
    );

    // The v1 file Arco can read, then a v1 commit with a branch, then an
    // upgrade to v2.
    let v1 = engine_v1_arco_readable_input();
    h.entries.push(Entry::json(
        "engine-v1-arco-readable-input",
        Origin::EngineInput,
        &v1,
    ));
    h.register("register-v1", "imported_v1", &v1).await;
    h.commit(
        "commit-v1-append-and-branch",
        "imported_v1",
        json!([
            {
                "action": "add-snapshot",
                "snapshot": snapshot(3, None, None, json!({"operation": "append"}))
            },
            set_ref("main", "branch", 3),
            set_ref("audit", "branch", 3)
        ]),
    )
    .await;
    h.commit(
        "commit-v1-upgrade-to-v2",
        "imported_v1",
        json!([{"action": "upgrade-format-version", "format-version": 2}]),
    )
    .await;

    let v3 = engine_v3_input();
    h.entries
        .push(Entry::json("engine-v3-input", Origin::EngineInput, &v3));
    h.register("register-v3", "imported_v3", &v3).await;
    let mut append = snapshot(2, Some(1), Some(2), json!({"operation": "append"}));
    append["timestamp-ms"] = json!(1_700_000_101_000_i64);
    append["first-row-id"] = v3["next-row-id"].clone();
    append["added-rows"] = json!(1);
    h.assert_commit_refused(
        "imported_v3",
        json!([
            {"action": "add-snapshot", "snapshot": append},
            set_ref("main", "branch", 2)
        ]),
        "Adding snapshots to Iceberg v3 or higher requires row-lineage support (ADR-047)",
    )
    .await;

    // Register does not check that the current schema exists.
    h.register(
        "register-schemaless",
        "imported_schemaless",
        &schemaless_register_input(),
    )
    .await;
}

/// The multi-table coordinator, and the transaction route with one table.
async fn transaction_scenarios(h: &mut Harness) {
    for table in ["tx_a", "tx_b", "tx_solo"] {
        h.ok(
            "POST",
            "/v1/arco/namespaces/sales/tables",
            Some(&json!({"name": table, "schema": simple_schema()})),
        )
        .await;
    }
    let change = |table: &str, id: i64| {
        json!({
            "identifier": {"namespace": ["sales"], "name": table},
            "requirements": [],
            "updates": [
                {
                    "action": "add-snapshot",
                    "snapshot": snapshot(id, None, Some(1), json!({"operation": "append"}))
                },
                set_ref("main", "branch", id)
            ]
        })
    };
    h.ok(
        "POST",
        "/v1/arco/transactions/commit",
        Some(&json!({"table-changes": [change("tx_a", 11), change("tx_b", 12)]})),
    )
    .await;
    for (name, table) in [
        ("transaction-two-tables-a", "tx_a"),
        ("transaction-two-tables-b", "tx_b"),
    ] {
        let location = h.current_location(table).await;
        h.record(name, &location).await;
    }
    h.ok(
        "POST",
        "/v1/arco/transactions/commit",
        Some(&json!({"table-changes": [change("tx_solo", 13)]})),
    )
    .await;
    let location = h.current_location("tx_solo").await;
    h.record("transaction-one-table", &location).await;
}

fn frozen_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/metadata-corpus")
}

fn frozen_corpus() -> Vec<Entry> {
    let mut entries: Vec<Entry> = std::fs::read_dir(frozen_dir())
        .expect("read the frozen metadata corpus")
        .map(|dirent| dirent.expect("corpus directory entry").path())
        .filter_map(|path| {
            let name = path
                .file_name()?
                .to_str()?
                .strip_suffix(".metadata.json")?
                .to_string();
            let bytes = std::fs::read(&path).expect("read frozen metadata");
            Some(Entry::new(&name, Origin::Frozen, bytes))
        })
        .collect();
    entries.sort_by(|left, right| left.name.cmp(&right.name));
    entries
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

#[test]
fn existing_fixture_shapes_match_iceberg_rust() {
    assert_corpus(&existing_fixtures());
}

#[tokio::test]
async fn arco_written_metadata_matches_iceberg_rust() {
    let live = live_corpus().await;
    assert_eq!(live.refused, STOPGAP_REFUSED);
    assert_corpus(&live.entries);
    live.dump();
}

/// Pre-adoption files keep parsing after the writers change. The frozen set
/// must cover every Arco-written live scenario, including the ones Arco now
/// refuses (`STOPGAP_REFUSED`).
#[tokio::test]
async fn frozen_pre_adoption_metadata_matches_iceberg_rust() {
    let frozen = frozen_corpus();
    let live = live_corpus().await;
    let scenarios: BTreeSet<String> = live
        .entries
        .into_iter()
        .filter(|entry| entry.origin == Origin::Live)
        .map(|entry| entry.name)
        .chain(live.refused.into_iter().map(str::to_owned))
        .collect();
    let names: BTreeSet<String> = frozen.iter().map(|entry| entry.name.clone()).collect();
    assert_eq!(
        names, scenarios,
        "tests/fixtures/metadata-corpus must hold one frozen file per live scenario, \
         including the ones the stopgap now refuses"
    );
    assert_corpus(&frozen);
}

fn frozen(name: &str) -> IcebergMetadata {
    let bytes = std::fs::read(frozen_dir().join(format!("{name}.metadata.json")))
        .expect("read frozen metadata");
    serde_json::from_slice(&bytes).expect("iceberg-rust parses the frozen file")
}

fn audit_retention(metadata: &IcebergMetadata) -> Value {
    let serialized = serde_json::to_value(metadata).expect("serialize metadata");
    serialized["refs"]["audit"]["min-snapshots-to-keep"].clone()
}

/// Files Arco wrote before the interim fix lack every field its model does
/// not cover. iceberg-rust reads them anyway, since these fields are optional.
/// The fields themselves are lost; adopting iceberg-rust cannot bring them
/// back.
#[test]
fn frozen_register_output_lacks_unmodeled_fields_and_still_parses() {
    let input: IcebergMetadata =
        serde_json::from_value(engine_v2_input()).expect("iceberg-rust parses the engine file");
    let written = frozen("register-v2");

    assert_eq!(input.statistics_iter().len(), 1);
    assert_eq!(written.statistics_iter().len(), 0);
    assert_eq!(input.partition_statistics_iter().len(), 1);
    assert_eq!(written.partition_statistics_iter().len(), 0);

    let doc = |metadata: &IcebergMetadata| {
        metadata
            .current_schema()
            .field_by_id(1)
            .and_then(|field| field.doc.clone())
    };
    assert_eq!(doc(&input).as_deref(), Some("order id"));
    assert_eq!(doc(&written), None);

    let identifiers = |metadata: &IcebergMetadata| {
        metadata
            .current_schema()
            .identifier_field_ids()
            .collect::<Vec<_>>()
    };
    assert_eq!(identifiers(&input), [1]);
    assert!(identifiers(&written).is_empty());

    assert_eq!(audit_retention(&input), json!(2));
    assert_eq!(audit_retention(&written), Value::Null);
}

/// Arco's create derives `last-column-id` from top-level fields only and
/// writes `last-partition-id: 0` whatever the spec's field IDs are.
/// iceberg-rust reads both counters as written and does not check them, so the
/// files load. Builder-based commits then count from these values.
#[test]
fn frozen_create_output_keeps_stale_id_counters() {
    let created = frozen("create-partitioned-sorted");
    assert_eq!(created.last_column_id(), 6);
    assert_eq!(created.current_schema().highest_field_id(), 11);
    assert_eq!(created.last_partition_id(), 0);
    let highest_partition_field = created
        .default_partition_spec()
        .fields()
        .iter()
        .map(|field| field.field_id)
        .max();
    assert_eq!(highest_partition_field, Some(1001));
}

/// Arco keeps v1's `-1` current-snapshot sentinel in the file it writes
/// (register starts the pointer with no current snapshot). With no `main` ref,
/// Arco's requirement check falls back to that literal, so a client asserting
/// that `main` does not exist yet gets a conflict from Arco, while
/// iceberg-rust reads "no current snapshot" and accepts the requirement. PR 2
/// moves the check onto iceberg-rust and so changes this answer.
#[test]
fn frozen_register_v1_sentinel_diverges_on_a_main_must_not_exist_requirement() {
    let bytes = std::fs::read(frozen_dir().join("register-v1.metadata.json"))
        .expect("read frozen metadata");
    let arco: ArcoMetadata = serde_json::from_slice(&bytes).expect("Arco reads its own file");
    assert_eq!(arco.current_snapshot_id, Some(-1));
    assert!(arco.refs.is_empty());
    let arco_check = validate_requirements(
        &arco,
        &[UpdateRequirement::AssertRefSnapshotId {
            ref_name: "main".to_string(),
            snapshot_id: None,
        }],
    );
    assert!(
        arco_check.is_err(),
        "Arco compares the requirement with the literal -1"
    );

    let iceberg = frozen("register-v1");
    assert_eq!(iceberg.current_snapshot_id(), None);
    TableRequirement::RefSnapshotIdMatch {
        r#ref: "main".to_string(),
        snapshot_id: None,
    }
    .check(Some(&iceberg))
    .expect("iceberg-rust finds no main ref and accepts the requirement");
}

fn frozen_json(name: &str) -> Value {
    let bytes = std::fs::read(frozen_dir().join(format!("{name}.metadata.json")))
        .expect("read frozen metadata");
    serde_json::from_slice(&bytes).expect("frozen metadata is JSON")
}

/// Before the stopgap, besides `next-row-id`, Arco's v3 register dropped the
/// snapshot's row lineage (`first-row-id`, `added-rows`) and the field
/// defaults (`initial-default`, `write-default`), none of which its model
/// covers. Its upgrade to v3 wrote no `next-row-id` either. iceberg-rust
/// treats these snapshot and field values as optional, so `next-row-id` alone
/// blocks the parse (`V3_ONLY_NEXT_ROW_ID`), but the values are lost from
/// these files. `live_writes_keep_unmodeled_fields` shows Arco keeps them now.
#[test]
fn frozen_v3_output_loses_row_lineage_and_field_defaults() {
    let input = engine_v3_input();
    let written = frozen_json("register-v3");
    let snapshot = |metadata: &Value| metadata["snapshots"][0].clone();
    let region = |metadata: &Value| metadata["schemas"][0]["fields"][2].clone();
    assert_eq!(region(&input)["name"], "region");
    assert_eq!(region(&written)["name"], "region");

    assert_eq!(input["next-row-id"], json!(10));
    assert_eq!(written.get("next-row-id"), None);
    for key in ["first-row-id", "added-rows"] {
        assert!(snapshot(&input).get(key).is_some(), "input has {key}");
        assert_eq!(snapshot(&written).get(key), None, "Arco dropped {key}");
    }
    for key in ["initial-default", "write-default"] {
        assert_eq!(region(&input)[key], "unknown");
        assert_eq!(region(&written).get(key), None, "Arco dropped {key}");
    }
    assert_eq!(
        written["schemas"][0]["fields"][1]["type"], "timestamp_ns",
        "the v3 type itself is kept"
    );
    assert_eq!(frozen_json("commit-upgrade-to-v3").get("next-row-id"), None);
}

fn live_json(live: &LiveCorpus, name: &str) -> Value {
    let entry = live
        .entries
        .iter()
        .find(|entry| entry.origin == Origin::Live && entry.name == name)
        .unwrap_or_else(|| panic!("no live entry {name}"));
    serde_json::from_slice(&entry.bytes).expect("live metadata is JSON")
}

/// Since the interim stopgap (#566), Arco's create, register and commit paths
/// keep the fields its model does not cover, which the frozen files lack:
/// field docs, `identifier-field-ids`, statistics, partition statistics, ref
/// retention, and for v3 `next-row-id`, row lineage and field defaults.
#[tokio::test]
async fn live_writes_keep_unmodeled_fields() {
    let live = live_corpus().await;
    let doc = |metadata: &Value| metadata["schemas"][0]["fields"][0]["doc"].clone();
    let identifiers = |metadata: &Value| metadata["schemas"][0]["identifier-field-ids"].clone();
    let refs = |metadata: &Value, name: &str, key: &str| metadata["refs"][name][key].clone();

    let created = live_json(&live, "create-partitioned-sorted");
    assert_eq!(doc(&created), "order id");
    assert_eq!(identifiers(&created), json!([1]));
    assert_eq!(
        live_json(&live, "commit-partition-and-sort-evolution")["properties"],
        json!({"owner": "data-eng", "write.format.default": "parquet"})
    );
    assert_eq!(
        live_json(&live, "commit-properties")["properties"],
        json!({"commit.retry.num-retries": "4", "write.format.default": "parquet"})
    );

    let branched = live_json(&live, "commit-branch-and-tag");
    assert_eq!(refs(&branched, "audit", "min-snapshots-to-keep"), 3);
    assert_eq!(refs(&branched, "audit", "max-snapshot-age-ms"), 86_400_000);
    assert_eq!(refs(&branched, "v1", "max-ref-age-ms"), 604_800_000);

    for (name, owner) in [
        ("register-v2", "engine"),
        ("commit-after-register-v2", "arco"),
    ] {
        let written = live_json(&live, name);
        assert_eq!(
            written["properties"],
            json!({"owner": owner, "write.parquet.compression-codec": "zstd"}),
            "{name}"
        );
        assert_eq!(doc(&written), "order id", "{name}");
        assert_eq!(identifiers(&written), json!([1]), "{name}");
        assert_eq!(
            refs(&written, "audit", "min-snapshots-to-keep"),
            2,
            "{name}"
        );
        assert_eq!(
            refs(&written, "release", "max-ref-age-ms"),
            604_800_000,
            "{name}"
        );
        let parsed: IcebergMetadata =
            serde_json::from_value(written).expect("iceberg-rust parses it");
        assert_eq!(parsed.statistics_iter().len(), 1, "{name}");
        assert_eq!(parsed.partition_statistics_iter().len(), 1, "{name}");
    }

    let v3 = live_json(&live, "register-v3");
    let parsed: IcebergMetadata =
        serde_json::from_value(v3.clone()).expect("iceberg-rust parses the v3 file");
    assert_eq!(parsed.next_row_id(), 10);
    let snapshot = parsed.snapshot_by_id(1).expect("snapshot 1");
    assert_eq!(snapshot.first_row_id(), Some(0));
    assert_eq!(snapshot.added_rows_count(), Some(10));
    let region = &v3["schemas"][0]["fields"][2];
    assert_eq!(region["name"], "region");
    assert_eq!(region["initial-default"], "unknown");
    assert_eq!(region["write-default"], "unknown");

    // The raw round trip fails the Arco reader in the corpus check. Restore
    // only its two expected omissions to expose any other incompatibility.
    let mut round_trip = serde_json::to_value(parsed).expect("serialize registered v3 metadata");
    for key in ["metadata-log", "properties"] {
        assert!(round_trip.get(key).is_none(), "{key}");
        round_trip[key] = v3.get(key).expect("key in registered v3 metadata").clone();
    }
    serde_json::from_value::<ArcoMetadata>(round_trip).expect(
        "Arco reads the registered v3 round trip after restoring metadata-log and properties",
    );
}

/// The checker itself reports a dropped, a changed and an added field.
#[test]
fn checker_reports_lost_changed_and_added_fields() {
    let arco = json!({
        "format-version": 2,
        "location": "s3://bucket/t",
        "refs": {"audit": {"snapshot-id": 1, "type": "branch"}},
        "properties": {"k": "v"}
    });
    let other = json!({
        "format-version": 2,
        "location": "s3://bucket/t2",
        "properties": {"k": "v", "added": "x"}
    });
    let diff = diff_views(&modeled_view(&arco), &modeled_view(&other));
    assert_eq!(
        diff.lost,
        set(&["refs/audit", "refs/audit/snapshot-id", "refs/audit/type"])
    );
    assert_eq!(diff.changed, set(&["location"]));
    assert_eq!(diff.added, set(&["properties/added"]));
}

/// The checker reports a reordered schema and partition spec. Fields are
/// keyed by ID, so only the `field-ids` paths can see the order: it swaps the
/// first two schema columns and the two fields of the partitioned create's
/// spec, in both the JSON and the typed projections.
#[test]
fn checker_reports_reordered_schema_and_partition_fields() {
    let original = frozen_json("create-partitioned-sorted");
    let mut swapped = original.clone();
    swapped["schemas"][0]["fields"]
        .as_array_mut()
        .expect("schema fields")
        .swap(0, 1);
    let spec_fields = swapped["partition-specs"][0]["fields"]
        .as_array_mut()
        .expect("partition fields");
    assert_eq!(spec_fields.len(), 2);
    spec_fields.swap(0, 1);
    let reordered = set(&["partition-specs/0/field-ids", "schemas/0/field-ids"]);

    let json_diff = diff_views(&modeled_view(&original), &modeled_view(&swapped));
    assert_eq!(json_diff.changed, reordered);
    assert!(json_diff.lost.is_empty() && json_diff.added.is_empty());

    let typed = |metadata: &Value| {
        typed_view(&serde_json::from_value(metadata.clone()).expect("iceberg-rust parses it"))
    };
    let typed_diff = diff_views(&typed(&original), &typed(&swapped));
    assert_eq!(typed_diff.changed, reordered);
    assert!(typed_diff.lost.is_empty() && typed_diff.added.is_empty());

    // Without the order paths, the ID-keyed paths alone see no difference.
    let without_order = |view: View| -> View {
        view.into_iter()
            .filter(|(path, _)| !path.ends_with("/field-ids"))
            .collect()
    };
    assert_eq!(
        without_order(modeled_view(&original)),
        without_order(modeled_view(&swapped))
    );
}

fn set(paths: &[&str]) -> BTreeSet<String> {
    paths.iter().map(ToString::to_string).collect()
}
