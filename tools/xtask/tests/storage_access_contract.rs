//! Provider-neutral storage access contract, derived from the code.
//!
//! The registry below lists the object families Arco's deployed components
//! read, write or list. Each family names its root, its key prefix and key
//! template, the operations every component performs on it, the configuration
//! that enables an operation when it is not always on, and the conditional
//! writes its protocol relies on. Sample keys come from the code's path
//! builders, or from literals that an anchor pins to the code that builds them.
//!
//! The tests check that:
//! - every anchor's needle sits inside the named function or constant, in
//!   production code, so each family names the code that builds its keys and
//!   performs its writes and listings;
//! - within a root, each component's access to a sample key is governed by the
//!   family with the longest matching prefix, and families that tie on a prefix
//!   are declared in a shared-prefix group;
//! - every listing is tied to code that lists;
//! - `docs/guide/src/reference/storage-access-contract.v1.json` is the
//!   serialized registry, and the guide page's tables render that fixture;
//! - families whose writer no deployed component reaches keep their builders in
//!   the files that own the unreached writer.
//!
//! After changing the registry, regenerate the fixture and the page tables:
//! `ARCO_BLESS_STORAGE_ACCESS_CONTRACT=1 cargo test -p xtask --test storage_access_contract`.
//!
//! Limits: the registry is maintained from the code by hand. A call site that
//! writes, deletes or lists a family the registry does not know is not detected
//! (there is no call-site tripwire yet). Anchors prove that the named code
//! exists, not which binary reaches it. Reads are recorded only where a write
//! protocol or a known read path depends on them, so read coverage is
//! non-normative.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use arco_catalog::authz::formats::FORMAT_MARKER_PATH;
use arco_catalog::metastore::ledger::bootstrap::{
    BOOTSTRAP_RECEIPT_PATH, BOOTSTRAP_SCOPE_EVIDENCE_PATH, ORPHAN_RECOVERY_RECEIPT_PATH,
};
use arco_catalog::metastore::ledger::protocol::LEDGER_PROTOCOL_ACTIVATION_PATH;
use arco_catalog::metastore::slot_intent::{
    METASTORE_SLOT_INTENT_PREFIX, metastore_slot_intent_path,
};
use arco_catalog::storage_allocation::{ALLOCATION_RECORD, IDENTITY_CLAIM};
use arco_catalog::workspace_snapshot::{
    export_record_path, retention_pin_latest_path, retention_pin_revision_path,
    snapshot_record_path,
};
use arco_catalog::{
    CATALOG_AUDIT_PROJECTION_PREFIX, CatalogIdempotencyMarker, CatalogOperation, ControlMvpPaths,
    RETENTION_MUTATION_EPOCH_PATH,
};
use arco_core::storage_keys::{CONTROL_STATE_OBJECT_PREFIX, StateKey};
use arco_core::{
    ApiPaths, CatalogDomain, CatalogPaths, ControlPlaneTxDomain, ControlPlaneTxPaths, DeltaPaths,
    FlowPaths, IcebergPaths,
};
use chrono::NaiveDate;
use serde::{Deserialize, Serialize};

const FIXTURE: &str = "docs/guide/src/reference/storage-access-contract.v1.json";
const PAGE: &str = "docs/guide/src/reference/storage-access-contract.md";
const SUMMARY: &str = "docs/guide/src/SUMMARY.md";
const SCHEMA: &str = "arco.storage-access-contract.v1";
const BLESS_ENV: &str = "ARCO_BLESS_STORAGE_ACCESS_CONTRACT";

/// Sample identifiers; they only need the shape the path builders accept.
const SAMPLE_TABLE_ID: &str = "0190f5d4-6a2b-7c3d-8e4f-0123456789ab";
const SAMPLE_ULID: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const SAMPLE_HANDLE_ID: &str = "hdl_01ARZ3NDEKTSV4RRFFQ69G5FAV";
const SAMPLE_PIN_ID: &str = "pin_01ARZ3NDEKTSV4RRFFQ69G5FAV";
const SAMPLE_SNAPSHOT_ID: &str = "snap_01ARZ3NDEKTSV4RRFFQ69G5FAV";
const SAMPLE_EXPORT_ID: &str = "exp_01ARZ3NDEKTSV4RRFFQ69G5FAV";
const SAMPLE_KEY_HASH: &str = "ab12cd34ef56";

/// Crates whose code the deployed binaries run.
const DEPLOYED_CRATES: [&str; 8] = [
    "arco-api",
    "arco-catalog",
    "arco-compactor",
    "arco-core",
    "arco-delta",
    "arco-flow",
    "arco-iceberg",
    "arco-uc",
];

// Source files the anchors name, so the registry stays readable.
const ACCEPTED_PLAN: &str = "crates/arco-flow/src/orchestration/accepted_plan.rs";
const ANTI_ENTROPY: &str = "crates/arco-compactor/src/anti_entropy.rs";
const API_CATALOG_AUTHORITY: &str = "crates/arco-api/src/routes/catalog_authority.rs";
const AUTHZ_FORMATS: &str = "crates/arco-catalog/src/authz/formats.rs";
const API_CATALOG_AUTHZ: &str = "crates/arco-api/src/routes/catalog_authz.rs";
const API_CONFIG: &str = "crates/arco-api/src/config.rs";
const API_DELTA_ROUTES: &str = "crates/arco-api/src/routes/delta.rs";
const API_BOOTSTRAP: &str = "crates/arco-api/src/bootstrap.rs";
const BOOTSTRAP: &str = "crates/arco-catalog/src/metastore/ledger/bootstrap.rs";
const ORPHAN: &str = "crates/arco-catalog/src/metastore/ledger/bootstrap/orphan.rs";
const DECISION_AUDIT: &str = "crates/arco-core/src/audit.rs";
const API_MAIN: &str = "crates/arco-api/src/main.rs";
const API_ORCHESTRATION_COMPACTION: &str = "crates/arco-api/src/orchestration_compaction.rs";
const API_STORAGE_GOVERNANCE: &str = "crates/arco-api/src/routes/storage_governance.rs";
const API_TRANSACTIONS: &str = "crates/arco-api/src/control_plane_transactions.rs";
const CATALOG_AUTHORITY: &str = "crates/arco-catalog/src/catalog_authority.rs";
const CATALOG_COMPACTOR: &str = "crates/arco-catalog/src/compactor.rs";
const CATALOG_IDEMPOTENCY: &str = "crates/arco-catalog/src/idempotency.rs";
const CATALOG_PATHS: &str = "crates/arco-core/src/catalog_paths.rs";
const CATALOG_RECONCILER: &str = "crates/arco-catalog/src/reconciler.rs";
const COMPACTOR_MAIN: &str = "crates/arco-compactor/src/main.rs";
const CONTROL_MVP: &str = "crates/arco-catalog/src/state_store/control_mvp.rs";
const CONTROL_STORE_WORKER: &str = "crates/arco-api/src/bin/arco_control_store_worker.rs";
const CORE_PUBLISH: &str = "crates/arco-core/src/publish.rs";
const CORE_TRANSACTIONS: &str = "crates/arco-core/src/control_plane_transactions.rs";
const DELTA_COORDINATOR: &str = "crates/arco-delta/src/coordinator.rs";
const DELTA_OWNER_APPEND: &str = "crates/arco-delta/src/coordinator/owner_append.rs";
const DELTA_ROOT_MIGRATION: &str = "crates/arco-delta/src/coordinator/root_migration.rs";
const DIRECTORY: &str = "crates/arco-catalog/src/state_store/control_mvp/directory.rs";
const FLOW_AUTOMATION_RECONCILER: &str =
    "crates/arco-flow/src/bin/arco_flow_automation_reconciler.rs";
const FLOW_COMPACTOR_MAIN: &str = "crates/arco-flow/src/bin/arco_flow_compactor.rs";
const FLOW_COMPACTOR_REPLAY: &str =
    "crates/arco-flow/src/orchestration/compactor/service/replay.rs";
const FLOW_BOOTSTRAP: &str = "crates/arco-flow/src/orchestration/compactor/bootstrap.rs";
const FLOW_COMPACTOR_SERVICE: &str = "crates/arco-flow/src/orchestration/compactor/service.rs";
const FLOW_DURABLE_PUSH: &str =
    "crates/arco-flow/src/orchestration/compactor/service/durable_push.rs";
const FLOW_WORKER_PULL: &str = "crates/arco-flow/src/orchestration/worker_pull.rs";
const FLOW_DISPATCHER: &str = "crates/arco-flow/src/bin/arco_flow_dispatcher.rs";
const FLOW_LEDGER: &str = "crates/arco-flow/src/orchestration/ledger.rs";
const FLOW_OUTPUT_UPLOAD: &str = "crates/arco-flow/src/orchestration/callbacks/output_upload.rs";
const FLOW_INPUT_READ: &str = "crates/arco-flow/src/orchestration/callbacks/input_read.rs";
const FLOW_PATHS: &str = "crates/arco-core/src/flow_paths.rs";
const FLOW_RECONCILER: &str = "crates/arco-flow/src/orchestration/compactor/reconciler.rs";
const FLOW_SERVICE: &str = "crates/arco-flow/src/orchestration/flow_service.rs";
const FLOW_INTERIM_PLANNING: &str =
    "crates/arco-flow/src/orchestration/interim_manifest_planning.rs";
const FLOW_STATE: &str = "crates/arco-flow/src/orchestration/state.rs";
const FLOW_SWEEPER: &str = "crates/arco-flow/src/bin/arco_flow_sweeper.rs";
const FLOW_SWEEPER_SERVICE: &str = "crates/arco-flow/src/orchestration/sweeper_service.rs";
const FLOW_TIMER_INGEST: &str = "crates/arco-flow/src/bin/arco_flow_timer_ingest.rs";
const FLOW_WORKER: &str = "crates/arco-api/src/bin/arco_flow_worker.rs";
const FLOW_CRATE_PATHS: &str = "crates/arco-flow/src/paths.rs";
const GC_COLLECTOR: &str = "crates/arco-catalog/src/gc/collector.rs";
const GC_REACHABILITY: &str = "crates/arco-catalog/src/gc/reachability.rs";
const ICEBERG_COMMIT: &str = "crates/arco-iceberg/src/commit.rs";
const ICEBERG_IDEMPOTENCY: &str = "crates/arco-iceberg/src/idempotency.rs";
const ICEBERG_POINTER: &str = "crates/arco-iceberg/src/pointer.rs";
const ICEBERG_PUBLISH_TABLE: &str = "crates/arco-iceberg/src/routes/publish_table.rs";
const ICEBERG_TABLES: &str = "crates/arco-iceberg/src/routes/tables.rs";
const ICEBERG_TRANSACTIONS: &str = "crates/arco-iceberg/src/transactions.rs";
const IDENTITY_PROBE: &str = "crates/arco-catalog/src/state_store/identity_probe.rs";
const LOCK: &str = "crates/arco-core/src/lock.rs";
const MAINTENANCE: &str = "crates/arco-catalog/src/state_store/control_mvp/maintenance.rs";
const MANAGED_DELTA: &str = "crates/arco-catalog/src/managed_delta.rs";
const MANAGED_ROOTS: &str = "crates/arco-catalog/src/storage_governance/managed_roots.rs";
const MANIFEST_ROUTES: &str = "crates/arco-api/src/routes/manifests.rs";
const MARKING: &str = "crates/arco-catalog/src/state_store/control_mvp/bounded/marking.rs";
const METASTORE_LEDGER: &str = "crates/arco-catalog/src/metastore/ledger.rs";
const LEDGER_EVIDENCE: &str = "crates/arco-catalog/src/metastore/ledger/permission_checkpoint.rs";
const LEDGER_PROTOCOL: &str = "crates/arco-catalog/src/metastore/ledger/protocol.rs";
const LEDGER_SLOTS: &str = "crates/arco-catalog/src/metastore/ledger/slots.rs";
const METASTORE_LEDGER_HEAD: &str = "crates/arco-catalog/src/metastore/ledger/head.rs";
const METASTORE_PUBLISH: &str = "crates/arco-catalog/src/metastore/publish.rs";
const NOTIFICATION_CONSUMER: &str = "crates/arco-compactor/src/notification_consumer.rs";
const ORCHESTRATION_ROUTES: &str = "crates/arco-api/src/routes/orchestration.rs";
const RETENTION_COORDINATION: &str = "crates/arco-catalog/src/retention_coordination.rs";
const MANAGED_DELTA_HOLDS: &str = "crates/arco-catalog/src/managed_delta_holds.rs";
const HOLD_SET_LOADER: &str = "crates/arco-catalog/src/managed_delta_holds/load.rs";
const ENROLLMENT_PATH: &str = "retention/managed-delta-holds/v1/enrollment.json";
const HOLD_SET_PATH: &str = "retention/managed-delta-holds/v1/current.json";
const RUN_KEY: &str = "crates/arco-flow/src/orchestration/run_key.rs";
const SCOPED_STORAGE: &str = "crates/arco-core/src/scoped_storage.rs";
const SHADOW_REPLAY: &str = "crates/arco-catalog/src/state_store/shadow_replay.rs";
const TIER1_COMPACTOR: &str = "crates/arco-catalog/src/tier1_compactor.rs";
const TIER1_SNAPSHOT: &str = "crates/arco-catalog/src/tier1_snapshot.rs";
const TIER1_WRITER: &str = "crates/arco-catalog/src/tier1_writer.rs";
const UC_COMMON: &str = "crates/arco-uc/src/routes/common.rs";
const UC_DELTA_COMMITS: &str = "crates/arco-uc/src/routes/delta_commits.rs";
const UC_EVENT_STREAM_PINS: &str = "crates/arco-uc/src/routes/event_streams/pins.rs";
const UC_EVENT_STREAM_ROUTES: &str = "crates/arco-uc/src/routes/event_streams.rs";
const UC_EVENT_STREAMS: &str = "crates/arco-uc/src/event_streams.rs";
const UC_PERMISSIONS: &str = "crates/arco-uc/src/permissions.rs";
const UC_USAGE: &str = "crates/arco-uc/src/routes/usage.rs";
const WORKSPACE_RESTORE: &str = "crates/arco-catalog/src/workspace_restore.rs";
const WORKSPACE_SNAPSHOT: &str = "crates/arco-catalog/src/workspace_snapshot.rs";

// ============================================================================
// Vocabulary
// ============================================================================

/// A deployed Arco process, named by its role.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Component {
    Api,
    Bootstrap,
    CatalogProvisioner,
    ControlStoreWorker,
    Compactor,
    AntiEntropy,
    FlowCompactor,
    FlowDispatcher,
    FlowSweeper,
    FlowAutomationReconciler,
    FlowTimerIngest,
    FlowWorker,
}

impl Component {
    const ALL: [Self; 12] = [
        Self::Api,
        Self::Bootstrap,
        Self::CatalogProvisioner,
        Self::ControlStoreWorker,
        Self::Compactor,
        Self::AntiEntropy,
        Self::FlowCompactor,
        Self::FlowDispatcher,
        Self::FlowSweeper,
        Self::FlowAutomationReconciler,
        Self::FlowTimerIngest,
        Self::FlowWorker,
    ];

    const fn id(self) -> &'static str {
        match self {
            Self::Api => "api",
            Self::Bootstrap => "metastore-bootstrap",
            Self::CatalogProvisioner => "catalog-provisioner",
            Self::ControlStoreWorker => "control-store-worker",
            Self::Compactor => "compactor",
            Self::AntiEntropy => "anti-entropy",
            Self::FlowCompactor => "flow-compactor",
            Self::FlowDispatcher => "flow-dispatcher",
            Self::FlowSweeper => "flow-sweeper",
            Self::FlowAutomationReconciler => "flow-automation-reconciler",
            Self::FlowTimerIngest => "flow-timer-ingest",
            Self::FlowWorker => "flow-worker",
        }
    }

    const fn binary(self) -> &'static str {
        match self {
            Self::Api => "arco-api",
            Self::Bootstrap => "arco-api bootstrap-metastore",
            Self::CatalogProvisioner => {
                "arco-api provision-catalog / advance-catalog-authorization"
            }
            Self::ControlStoreWorker => "arco_control_store_worker",
            Self::Compactor => "arco-compactor serve",
            Self::AntiEntropy => "arco-compactor anti-entropy",
            Self::FlowCompactor => "arco_flow_compactor",
            Self::FlowDispatcher => "arco_flow_dispatcher",
            Self::FlowSweeper => "arco_flow_sweeper",
            Self::FlowAutomationReconciler => "arco_flow_automation_reconciler",
            Self::FlowTimerIngest => "arco_flow_timer_ingest",
            Self::FlowWorker => "arco_flow_worker",
        }
    }

    const fn role(self) -> &'static str {
        match self {
            Self::Api => {
                "HTTP API: catalog, lineage, orchestration, control-plane transaction and native Delta routes, plus the optional Unity Catalog, Iceberg, event-stream and usage surfaces"
            }
            Self::Bootstrap => {
                "offline operator only: bootstrap and forward-only orphan recovery; never grant these permissions to the serving API"
            }
            Self::CatalogProvisioner => {
                "offline allocation, enrollment and restore authorization advance in an independently retained registry; runtime receives read-only registry credentials"
            }
            Self::ControlStoreWorker => {
                "scheduled maintenance job for the bound control/v1 root: projection drain and trim, durable maintenance, retention, garbage collection and catalog audit expiry"
            }
            Self::Compactor => {
                "catalog compactor service: Tier-1 and executions compaction, sync compaction for the API, automatic anti-entropy and repair checks"
            }
            Self::AntiEntropy => {
                "one-shot anti-entropy pass that finds ledger events compaction missed and asks the compactor to reprocess them"
            }
            Self::FlowCompactor => {
                "orchestration micro-compactor: folds orchestration events into state/orchestration/ and runs orchestration repair checks"
            }
            Self::FlowDispatcher => "flow controller that dispatches ready tasks to workers",
            Self::FlowSweeper => {
                "flow controller that repairs stuck orchestration state (the anti-entropy sweeper)"
            }
            Self::FlowAutomationReconciler => {
                "flow controller that reconciles orchestration automation into events"
            }
            Self::FlowTimerIngest => {
                "receives timer callbacks and appends them to the orchestration ledger"
            }
            Self::FlowWorker => {
                "minimal reference worker for the pipeline smoke path; it writes smoke-table data files and calls the API for everything else"
            }
        }
    }

    /// The code that starts the component. In the service binaries `main`
    /// arms the shutdown lifecycle and delegates startup to the function
    /// named here: it reads the storage configuration and builds the
    /// service (`serve` in `arco-api`, `run_job` in the control-store
    /// worker, `start` in the Flow controllers, `worker_router` in the Flow
    /// worker). The compactor dispatches its subcommands in `main`.
    const fn entry(self) -> Anchor {
        let (file, item, needle) = match self {
            Self::Api => (
                API_MAIN,
                "serve",
                "Server::with_storage_backend(config, storage)",
            ),
            Self::Bootstrap => (
                API_BOOTSTRAP,
                "run",
                "let mut ledger = MetastoreLedger::new(storage)?;",
            ),
            Self::CatalogProvisioner => (
                "crates/arco-api/src/catalog_storage.rs",
                "provision",
                ".provision()",
            ),
            Self::ControlStoreWorker => (
                CONTROL_STORE_WORKER,
                "run_job",
                r#"required_env("ARCO_CATALOG_CONTROL_V1_TENANT_ID")"#,
            ),
            Self::Compactor => (COMPACTOR_MAIN, "main", "Commands::Serve {"),
            Self::AntiEntropy => (COMPACTOR_MAIN, "main", "Commands::AntiEntropy {"),
            Self::FlowCompactor => (
                FLOW_COMPACTOR_MAIN,
                "configured_storage",
                r#"required_env("ARCO_STORAGE_BUCKET")"#,
            ),
            Self::FlowDispatcher => (
                FLOW_DISPATCHER,
                "start",
                r#"required_env("ARCO_STORAGE_BUCKET")"#,
            ),
            Self::FlowSweeper => (
                FLOW_SWEEPER,
                "start",
                r#"required_env("ARCO_STORAGE_BUCKET")"#,
            ),
            Self::FlowAutomationReconciler => (
                FLOW_AUTOMATION_RECONCILER,
                "start",
                r#"required_env("ARCO_STORAGE_BUCKET")"#,
            ),
            Self::FlowTimerIngest => (
                FLOW_TIMER_INGEST,
                "start",
                r#"required_env("ARCO_STORAGE_BUCKET")"#,
            ),
            Self::FlowWorker => (
                FLOW_WORKER,
                "worker_router",
                r#".route("/dispatch", post(dispatch_handler))"#,
            ),
        };
        caller(file, Item::Fn(item), needle)
    }
}

/// Where a family's keys start inside the bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Root {
    AllocationRegistry,
    Workspace,
    Metastore,
    TenantIdentity,
    Bucket,
    Table,
    ManagedDelta,
}

impl Root {
    const ALL: [Self; 7] = [
        Self::AllocationRegistry,
        Self::Workspace,
        Self::Metastore,
        Self::TenantIdentity,
        Self::Bucket,
        Self::Table,
        Self::ManagedDelta,
    ];

    const fn id(self) -> &'static str {
        match self {
            Self::AllocationRegistry => "allocation-registry",
            Self::Workspace => "workspace",
            Self::Metastore => "metastore",
            Self::TenantIdentity => "tenant-identity",
            Self::Bucket => "bucket",
            Self::Table => "table",
            Self::ManagedDelta => "managed-delta",
        }
    }

    const fn template(self) -> &'static str {
        match self {
            Self::AllocationRegistry => "tenant={tenant}/workspace={workspace}/",
            Self::Workspace => "tenant={tenant}/workspace={workspace}/",
            Self::Metastore => "tenant={tenant}/metastore={metastore}/",
            Self::TenantIdentity => "tenant={tenant}/identity/",
            Self::Bucket => "",
            Self::Table => "tenant={tenant}/workspace={workspace}/{table_location}/",
            Self::ManagedDelta => "{managed_prefix}/tenant={tenant}/workspace={workspace}/",
        }
    }

    const fn description(self) -> &'static str {
        match self {
            Self::AllocationRegistry => {
                "the separately configured registry bucket outside the catalog failure boundary; runtime can only read its allocation record"
            }
            Self::Workspace => {
                "every workspace-scoped object in the catalog bucket or container named by ARCO_STORAGE_BUCKET; a component that serves one workspace needs access only under that workspace's root"
            }
            Self::Metastore => "only the named tenant and metastore authority root",
            Self::TenantIdentity => {
                "the same tenant's identity root, read-only for offline bootstrap"
            }
            Self::Bucket => {
                "the top of the catalog bucket or container, outside every tenant and workspace; objects here are shared by every tenant and workspace in the bucket"
            }
            Self::Table => {
                "the workspace-relative location a table was registered with; a table registered without a location uses tables/{table_id}"
            }
            Self::ManagedDelta => {
                "the S3-compatible bucket and key prefix named by ARCO_MANAGED_DELTA_ROOT, used only when managed Delta is enabled"
            }
        }
    }
}

/// A storage operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Op {
    Read,
    Create,
    Overwrite,
    Delete,
    List,
}

impl Op {
    const ALL: [Self; 5] = [
        Self::Read,
        Self::Create,
        Self::Overwrite,
        Self::Delete,
        Self::List,
    ];

    const fn id(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Create => "create",
            Self::Overwrite => "overwrite",
            Self::Delete => "delete",
            Self::List => "list",
        }
    }

    const fn meaning(self) -> &'static str {
        match self {
            Self::Read => {
                "read an object or its metadata by exact key (get, ranged get, head); non-normative"
            }
            Self::Create => "write an object at a key that holds no object yet",
            Self::Overwrite => "replace an object that already exists",
            Self::Delete => "delete an object by exact key",
            Self::List => "enumerate the keys under a prefix, in lexicographic order",
        }
    }

    const fn normative(self) -> bool {
        !matches!(self, Self::Read)
    }
}

/// The precondition a create or overwrite carries.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Cond {
    IfAbsent,
    IfMatch,
    Unconditional,
}

impl Cond {
    const ALL: [Self; 3] = [Self::IfAbsent, Self::IfMatch, Self::Unconditional];

    const fn id(self) -> &'static str {
        match self {
            Self::IfAbsent => "if-absent",
            Self::IfMatch => "if-match",
            Self::Unconditional => "unconditional",
        }
    }

    const fn meaning(self) -> &'static str {
        match self {
            Self::IfAbsent => {
                "the write succeeds only when no object exists at the key, and reports a conflict otherwise"
            }
            Self::IfMatch => {
                "the write succeeds only when the object's current version token equals the token the writer read, and returns the new token (compare-and-swap)"
            }
            Self::Unconditional => "the write carries no precondition",
        }
    }
}

/// Configuration that enables an access which is not always on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Gate {
    CatalogEnrollment,
    ControlV1,
    OperatorEndpoints,
    ApiLocalTier1Compaction,
    ApiLocalOrchestrationCompaction,
    FlowLocalCompaction,
    UnityCatalog,
    Iceberg,
    EventStreams,
    Usage,
    ManagedDelta,
    CatalogRepair,
    OrchestrationRepair,
}

impl Gate {
    const ALL: [Self; 13] = [
        Self::CatalogEnrollment,
        Self::ControlV1,
        Self::OperatorEndpoints,
        Self::ApiLocalTier1Compaction,
        Self::ApiLocalOrchestrationCompaction,
        Self::FlowLocalCompaction,
        Self::UnityCatalog,
        Self::Iceberg,
        Self::EventStreams,
        Self::Usage,
        Self::ManagedDelta,
        Self::CatalogRepair,
        Self::OrchestrationRepair,
    ];

    const fn id(self) -> &'static str {
        match self {
            Self::CatalogEnrollment => "catalog-enrollment",
            Self::ControlV1 => "control-v1",
            Self::OperatorEndpoints => "control-store-operator-endpoints",
            Self::ApiLocalTier1Compaction => "api-local-tier1-compaction",
            Self::ApiLocalOrchestrationCompaction => "api-local-orchestration-compaction",
            Self::FlowLocalCompaction => "flow-local-compaction",
            Self::UnityCatalog => "unity-catalog",
            Self::Iceberg => "iceberg",
            Self::EventStreams => "event-streams",
            Self::Usage => "usage",
            Self::ManagedDelta => "managed-delta",
            Self::CatalogRepair => "catalog-repair",
            Self::OrchestrationRepair => "orchestration-repair",
        }
    }

    const fn enabled_when(self) -> &'static str {
        match self {
            Self::CatalogEnrollment => {
                "arco-api is invoked as serve-enrolled with an allocation configuration file"
            }
            Self::ControlV1 => {
                "the API binds a control/v1 catalog root: ARCO_CATALOG_CONTROL_V1_TENANT_ID and ARCO_CATALOG_CONTROL_V1_WORKSPACE_ID are set (with ARCO_CATALOG_CONTROL_V1_CURSOR_KEY)"
            }
            Self::OperatorEndpoints => {
                "ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS=true on the API (default off)"
            }
            Self::ApiLocalTier1Compaction => {
                "ARCO_COMPACTOR_URL is unset on the API, so the API compacts Tier-1 catalog domains in-process"
            }
            Self::ApiLocalOrchestrationCompaction => {
                "ARCO_ORCH_COMPACTOR_URL is unset on the API, so the API compacts orchestration events in-process"
            }
            Self::FlowLocalCompaction => {
                "ARCO_FLOW_COMPACTOR_URL is unset on a flow controller, so it compacts orchestration events in-process"
            }
            Self::UnityCatalog => "ARCO_UNITY_CATALOG_ENABLED=true on the API",
            Self::Iceberg => "ARCO_ICEBERG_ENABLED=true on the API",
            Self::EventStreams => {
                "ARCO_EVENT_STREAM_BINDINGS or ARCO_ACTIVITY_TABLE_BINDINGS is set on the API"
            }
            Self::Usage => "ARCO_USAGE_TABLE_BINDINGS is set on the API",
            Self::ManagedDelta => "ARCO_MANAGED_DELTA_ROOT is set on the API",
            Self::CatalogRepair => {
                "Full-scope repair via ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce or the compactor's internal reconcile endpoint"
            }
            Self::OrchestrationRepair => {
                "ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE=enforce, or a repair request to the flow compactor's internal reconcile endpoint"
            }
        }
    }

    /// The code that reads the configuration or takes the gated path.
    const fn anchor(self) -> Anchor {
        let (file, item, needle) = match self {
            Self::CatalogEnrollment => (API_MAIN, Item::Fn("main"), "\"serve-enrolled\""),
            Self::ControlV1 => (
                API_CONFIG,
                Item::Fn("from_env"),
                r#"env_string("ARCO_CATALOG_CONTROL_V1_TENANT_ID")"#,
            ),
            Self::OperatorEndpoints => (
                API_CONFIG,
                Item::Fn("from_env"),
                r#"env_bool("ARCO_CONTROL_STORE_OPERATOR_ENDPOINTS")"#,
            ),
            Self::ApiLocalTier1Compaction => (
                API_CATALOG_AUTHORITY,
                Item::Fn("resolve_unchecked"),
                ".unwrap_or_else(|| Arc::new(Tier1Compactor::new(storage.clone())));",
            ),
            Self::ApiLocalOrchestrationCompaction => (
                API_ORCHESTRATION_COMPACTION,
                Item::Fn("compact_orchestration_events_requiring"),
                "let compactor = MicroCompactor::new(storage);",
            ),
            Self::FlowLocalCompaction => (
                FLOW_SERVICE,
                Item::Fn("append_with_guard"),
                "local_compactor.compact_events_fenced_requiring(",
            ),
            Self::UnityCatalog => (
                API_CONFIG,
                Item::Fn("from_env"),
                r#"env_bool("ARCO_UNITY_CATALOG_ENABLED")"#,
            ),
            Self::Iceberg => (
                API_CONFIG,
                Item::Fn("from_env"),
                r#"env_bool("ARCO_ICEBERG_ENABLED")"#,
            ),
            Self::EventStreams => (
                API_CONFIG,
                Item::Fn("from_env"),
                r#"env_string("ARCO_EVENT_STREAM_BINDINGS")"#,
            ),
            Self::Usage => (
                API_CONFIG,
                Item::Fn("from_env"),
                r#"env_string("ARCO_USAGE_TABLE_BINDINGS")"#,
            ),
            Self::ManagedDelta => (
                API_CONFIG,
                Item::Fn("from_env"),
                r#"env_string("ARCO_MANAGED_DELTA_ROOT")"#,
            ),
            Self::CatalogRepair => (
                COMPACTOR_MAIN,
                Item::Const("ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV"),
                r#""ARCO_COMPACTOR_REPAIR_AUTOMATION_MODE""#,
            ),
            Self::OrchestrationRepair => (
                FLOW_COMPACTOR_MAIN,
                Item::Const("ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE_ENV"),
                r#""ARCO_FLOW_COMPACTOR_REPAIR_AUTOMATION_MODE""#,
            ),
        };
        caller(file, item, needle)
    }
}

/// A Rust item an anchor points into.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Item {
    /// A function (free, associated or a method); every function with the name
    /// in the file is a candidate.
    Fn(&'static str),
    /// A `const` item; its body is the initializer.
    Const(&'static str),
}

impl Item {
    fn label(self) -> String {
        match self {
            Self::Fn(name) => format!("fn {name}"),
            Self::Const(name) => format!("const {name}"),
        }
    }
}

/// What an anchor shows about its family.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Shows {
    /// The code builds the family's keys.
    Key,
    /// The code performs the operation on the family.
    Op(Op),
    /// The code reaches the family's protocol (a caller or a gate).
    Caller,
}

impl Shows {
    fn label(self) -> &'static str {
        match self {
            Self::Key => "key",
            Self::Op(op) => op.id(),
            Self::Caller => "caller",
        }
    }
}

/// A needle that must occur inside one named item of one source file.
#[derive(Clone, Copy, Debug)]
struct Anchor {
    file: &'static str,
    item: Item,
    needle: &'static str,
    shows: Shows,
}

const fn key(file: &'static str, item: Item, needle: &'static str) -> Anchor {
    Anchor {
        file,
        item,
        needle,
        shows: Shows::Key,
    }
}

const fn does(op: Op, file: &'static str, item: Item, needle: &'static str) -> Anchor {
    Anchor {
        file,
        item,
        needle,
        shows: Shows::Op(op),
    }
}

const fn caller(file: &'static str, item: Item, needle: &'static str) -> Anchor {
    Anchor {
        file,
        item,
        needle,
        shows: Shows::Caller,
    }
}

/// `DistributedLock` creates a lock if absent, then takes it over, renews and
/// releases it by version match.
fn lock_protocol() -> [Anchor; 2] {
    [
        does(
            Op::Create,
            LOCK,
            Item::Fn("try_acquire"),
            ".put(&self.lock_path, lock_bytes, WritePrecondition::DoesNotExist)",
        ),
        does(
            Op::Overwrite,
            LOCK,
            Item::Fn("take_over_expired"),
            "WritePrecondition::MatchesVersion(meta.version),",
        ),
    ]
}

/// One component's operations on a family, enabled when any listed gate is on
/// (always when the list is empty).
#[derive(Clone, Debug)]
struct Access {
    component: Component,
    ops: &'static [Op],
    when: &'static [Gate],
    /// Protected keys ([`write_exclusions`]) under the grant's prefix that the
    /// grant never writes, creates or deletes.
    except: &'static [&'static str],
}

const fn always(component: Component, ops: &'static [Op]) -> Access {
    Access {
        component,
        ops,
        when: &[],
        except: &[],
    }
}

const fn gated(component: Component, ops: &'static [Op], when: &'static [Gate]) -> Access {
    Access {
        component,
        ops,
        when,
        except: &[],
    }
}

impl Access {
    /// The same grant without write access to the protected `keys`.
    const fn except(mut self, keys: &'static [&'static str]) -> Self {
        self.except = keys;
        self
    }

    fn writes(&self) -> bool {
        self.ops
            .iter()
            .any(|op| matches!(op, Op::Create | Op::Overwrite | Op::Delete))
    }
}

/// A key no deployed component may create, overwrite or delete, even where a
/// prefix grant covers it. Only `writer` writes it.
struct WriteExclusion {
    /// The family the key belongs to.
    family: &'static str,
    root: Root,
    key: &'static str,
    writer: &'static str,
    reason: &'static str,
    offline_create: bool,
}

const EXCLUDED_OPS: [Op; 3] = [Op::Create, Op::Overwrite, Op::Delete];

fn write_exclusions() -> Vec<WriteExclusion> {
    vec![
        WriteExclusion {
            family: "catalog-storage-identity",
            root: Root::Workspace,
            key: IDENTITY_CLAIM,
            writer: "the offline catalog provisioner",
            offline_create: true,
            reason: "runtime must not recreate a lost storage identity or change the allocation it serves",
        },
        WriteExclusion {
            family: "format-capability-marker",
            root: Root::Workspace,
            key: FORMAT_MARKER_PATH,
            writer: "the offline bootstrap and cutover tooling",
            offline_create: true,
            reason: "the ADR-045 format-capability marker decides which formats every binary may write in the scope; a runtime component that could replace or delete it could switch formats without the drain attestation",
        },
        WriteExclusion {
            family: "format-capability-marker-offline-metastore",
            root: Root::Metastore,
            key: FORMAT_MARKER_PATH,
            writer: "the offline bootstrap operator",
            offline_create: true,
            reason: "the dedicated recovery command can create the exact marker once; no runtime component may write it",
        },
        WriteExclusion {
            family: "metastore-ledger-activation",
            root: Root::Workspace,
            key: LEDGER_PROTOCOL_ACTIVATION_PATH,
            writer: "the offline cutover tooling",
            offline_create: false,
            reason: "only a drain attested for this deployment may switch the scope to slot ownership",
        },
    ]
}

/// A writer that no deployed component reaches. Each `(needle, files)` pair
/// confines one of its builders or entry points: production code of the
/// deployed crates may contain the needle only in those files.
#[derive(Clone)]
struct Unreached {
    reason: &'static str,
    confined: &'static [(&'static str, &'static [&'static str])],
}

#[derive(Clone)]
struct Family {
    id: &'static str,
    root: Root,
    /// Literal key prefix below the root; every sample starts with it.
    prefix: String,
    /// The full key shape below the root, with placeholders.
    key_template: &'static str,
    /// Keys below the root, built by the code's path builders or pinned by an
    /// anchor to the literal that builds them.
    samples: Vec<String>,
    access: Vec<Access>,
    create: &'static [Cond],
    overwrite: &'static [Cond],
    unreached: Option<Unreached>,
    shared_prefix_group: Option<&'static str>,
    anchors: Vec<Anchor>,
    note: &'static str,
}

impl Family {
    fn components(&self) -> BTreeSet<Component> {
        self.access.iter().map(|access| access.component).collect()
    }

    fn uses(&self, op: Op) -> bool {
        self.access.iter().any(|access| access.ops.contains(&op))
    }
}

/// Families that share a root and prefix and are told apart only by their key
/// templates.
struct SharedPrefixGroup {
    id: &'static str,
    root: Root,
    prefix: &'static str,
    reason: &'static str,
}

fn shared_prefix_groups() -> Vec<SharedPrefixGroup> {
    vec![SharedPrefixGroup {
        id: "workspace-manifests",
        root: Root::Workspace,
        prefix: "manifests/",
        reason: "catalog domain pointers, immutable domain manifest snapshots and orchestration deploy manifests sit directly under manifests/ and differ only in their file names, so a grant scoped to the prefix gives every writer of one of them the same operations on the others",
    }]
}

fn strings<const N: usize>(paths: [&str; N]) -> Vec<String> {
    paths.into_iter().map(str::to_string).collect()
}

/// Delta paths of a table registered without a location (`tables/{table_id}`).
fn sample_delta_paths() -> DeltaPaths {
    DeltaPaths::legacy(SAMPLE_TABLE_ID.parse().expect("sample table id is a UUID"))
}

fn sample_date() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 11, 29).expect("sample date")
}

/// A key below a table's registered location.
fn table_relative(paths: &DeltaPaths, key: &str) -> String {
    key.strip_prefix(&format!("{}/", paths.table_root()))
        .unwrap_or_else(|| panic!("{key} is not below {}", paths.table_root()))
        .to_string()
}

// ============================================================================
// Registry
// ============================================================================

const CREATE_ONLY: &[Cond] = &[Cond::IfAbsent];
const COMPARE_AND_SWAP: &[Cond] = &[Cond::IfMatch];
const UNCONDITIONAL: &[Cond] = &[Cond::Unconditional];
const NONE: &[Cond] = &[];

fn registry() -> Vec<Family> {
    let mut families = Vec::new();
    families.extend(ledger_families());
    families.extend(lock_families());
    families.extend(record_families());
    families.extend(state_kernel_families());
    families.extend(manifest_families());
    families.extend(delta_families());
    families.extend(orchestration_families());
    families.extend(retention_families());
    families.extend(compactor_families());
    families.extend(gated_families());
    families.extend(unreached_families());
    add_bootstrap_families(&mut families);
    families
}

#[allow(clippy::too_many_lines)]
fn add_bootstrap_families(families: &mut Vec<Family>) {
    use Component::Bootstrap;
    use Op::{Create, Delete, List, Overwrite, Read};
    for (id, metastore_id, ops) in [
        (
            "metastore-ledger-events",
            "metastore-ledger-events-offline-metastore",
            &[Read, List, Create][..],
        ),
        (
            "metastore-ledger-sequences",
            "metastore-ledger-sequences-offline-metastore",
            &[Read, List, Create],
        ),
        (
            "metastore-ledger-intents",
            "metastore-ledger-intents-offline-metastore",
            &[Read, Create],
        ),
        (
            "metastore-ledger-activation",
            "metastore-ledger-activation-offline-metastore",
            &[Read],
        ),
        (
            "format-capability-marker",
            "format-capability-marker-offline-metastore",
            &[Read, Create],
        ),
        (
            "governance-projection-files",
            "governance-projection-files-offline-metastore",
            &[Read, Create],
        ),
        (
            "governance-projection-manifests",
            "governance-projection-manifests-offline-metastore",
            &[Read, Create],
        ),
        (
            "governance-projection-pointer",
            "governance-projection-pointer-offline-metastore",
            &[Read, Create, Overwrite],
        ),
    ] {
        let family = families
            .iter_mut()
            .find(|family| family.id == id)
            .expect("existing key family");
        family.access.push(always(Bootstrap, ops));
        if id == "format-capability-marker" {
            family.create = CREATE_ONLY;
            family.unreached = None;
            family.anchors.extend([
                does(
                    Create,
                    LEDGER_SLOTS,
                    Item::Fn("put_exact"),
                    "WritePrecondition::DoesNotExist",
                ),
                caller(
                    ORPHAN,
                    Item::Fn("publish_recovery_marker"),
                    "self.put_exact(FORMAT_MARKER_PATH, &bytes)",
                ),
            ]);
        }
        let mut metastore = family.clone();
        metastore.id = metastore_id;
        metastore.root = Root::Metastore;
        metastore.access = vec![always(Bootstrap, ops)];
        metastore.unreached = None;
        families.push(metastore);
    }
    let watermarks = families
        .iter()
        .find(|family| family.id == "metastore-ledger-watermarks")
        .expect("watermark keys")
        .anchors
        .clone();
    for (root, suffixes) in [
        (
            Root::Workspace,
            [
                "bootstrap-watermark",
                "bootstrap-pending",
                "bootstrap-receipts",
                "bootstrap-orphan-receipts",
                "bootstrap-audit-attempts",
                "bootstrap-audit-outcomes",
                "bootstrap-audit-probes",
            ],
        ),
        (
            Root::Metastore,
            [
                "metastore-bootstrap-watermark",
                "metastore-bootstrap-pending",
                "metastore-bootstrap-receipts",
                "metastore-bootstrap-orphan-receipts",
                "metastore-bootstrap-audit-attempts",
                "metastore-bootstrap-audit-outcomes",
                "metastore-bootstrap-audit-probes",
            ],
        ),
    ] {
        let [
            latest,
            pending,
            receipts,
            orphan,
            attempts,
            outcomes,
            probes,
        ] = suffixes;
        for (id, path) in [
            (latest, "ledger/metastore-latest/watermark.json"),
            (pending, "ledger/metastore-latest/pending.json"),
        ] {
            families.push(Family {
                id, root, prefix: path.into(), key_template: path, samples: strings([path]),
                access: vec![always(Bootstrap, &[Read, Create, Overwrite])],
                create: CREATE_ONLY, overwrite: COMPARE_AND_SWAP, unreached: None,
                shared_prefix_group: None, anchors: watermarks.clone(),
                note: "bootstrap advances only the monotonic pending and latest watermarks, never the protocol activation record",
            });
        }
        for (id, path, mut anchors) in [
            (
                receipts,
                BOOTSTRAP_RECEIPT_PATH,
                vec![
                    key(
                        BOOTSTRAP,
                        Item::Const("BOOTSTRAP_RECEIPT_PATH"),
                        BOOTSTRAP_RECEIPT_PATH,
                    ),
                    caller(
                        BOOTSTRAP,
                        Item::Fn("enforcing_state"),
                        ".enforcing_bootstrap(head, usize::MAX)",
                    ),
                    caller(
                        BOOTSTRAP,
                        Item::Fn("enforcing_bootstrap"),
                        ".read_record::<Receipt>(BOOTSTRAP_RECEIPT_PATH)",
                    ),
                    caller(
                        BOOTSTRAP,
                        Item::Fn("check_bootstrap_progress"),
                        ".read_record::<BootstrapProgress>(BOOTSTRAP_RECEIPT_PATH)",
                    ),
                    caller(
                        BOOTSTRAP,
                        Item::Fn("require_legacy_bootstrap"),
                        ".get_raw(BOOTSTRAP_RECEIPT_PATH)",
                    ),
                ],
            ),
            (
                orphan,
                ORPHAN_RECOVERY_RECEIPT_PATH,
                vec![
                    key(
                        ORPHAN,
                        Item::Const("ORPHAN_RECOVERY_RECEIPT_PATH"),
                        ORPHAN_RECOVERY_RECEIPT_PATH,
                    ),
                    caller(
                        ORPHAN,
                        Item::Fn("orphan_recovery_pending"),
                        ".read_record::<RecoveryReceipt>(ORPHAN_RECOVERY_RECEIPT_PATH)",
                    ),
                ],
            ),
        ] {
            let mut access = vec![always(Bootstrap, &[Read, Create, Overwrite])];
            if root == Root::Workspace {
                access.push(always(Component::Api, &[Read]));
            }
            anchors.extend([
                does(
                    Create,
                    LEDGER_SLOTS,
                    Item::Fn("put_exact"),
                    "WritePrecondition::DoesNotExist",
                ),
                caller(
                    BOOTSTRAP,
                    Item::Fn("create_record"),
                    "self.put_exact(path, &bytes)",
                ),
                does(
                    Overwrite,
                    BOOTSTRAP,
                    Item::Fn("save_record"),
                    "WritePrecondition::MatchesVersion(stored.version.clone())",
                ),
            ]);
            families.push(Family {
                id, root, prefix: path.into(), key_template: path, samples: strings([path]), access,
                create: CREATE_ONLY, overwrite: COMPARE_AND_SWAP, unreached: None,
                shared_prefix_group: None, anchors,
                note: "offline operation receipts are created once and advance by version match; the API reads them to refuse the grants of an unfinished bootstrap",
            });
        }
        for (id, prefix, path, ops, item, create_anchor) in [
            (
                attempts,
                "decision-audit/v1/attempts/",
                "decision-audit/v1/attempts/{id}.json",
                &[Read, Create][..],
                "load_attempt",
                "write_batch",
            ),
            (
                outcomes,
                "decision-audit/v1/outcomes/",
                "decision-audit/v1/outcomes/{id}.json",
                &[Read, Create],
                "record_outcome",
                "record_outcome",
            ),
            (
                probes,
                "decision-audit/v1/probes/",
                "decision-audit/v1/probes/{id}.json",
                &[Read, Create, Delete],
                "probe",
                "probe",
            ),
        ] {
            let mut anchors = vec![
                key(DECISION_AUDIT, Item::Fn(item), prefix),
                does(
                    Create,
                    DECISION_AUDIT,
                    Item::Fn(create_anchor),
                    "WritePrecondition::DoesNotExist",
                ),
            ];
            if id == probes {
                anchors.push(does(
                    Delete,
                    DECISION_AUDIT,
                    Item::Fn("probe"),
                    "storage.delete(&path)",
                ));
            }
            families.push(Family {
                id, root, prefix: prefix.into(), key_template: path,
                samples: vec![format!("{prefix}{SAMPLE_ULID}.json")],
                access: vec![always(Bootstrap, ops)],
                create: CREATE_ONLY, overwrite: NONE, unreached: None, shared_prefix_group: None,
                anchors, note: "offline class A write-ahead and outcomes are create-only; only the temporary read-back probe is deleted",
            });
        }
    }
    for (root, id) in [
        (Root::Workspace, "bootstrap-scope-evidence"),
        (Root::Metastore, "metastore-bootstrap-scope-evidence"),
    ] {
        families.push(Family {
            id, root, prefix: BOOTSTRAP_SCOPE_EVIDENCE_PATH.into(), key_template: BOOTSTRAP_SCOPE_EVIDENCE_PATH,
            samples: strings([BOOTSTRAP_SCOPE_EVIDENCE_PATH]),
            access: vec![always(Bootstrap, &[Read])], create: NONE, overwrite: NONE,
            unreached: None, shared_prefix_group: None,
            anchors: vec![key(ORPHAN, Item::Const("BOOTSTRAP_SCOPE_EVIDENCE_PATH"), BOOTSTRAP_SCOPE_EVIDENCE_PATH),
                does(Read, ORPHAN, Item::Fn("read_bootstrap_scope_evidence"), "BOOTSTRAP_SCOPE_EVIDENCE_PATH")],
            note: "the deployment authority owns the exact current identity and closure evidence; the offline bootstrap role never writes it",
        });
    }
    families.push(Family {
        id: "bootstrap-tenant-principals", root: Root::TenantIdentity,
        prefix: "control/v1/domains/principals/".into(), key_template: "control/v1/domains/principals/{head,manifests,transactions,checkpoints,segments,indexes}/...",
        samples: vec![ControlMvpPaths::new("principals").current_pointer()],
        access: vec![always(Bootstrap, &[Read])], create: NONE, overwrite: NONE,
        unreached: None, shared_prefix_group: None,
        anchors: vec![key(CONTROL_MVP, Item::Fn("base_prefix"), "control/v1/domains/"),
            caller(CONTROL_MVP, Item::Fn("new_identity_principals"), r#"StateScope::tenant_identity(storage.tenant_id(), "principals")"#)],
        note: "named cuts are authenticated using the tenant principal authority reader; bootstrap never writes tenant identity",
    });
    families.push(Family {
        id: "indexed-head", root: Root::Metastore,
        prefix: "indexed/head".into(), key_template: "indexed/head",
        samples: strings(["indexed/head"]),
        access: vec![always(Component::Api, &[Read]), always(Bootstrap, &[Read])],
        create: NONE, overwrite: NONE, unreached: None, shared_prefix_group: None,
        anchors: vec![key(METASTORE_LEDGER, Item::Const("INDEXED_HEAD"), r#""indexed/head""#),
            does(Read, METASTORE_LEDGER, Item::Fn("require_publication"), "root.head_raw(INDEXED_HEAD)")],
        note: "before the metastore ledger or its projection is changed, and before a reader settles an unfinished append, the ledger checks whether the metastore has an indexed root and then refuses, because the change would have no effect there; the check must be able to tell a missing key from a denied one, which on S3 also needs s3:ListBucket for this prefix; the off-by-default indexed server, which writes this key, is not part of this contract",
    });
}

#[allow(clippy::too_many_lines)]
fn ledger_families() -> Vec<Family> {
    use Component::{
        AntiEntropy, Api, Compactor, FlowAutomationReconciler, FlowCompactor, FlowDispatcher,
        FlowSweeper, FlowTimerIngest,
    };
    use Op::{Create, Delete, List, Overwrite, Read};
    // The Unity Catalog governance routes and the native managed-root routes
    // append to the metastore ledger. The native routes are always mounted,
    // but creating a managed root needs ARCO_MANAGED_DELTA_ROOT, so without
    // either gate no route appends. Settlement writes only into a head that
    // those appends left unsettled.
    const METASTORE_WRITERS: &[Gate] = &[Gate::UnityCatalog, Gate::ManagedDelta];

    vec![
        Family {
            id: "catalog-ledger-events",
            root: Root::Workspace,
            prefix: "ledger/".into(),
            key_template: "ledger/{domain}/{event_id}.json",
            samples: [CatalogDomain::Catalog, CatalogDomain::Lineage]
                .into_iter()
                .map(|domain| CatalogPaths::ledger_event(domain, SAMPLE_ULID))
                .collect(),
            access: vec![
                always(Api, &[Read, Create]).except(&[LEDGER_PROTOCOL_ACTIVATION_PATH]),
                always(Compactor, &[Read, List]),
                always(AntiEntropy, &[List]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("ledger_event"),
                    r#"format!("ledger/{}/{}.json", domain.as_str(), event_id)"#,
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("append_ledger_event_recorded"),
                    ".put_ledger(&key, Bytes::from(json.clone()))",
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("put_exact_catalog_event"),
                    ".put_raw(path, payload.clone(), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Read,
                    TIER1_WRITER,
                    Item::Fn("existing_ledger_event_matches"),
                    "let bytes = self.storage.get_raw(path).await?;",
                ),
                does(
                    List,
                    ANTI_ENTROPY,
                    Item::Fn("run_pass"),
                    ".list_page_meta(&prefix, start_after, limit)",
                ),
                does(
                    List,
                    CATALOG_RECONCILER,
                    Item::Fn("list_files"),
                    "let paths = self.storage.list(prefix).await?;",
                ),
                caller(
                    CATALOG_RECONCILER,
                    Item::Fn("check"),
                    "let ledger_events = self.list_files(&ledger_prefix).await?;",
                ),
                caller(
                    COMPACTOR_MAIN,
                    Item::Fn("run_compaction_cycle"),
                    "run_auto_anti_entropy(state).await?;",
                ),
            ],
            note: "legacy catalog DDL appends Tier-1 events and reads a conflicting event back; the compactor's automatic anti-entropy lists lineage and executions events, and its repair checks and the anti-entropy job list the events of the domain they check",
        },
        Family {
            id: "orchestration-ledger-events",
            root: Root::Workspace,
            prefix: format!("{}/", FlowPaths::ORCHESTRATION_LEDGER_PREFIX),
            key_template: "ledger/orchestration/{date}/{event_id}.json",
            samples: vec![FlowPaths::orchestration_event_path(
                "2026-11-29",
                SAMPLE_ULID,
            )],
            access: vec![
                always(Api, &[Read, Create]),
                always(FlowDispatcher, &[Read, Create]),
                always(FlowSweeper, &[Read, Create]),
                always(FlowAutomationReconciler, &[Read, Create]),
                always(FlowTimerIngest, &[Read, Create]),
                always(FlowCompactor, &[Read, Create]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("orchestration_event_path"),
                    "Self::ORCHESTRATION_LEDGER_PREFIX",
                ),
                does(
                    Create,
                    FLOW_LEDGER,
                    Item::Fn("append"),
                    ".put_raw(&path, payload.clone(), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Read,
                    FLOW_LEDGER,
                    Item::Fn("append"),
                    "let existing = self.storage.get_raw(&path).await?;",
                ),
                does(
                    Create,
                    FLOW_COMPACTOR_REPLAY,
                    Item::Fn("put_immutable"),
                    ".put_raw(path, data.clone(), WritePrecondition::DoesNotExist)",
                ),
            ],
            note: "every orchestration append creates its event and reads it back on a conflict; exact restore can create byte-identical witnessed events before its fenced install; no component lists these events: the sweeper tells an idle workspace from a lagging one by reading the orchestration compaction lock instead",
        },
        Family {
            id: "metastore-ledger-events",
            root: Root::Workspace,
            prefix: "ledger/metastore/".into(),
            key_template: "ledger/metastore/{event_id}.json",
            samples: strings(["ledger/metastore/01ARZ3NDEKTSV4RRFFQ69G5FAV.json"]),
            access: vec![
                always(Api, &[Read, List]),
                gated(Api, &[Create], METASTORE_WRITERS),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    METASTORE_LEDGER,
                    Item::Const("METASTORE_LEDGER_PREFIX"),
                    r#""ledger/metastore/""#,
                ),
                key(
                    METASTORE_LEDGER,
                    Item::Fn("event_path"),
                    r#"format!("{METASTORE_LEDGER_PREFIX}{event_id}.json")"#,
                ),
                does(
                    Create,
                    METASTORE_LEDGER,
                    Item::Fn("append_event"),
                    ".put_raw(&path, candidate.clone(), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Create,
                    METASTORE_LEDGER_HEAD,
                    Item::Fn("fence_slot"),
                    ".put_raw(&path, Bytes::from(abort), WritePrecondition::DoesNotExist)",
                ),
                does(
                    List,
                    METASTORE_LEDGER,
                    Item::Fn("load_events"),
                    ".list(METASTORE_LEDGER_PREFIX)",
                ),
                caller(
                    UC_PERMISSIONS,
                    Item::Fn("compiled_permissions"),
                    "let state = ledger.replay().await?;",
                ),
                caller(
                    API_CATALOG_AUTHZ,
                    Item::Fn("require"),
                    "arco_uc::permissions::resolve_admitted_permissions(",
                ),
                caller(
                    METASTORE_LEDGER,
                    Item::Fn("latest_watermark"),
                    "self.settle_for_reader(latest, pending, target)",
                ),
                caller(
                    METASTORE_LEDGER,
                    Item::Fn("reserve_sequence"),
                    "self.settle_taken_sequence(event.sequence)",
                ),
                caller(
                    MANAGED_ROOTS,
                    Item::Fn("write_managed_root"),
                    ".append_event(&event)",
                ),
                caller(
                    API_STORAGE_GOVERNANCE,
                    Item::Fn("create_managed_root"),
                    "managed_roots::create_managed_root(",
                ),
            ],
            note: "native Delta writes compile catalog permissions by replaying the metastore ledger, so the API lists and reads it on every deployment; Unity Catalog governance routes and the native managed-root routes append events create-only, and an append whose event never landed is settled with a no-op abort event written create-only at that append's own event key, by the failing writer or, once the slot is idle past its bound, by a later read of the ledger head or by the next writer that collides with its reservation",
        },
        Family {
            id: "metastore-ledger-sequences",
            root: Root::Workspace,
            prefix: "ledger/metastore-sequences/".into(),
            key_template: "ledger/metastore-sequences/{sequence:020}.event_id",
            samples: strings(["ledger/metastore-sequences/00000000000000000001.event_id"]),
            access: vec![
                always(Api, &[Read, List]),
                gated(Api, &[Create, Delete], METASTORE_WRITERS),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    METASTORE_LEDGER,
                    Item::Const("METASTORE_LEDGER_SEQUENCE_PREFIX"),
                    r#""ledger/metastore-sequences/""#,
                ),
                key(
                    METASTORE_LEDGER,
                    Item::Fn("sequence_path"),
                    r#"format!("{METASTORE_LEDGER_SEQUENCE_PREFIX}{sequence:020}.event_id")"#,
                ),
                does(
                    Create,
                    METASTORE_LEDGER,
                    Item::Fn("reserve_sequence"),
                    ".put_raw(sequence_path, owner, WritePrecondition::DoesNotExist)",
                ),
                does(
                    Create,
                    METASTORE_LEDGER_HEAD,
                    Item::Fn("restore_reservation"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    List,
                    METASTORE_LEDGER,
                    Item::Fn("latest_watermark_from_sequence_markers"),
                    ".list(METASTORE_LEDGER_SEQUENCE_PREFIX)",
                ),
                does(
                    List,
                    METASTORE_LEDGER,
                    Item::Fn("max_reserved_sequence"),
                    ".list(METASTORE_LEDGER_SEQUENCE_PREFIX)",
                ),
                caller(
                    UC_PERMISSIONS,
                    Item::Fn("compiled_permissions"),
                    "ledger.latest_watermark().await?",
                ),
                caller(
                    UC_PERMISSIONS,
                    Item::Fn("compiled_permissions"),
                    "ledger.cached_permission_watermark().await?",
                ),
            ],
            note: "appends create an immutable sequence marker before raising the pending watermark. Settlement can restore reservations that older binaries deleted. Before a latest-watermark marker exists, permission compilation lists reservations to find the watermark. P3a retains the gated API delete grant solely for compatibility while legacy writers that require it can still run or restart. P3d withdraws it only after verifying the drain and preventing all such writers from restarting. Owned writers never delete reservations",
        },
        Family {
            id: "metastore-ledger-intents",
            root: Root::Workspace,
            prefix: METASTORE_SLOT_INTENT_PREFIX.into(),
            key_template: "ledger/metastore-intents/{sequence:020}.json",
            samples: vec![metastore_slot_intent_path(1)],
            access: vec![
                always(Api, &[Read]),
                gated(Api, &[Create], METASTORE_WRITERS),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    "crates/arco-catalog/src/metastore/slot_intent.rs",
                    Item::Const("METASTORE_SLOT_INTENT_PREFIX"),
                    r#""ledger/metastore-intents/""#,
                ),
                key(
                    LEDGER_SLOTS,
                    Item::Fn("read_intent"),
                    "&metastore_slot_intent_path(sequence)",
                ),
                caller(LEDGER_SLOTS, Item::Fn("read_intent"), ".evidence_bytes("),
                does(
                    Read,
                    LEDGER_EVIDENCE,
                    Item::Fn("evidence_bytes"),
                    ".get_raw(path)",
                ),
                does(
                    Read,
                    LEDGER_EVIDENCE,
                    Item::Fn("evidence_bytes"),
                    ".get_bounded_with_meta(path, limit)",
                ),
                does(
                    Create,
                    LEDGER_SLOTS,
                    Item::Fn("put_exact"),
                    "WritePrecondition::DoesNotExist",
                ),
                caller(
                    LEDGER_SLOTS,
                    Item::Fn("write_intent"),
                    "self.put_exact(&path, &bytes)",
                ),
            ],
            note: "activated governance writers record exact event bytes before reserving a slot; settlement reads the intent by slot to adopt those bytes",
        },
        Family {
            id: "metastore-ledger-activation",
            root: Root::Workspace,
            prefix: LEDGER_PROTOCOL_ACTIVATION_PATH.into(),
            key_template: "ledger/metastore-latest/protocol-activation.json",
            samples: strings([LEDGER_PROTOCOL_ACTIVATION_PATH]),
            access: vec![always(Api, &[Read])],
            create: NONE,
            overwrite: NONE,
            shared_prefix_group: None,
            unreached: Some(Unreached {
                reason: "only offline cutover tooling activates or retires a drained deployment",
                confined: &[
                    ("activate_ledger_protocol(", &[LEDGER_PROTOCOL]),
                    ("retire_ledger_protocol(", &[LEDGER_PROTOCOL]),
                ],
            }),
            anchors: vec![
                key(
                    LEDGER_PROTOCOL,
                    Item::Const("LEDGER_PROTOCOL_ACTIVATION_PATH"),
                    r#""ledger/metastore-latest/protocol-activation.json""#,
                ),
                does(
                    Read,
                    LEDGER_PROTOCOL,
                    Item::Fn("read_activation"),
                    ".head_raw(LEDGER_PROTOCOL_ACTIVATION_PATH)",
                ),
                caller(
                    METASTORE_LEDGER,
                    Item::Fn("append_event"),
                    "protocol::active_ledger_protocol(&self.storage)",
                ),
            ],
            note: "the scope's activation record selects the ledger protocol for this deployment; retirement invalidates its attested drain",
        },
        Family {
            id: "metastore-ledger-watermarks",
            root: Root::Workspace,
            prefix: "ledger/metastore-latest/".into(),
            key_template: "ledger/metastore-latest/{watermark|pending}.json",
            samples: strings([
                "ledger/metastore-latest/watermark.json",
                "ledger/metastore-latest/pending.json",
            ]),
            access: vec![
                always(Api, &[Read]),
                gated(Api, &[Create, Overwrite], METASTORE_WRITERS)
                    .except(&[LEDGER_PROTOCOL_ACTIVATION_PATH]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    METASTORE_LEDGER,
                    Item::Const("METASTORE_LEDGER_LATEST_WATERMARK"),
                    r#""ledger/metastore-latest/watermark.json""#,
                ),
                key(
                    METASTORE_LEDGER,
                    Item::Const("METASTORE_LEDGER_PENDING_WATERMARK"),
                    r#""ledger/metastore-latest/pending.json""#,
                ),
                does(
                    Create,
                    METASTORE_LEDGER,
                    Item::Fn("update_watermark_marker_inner"),
                    "let precondition = current.map_or(WritePrecondition::DoesNotExist, |current| {",
                ),
                does(
                    Overwrite,
                    METASTORE_LEDGER,
                    Item::Fn("update_watermark_marker_inner"),
                    "WritePrecondition::MatchesVersion(current.version)",
                ),
                does(
                    Read,
                    METASTORE_LEDGER,
                    Item::Fn("latest_watermark"),
                    ".read_watermark_marker(METASTORE_LEDGER_PENDING_WATERMARK)",
                ),
                caller(
                    METASTORE_LEDGER_HEAD,
                    Item::Fn("settle_absent_slot"),
                    "METASTORE_LEDGER_PENDING_WATERMARK,",
                ),
                caller(
                    METASTORE_LEDGER_HEAD,
                    Item::Fn("persist_settled_watermark"),
                    "METASTORE_LEDGER_LATEST_WATERMARK,",
                ),
            ],
            note: "the permission compile reads the latest and pending watermarks; appends advance both by version match, and while the pending watermark is ahead any read of the ledger head settles it, as does a writer that collides with an idle reservation, advancing the latest watermark the same way and raising the pending watermark over a slot before it fences that slot",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn lock_families() -> Vec<Family> {
    use Component::{
        Api, Compactor, ControlStoreWorker, FlowAutomationReconciler, FlowCompactor,
        FlowDispatcher, FlowSweeper, FlowTimerIngest,
    };
    use Op::{Create, Delete, Overwrite, Read};
    const LOCK_OPS: &[Op] = &[Read, Create, Overwrite];

    let with_lock_protocol = |mut anchors: Vec<Anchor>| {
        anchors.extend(lock_protocol());
        anchors
    };

    vec![
        Family {
            id: "catalog-domain-locks",
            root: Root::Workspace,
            prefix: "locks/".into(),
            key_template: "locks/{domain}.lock.json",
            samples: [
                CatalogDomain::Catalog,
                CatalogDomain::Lineage,
                CatalogDomain::Executions,
            ]
            .into_iter()
            .map(CatalogPaths::domain_lock)
            .collect(),
            access: vec![
                always(Component::CatalogProvisioner, LOCK_OPS),
                always(Api, LOCK_OPS),
                always(Compactor, LOCK_OPS),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: with_lock_protocol(vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("domain_lock"),
                    r#"format!("locks/{}.lock.json", domain.as_str())"#,
                ),
                key(
                    SCOPED_STORAGE,
                    Item::Fn("lock"),
                    "self.scoped_path(&CatalogPaths::domain_lock(domain))",
                ),
                caller(
                    TIER1_WRITER,
                    Item::Fn("new"),
                    "let lock = DistributedLock::new(backend, lock_path);",
                ),
                caller(
                    NOTIFICATION_CONSUMER,
                    Item::Fn("process_tier1_domain_events"),
                    "let lock = DistributedLock::new(self.storage.backend().clone(), lock_path);",
                ),
                does(
                    Read,
                    TIER1_COMPACTOR,
                    Item::Fn("sync_compact"),
                    "lock.read_lock_info()",
                ),
            ]),
            note: "the legacy writer holds the domain lock; the compactor acquires it for notifications and reads it to validate a sync compaction's fencing token",
        },
        Family {
            id: "retention-gc-lock",
            root: Root::Workspace,
            prefix: "locks/workspace-retention-gc.lock.json".into(),
            key_template: "locks/workspace-retention-gc.lock.json",
            samples: strings(["locks/workspace-retention-gc.lock.json"]),
            access: vec![
                always(ControlStoreWorker, LOCK_OPS),
                gated(Compactor, LOCK_OPS, &[Gate::CatalogRepair]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: with_lock_protocol(vec![
                key(
                    WORKSPACE_SNAPSHOT,
                    Item::Const("RETENTION_GC_LOCK_PATH"),
                    r#""locks/workspace-retention-gc.lock.json""#,
                ),
                caller(
                    RETENTION_COORDINATION,
                    Item::Fn("recover_stale_epoch"),
                    "DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH)",
                ),
                does(
                    Read,
                    RETENTION_COORDINATION,
                    Item::Fn("holds_live_retention_lease"),
                    "DistributedLock::new(Arc::new(storage.clone()), RETENTION_GC_LOCK_PATH)",
                ),
                caller(
                    CATALOG_RECONCILER,
                    Item::Fn("repair_with_scope"),
                    "DistributedLock::new(Arc::new(retention.clone()), RETENTION_GC_LOCK_PATH)",
                ),
            ]),
            note: "control-store GC and maintenance hold the workspace retention lease; catalog repair takes it before it deletes",
        },
        Family {
            id: "control-store-worker-job-records",
            root: Root::Workspace,
            prefix: "locks/control-store-worker/".into(),
            key_template: "locks/control-store-worker/{domain}/selected-job.json",
            samples: strings(["locks/control-store-worker/catalog/selected-job.json"]),
            access: vec![always(
                ControlStoreWorker,
                &[Read, Create, Overwrite, Delete],
            )],
            create: UNCONDITIONAL,
            overwrite: UNCONDITIONAL,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CONTROL_STORE_WORKER,
                    Item::Const("SELECTED_JOB_PREFIX"),
                    r#""locks/control-store-worker/""#,
                ),
                key(
                    CONTROL_STORE_WORKER,
                    Item::Fn("selected_job_path"),
                    r#"format!("{SELECTED_JOB_PREFIX}{domain}/selected-job.json")"#,
                ),
                does(
                    Create,
                    CONTROL_STORE_WORKER,
                    Item::Fn("persist_selected_job"),
                    "WritePrecondition::None,",
                ),
                does(
                    Overwrite,
                    CONTROL_STORE_WORKER,
                    Item::Fn("persist_selected_job"),
                    "WritePrecondition::None,",
                ),
                does(
                    Delete,
                    CONTROL_STORE_WORKER,
                    Item::Fn("clear_selected_job"),
                    "storage.delete(&selected_job_path(domain))",
                ),
                does(
                    Read,
                    CONTROL_STORE_WORKER,
                    Item::Fn("load_selected_job"),
                    "let bytes = storage.get_raw(&path).await?;",
                ),
            ],
            note: "the worker persists the selected maintenance job without a precondition and deletes it when the job finishes",
        },
        Family {
            id: "orchestration-compaction-lock",
            root: Root::Bucket,
            prefix: "locks/orchestration.compaction.lock.json".into(),
            key_template: "locks/orchestration.compaction.lock.json",
            samples: strings(["locks/orchestration.compaction.lock.json"]),
            access: vec![
                always(Api, LOCK_OPS),
                always(FlowDispatcher, LOCK_OPS),
                always(FlowSweeper, LOCK_OPS),
                always(FlowAutomationReconciler, LOCK_OPS),
                always(FlowTimerIngest, LOCK_OPS),
                always(FlowCompactor, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: with_lock_protocol(vec![
                key(
                    FLOW_CRATE_PATHS,
                    Item::Const("ORCHESTRATION_COMPACTION_LOCK_PATH"),
                    r#""locks/orchestration.compaction.lock.json""#,
                ),
                caller(
                    FLOW_SERVICE,
                    Item::Fn("orchestration_compaction_lock"),
                    "DistributedLock::new(storage.backend().clone(), lock_path)",
                ),
                caller(
                    FLOW_SERVICE,
                    Item::Fn("establish_fold_capability_barrier"),
                    "let guard = orchestration_compaction_lock(storage)",
                ),
                caller(
                    FLOW_SERVICE,
                    Item::Fn("append_checked_events_and_compact"),
                    "let guard = orchestration_compaction_lock(&ledger.storage())",
                ),
                does(
                    Read,
                    FLOW_SERVICE,
                    Item::Fn("ledger_freshness_witness"),
                    "let record = match lock.read_lock_info().await {",
                ),
                caller(
                    FLOW_AUTOMATION_RECONCILER,
                    Item::Fn("publish_at_fresh_cut"),
                    "load_backfill_cut(&state.ledger, &state.compactor, url)",
                ),
                caller(
                    FLOW_SERVICE,
                    Item::Fn("publish_unless_hiding"),
                    "let guard = orchestration_compaction_lock(compactor.scoped_storage())",
                ),
                caller(
                    FLOW_SERVICE,
                    Item::Fn("append_events_at_epoch"),
                    ".try_acquire_after(DEFAULT_LOCK_TTL, epoch)",
                ),
                caller(
                    FLOW_SWEEPER_SERVICE,
                    Item::Fn("run_handler"),
                    "orchestration_ledger_freshness(&state.storage, &manifest)",
                ),
                caller(
                    API_ORCHESTRATION_COMPACTION,
                    Item::Fn("acquire_compaction_lease"),
                    "let lock = DistributedLock::new(storage.backend().clone(), lock_path)",
                ),
                caller(
                    FLOW_STATE,
                    Item::Fn("cancel_run"),
                    "let lock = DistributedLock::new(self.storage.backend().clone(), lock_path)",
                ),
                // An acquisition that keeps no entry drops every workspace's evidence.
                caller(
                    FLOW_SERVICE,
                    Item::Fn("orchestration_compaction_lock"),
                    ".with_workspace_appends(storage.tenant_id(), storage.workspace_id())",
                ),
                caller(
                    API_ORCHESTRATION_COMPACTION,
                    Item::Fn("acquire_compaction_lease"),
                    ".with_workspace_appends(storage.tenant_id(), storage.workspace_id())",
                ),
                caller(
                    API_ORCHESTRATION_COMPACTION,
                    Item::Fn("compact_event_paths_with_result"),
                    ".with_workspace_appends(storage.tenant_id(), storage.workspace_id())",
                ),
                caller(
                    FLOW_STATE,
                    Item::Fn("cancel_run"),
                    ".with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id())",
                ),
                caller(
                    FLOW_COMPACTOR_SERVICE,
                    Item::Fn("acquire_push_compaction_lease"),
                    ".with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id())",
                ),
                caller(
                    FLOW_DURABLE_PUSH,
                    Item::Fn("acquire_durable_push_lease"),
                    ".with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id())",
                ),
                caller(
                    FLOW_WORKER_PULL,
                    Item::Fn("transact"),
                    ".with_workspace_appends(self.storage.tenant_id(), self.storage.workspace_id())",
                ),
                does(
                    Read,
                    FLOW_COMPACTOR_SERVICE,
                    Item::Fn("validate_fencing_lock"),
                    "let lock = DistributedLock::new(self.storage.backend().clone(), lock_path);",
                ),
            ]),
            note: "every orchestration append, API cancel and manifest deploy hold this bucket-wide lock around compaction. The sweeper and backfill planner read it by exact key. The planner conditionally acquires it at the published epoch to admit work. Both take a fresh lease for a fenced empty repair after an unpublished acquisition, the sweeper only while a cancelled run waits. The flow compactor only reads it, to validate a caller's fence. Its two capability refresh endpoints try to acquire it when they have to publish, so under these grants such a refresh fails and writes nothing. The record also keeps evidence of each workspace's acquisitions, which is recorded and unused; see ADR-046",
        },
        Family {
            id: "control-plane-root-lock",
            root: Root::Workspace,
            prefix: ControlPlaneTxPaths::root_lock(),
            key_template: "locks/root.lock.json",
            samples: vec![ControlPlaneTxPaths::root_lock()],
            access: vec![always(Api, LOCK_OPS)],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: with_lock_protocol(vec![
                key(
                    CORE_TRANSACTIONS,
                    Item::Fn("root_lock"),
                    r#"LockKey::custom("root")"#,
                ),
                key(
                    API_TRANSACTIONS,
                    Item::Fn("scoped_lock"),
                    "DistributedLock::new(Arc::new(self.storage.clone()), lock_path)",
                ),
                caller(
                    API_TRANSACTIONS,
                    Item::Fn("execute_claimed_root"),
                    "let root_lock = self.scoped_lock(&root_lock_path);",
                ),
            ]),
            note: "root control-plane transactions hold this lock; it is built over the request's scoped storage, so each workspace has its own",
        },
        Family {
            id: "orchestration-batch-repair-locks",
            root: Root::Workspace,
            prefix: "locks/transactions/orchestration/".into(),
            key_template: "locks/transactions/orchestration/{tx_id}.repair.lock.json",
            samples: strings(["locks/transactions/orchestration/tx.repair.lock.json"]),
            access: vec![always(Api, LOCK_OPS)],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: with_lock_protocol(vec![
                key(
                    API_TRANSACTIONS,
                    Item::Fn("repair_prepared_orchestration_batch"),
                    r#""locks/transactions/orchestration/{}.repair.lock.json","#,
                ),
                key(
                    API_TRANSACTIONS,
                    Item::Fn("scoped_lock"),
                    "DistributedLock::new(Arc::new(self.storage.clone()), lock_path)",
                ),
                caller(
                    API_TRANSACTIONS,
                    Item::Fn("repair_prepared_orchestration_batch"),
                    "let repair_lock = self.scoped_lock(&repair_lock_path);",
                ),
                caller(
                    API_TRANSACTIONS,
                    Item::Fn("resume_clean_prepared_orchestration_batch"),
                    "let repair_lock = self.scoped_lock(&repair_lock_path);",
                ),
            ]),
            note: "orchestration batch repair and clean resume hold one lock per prepared transaction; built over the request's scoped storage",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn record_families() -> Vec<Family> {
    use Component::{Api, ControlStoreWorker};
    use Op::{Create, List, Overwrite, Read};

    vec![
        Family {
            id: "control-plane-commit-receipts",
            root: Root::Workspace,
            prefix: "commits/".into(),
            key_template: "commits/{root|orchestration}/{commit_id}.json",
            samples: vec![
                ControlPlaneTxPaths::root_commit_receipt(SAMPLE_ULID),
                ControlPlaneTxPaths::orchestration_commit_receipt(SAMPLE_ULID),
            ],
            access: vec![always(Api, &[Read, Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CORE_TRANSACTIONS,
                    Item::Fn("root_commit_receipt"),
                    r#"format!("commits/root/{commit_id}.json")"#,
                ),
                key(
                    CORE_TRANSACTIONS,
                    Item::Fn("orchestration_commit_receipt"),
                    r#"format!("commits/orchestration/{commit_id}.json")"#,
                ),
                does(
                    Create,
                    API_TRANSACTIONS,
                    Item::Fn("execute_claimed_root"),
                    "&ControlPlaneTxPaths::root_commit_receipt(&receipt.root_commit_id),",
                ),
                does(
                    Create,
                    API_TRANSACTIONS,
                    Item::Fn("finalize_orchestration_commit"),
                    "&ControlPlaneTxPaths::orchestration_commit_receipt(&commit_id),",
                ),
            ],
            note: "commit receipts are created once; a create conflict marks the transaction for repair",
        },
        Family {
            id: "catalog-idempotency-markers",
            root: Root::Workspace,
            prefix: format!("{}/", arco_catalog::idempotency::CATALOG_IDEMPOTENCY_PREFIX),
            key_template: "_catalog/idempotency/{operation}/{key_hash}.json",
            samples: vec![CatalogIdempotencyMarker::storage_path(
                CatalogOperation::CreateCatalog,
                SAMPLE_KEY_HASH,
            )],
            access: vec![
                always(Api, &[Read, Create, Overwrite]),
                gated(Api, &[List], &[Gate::OperatorEndpoints]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_IDEMPOTENCY,
                    Item::Fn("storage_path"),
                    "CATALOG_IDEMPOTENCY_PREFIX,",
                ),
                does(
                    Create,
                    CATALOG_IDEMPOTENCY,
                    Item::Fn("claim"),
                    ".put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Overwrite,
                    CATALOG_IDEMPOTENCY,
                    Item::Fn("finalize"),
                    "let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());",
                ),
                does(
                    Overwrite,
                    CATALOG_IDEMPOTENCY,
                    Item::Fn("takeover"),
                    "let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());",
                ),
                does(
                    List,
                    SHADOW_REPLAY,
                    Item::Fn("load_extended_catalog_shadow_source"),
                    "for path in storage.list(&marker_prefix).await? {",
                ),
                does(
                    List,
                    SHADOW_REPLAY,
                    Item::Fn("idempotency_comparison"),
                    "for path in storage.list(&marker_prefix).await? {",
                ),
            ],
            note: "legacy catalog DDL claims an Idempotency-Key create-only, then finalizes or takes the claim over by version match; the operator shadow import lists the markers",
        },
        Family {
            id: "control-plane-transactions",
            root: Root::Workspace,
            prefix: format!("{}/", ControlPlaneTxPaths::PREFIX),
            key_template: "transactions/{idempotency/{domain}/{hash_prefix}/{key_hash}|{domain}/{tx_id}|root/{tx_id}.manifest|handles/{handle_id}/...|catalog/{intent_id}.intent}.json",
            samples: vec![
                ControlPlaneTxPaths::idempotency(ControlPlaneTxDomain::Catalog, "tx-key"),
                ControlPlaneTxPaths::record(ControlPlaneTxDomain::Orchestration, SAMPLE_ULID),
                ControlPlaneTxPaths::root_super_manifest(SAMPLE_ULID),
                ControlPlaneTxPaths::handle_record(SAMPLE_HANDLE_ID).expect("sample handle"),
                ControlPlaneTxPaths::handle_mutation(SAMPLE_HANDLE_ID, 1).expect("sample mutation"),
                ControlPlaneTxPaths::handle_identity_authority(SAMPLE_HANDLE_ID, 1)
                    .expect("sample identity authority"),
                "transactions/catalog/tx.intent.json".to_string(),
            ],
            access: vec![always(Api, &[Read, Create, Overwrite])],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CORE_TRANSACTIONS,
                    Item::Fn("idempotency"),
                    r#""{}/idempotency/{}/{prefix}/{key_hash}.json","#,
                ),
                key(
                    CORE_TRANSACTIONS,
                    Item::Fn("record"),
                    r#"format!("{}/{}/{}.json", Self::PREFIX, domain.as_str(), tx_id)"#,
                ),
                key(
                    TIER1_WRITER,
                    Item::Fn("catalog_transaction_intent_path"),
                    r#""transactions/catalog/{}.intent.json""#,
                ),
                does(
                    Create,
                    API_TRANSACTIONS,
                    Item::Fn("claim_idempotency"),
                    "self.write_json(&path, &claim, WritePrecondition::DoesNotExist)",
                ),
                does(
                    Create,
                    API_TRANSACTIONS,
                    Item::Fn("store_prepared"),
                    ".write_json(&path, record, WritePrecondition::DoesNotExist)",
                ),
                does(
                    Overwrite,
                    API_TRANSACTIONS,
                    Item::Fn("finalize_visible"),
                    "WritePrecondition::MatchesVersion(stored.version),",
                ),
            ],
            note: "transaction claims, records, root super-manifests, durable handles and legacy catalog intents are created once, then advanced by version match",
        },
        Family {
            id: "workspace-restore-journal",
            root: Root::Workspace,
            prefix: "transactions/restores/".into(),
            key_template: "transactions/restores/{restore_id}/journal.json",
            samples: strings(["transactions/restores/restore/journal.json"]),
            access: vec![always(ControlStoreWorker, &[Read, List])],
            create: NONE,
            overwrite: NONE,
            unreached: Some(Unreached {
                reason: "workspace restore has no caller in the deployed binaries",
                confined: &[
                    ("transactions/restores/", &[WORKSPACE_RESTORE]),
                    ("WorkspaceRestoreService::new(", &[]),
                ],
            }),
            shared_prefix_group: None,
            anchors: vec![
                key(
                    WORKSPACE_RESTORE,
                    Item::Fn("restore_journal_path"),
                    r#""transactions/restores/{restore_id}/journal.json""#,
                ),
                does(
                    List,
                    WORKSPACE_RESTORE,
                    Item::Fn("deny_gc_while_restore_journal_protected"),
                    r#".list_page(storage, "transactions/restores/", cursor.as_deref(), 128)"#,
                ),
                caller(
                    CONTROL_MVP,
                    Item::Fn("plan_gc_page_bounded"),
                    "crate::workspace_restore::deny_gc_while_restore_journal_protected(",
                ),
                caller(
                    MARKING,
                    Item::Fn("capture_snapshot"),
                    "crate::workspace_restore::deny_gc_while_restore_journal_protected(",
                ),
            ],
            note: "control-store GC lists restore journals and refuses to collect while one protects the workspace",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn state_kernel_families() -> Vec<Family> {
    use Component::{Api, ControlStoreWorker};
    use Op::{Create, Delete, List, Overwrite, Read};

    vec![Family {
        id: "control-state-kernel",
        root: Root::Workspace,
        prefix: CONTROL_STATE_OBJECT_PREFIX.into(),
        key_template: "control/{v1/domains/{domain}/...|directory/v1/domains/{domain}/...|v1/projections/...}",
        samples: vec![
            ControlMvpPaths::new("catalog").current_pointer(),
            ControlMvpPaths::new("catalog").tx_object(SAMPLE_ULID),
            "control/directory/v1/domains/catalog/keys/x".to_string(),
            format!("{CATALOG_AUDIT_PROJECTION_PREFIX}dt=2026-11-29/audit.parquet"),
        ],
        access: vec![
            gated(
                Api,
                &[Read, Create, Overwrite],
                &[Gate::ControlV1, Gate::OperatorEndpoints],
            ),
            always(ControlStoreWorker, &[Read, Create, Overwrite, Delete, List]),
        ],
        create: CREATE_ONLY,
        overwrite: COMPARE_AND_SWAP,
        unreached: None,
        shared_prefix_group: None,
        anchors: vec![
            key(
                CONTROL_MVP,
                Item::Fn("base_prefix"),
                r#"format!("control/v1/domains/{}", self.domain)"#,
            ),
            key(
                DIRECTORY,
                Item::Fn("new"),
                r#""control/directory/v1/domains/{}""#,
            ),
            key(
                CATALOG_AUTHORITY,
                Item::Const("CATALOG_AUDIT_PROJECTION_PREFIX"),
                r#""control/v1/projections/catalog-audit/""#,
            ),
            does(
                Create,
                CONTROL_MVP,
                Item::Fn("put_immutable"),
                ".put(path, bytes, AuthorityWritePrecondition::DoesNotExist)",
            ),
            does(
                Overwrite,
                CONTROL_MVP,
                Item::Fn("commit_inner"),
                "AuthorityWritePrecondition::MatchesVersion,",
            ),
            does(
                Delete,
                CONTROL_MVP,
                Item::Fn("collect_gc_page_at"),
                "epoch.delete_reclaimable(&candidate.path).await?;",
            ),
            does(
                Delete,
                CATALOG_AUTHORITY,
                Item::Fn("expire_audit_partitions"),
                "self.storage.delete(path).await.map_err(|error| {",
            ),
            does(
                List,
                MARKING,
                Item::Fn("inventory"),
                ".list_page(&worker.lifecycle, prefix, cursor.as_deref(), 256)",
            ),
            does(
                List,
                CONTROL_MVP,
                Item::Fn("plan_gc_page_inner"),
                ".list_page_meta(&base_prefix, continuation, CONTROL_MVP_GC_PAGE_SIZE)",
            ),
            does(
                List,
                CONTROL_MVP,
                Item::Fn("inventory_gc_page_bounded"),
                ".list_page(",
            ),
            does(
                List,
                MAINTENANCE,
                Item::Fn("checkpoint_evidence"),
                ".list_page_meta(",
            ),
            does(
                List,
                CATALOG_AUTHORITY,
                Item::Fn("expire_audit_partitions"),
                ".list_page_meta(",
            ),
            caller(
                CONTROL_STORE_WORKER,
                Item::Fn("collect_domain"),
                "let collector = ControlMvpMaintenanceWorker::new(storage, scope)",
            ),
            caller(
                CONTROL_STORE_WORKER,
                Item::Fn("expire_catalog_audit"),
                ".expire_audit_partitions(",
            ),
        ],
        note: "the state kernel publishes immutable objects and advances its head by version match; only the control-store worker deletes (garbage collection, audit expiry) and lists (maintenance inventory, GC planning)",
    }]
}

#[allow(clippy::too_many_lines)]
fn manifest_families() -> Vec<Family> {
    use Component::{
        AntiEntropy, Api, Compactor, FlowAutomationReconciler, FlowDispatcher, FlowSweeper,
    };
    use Op::{Create, List, Overwrite, Read};
    let tier1 = [
        CatalogDomain::Catalog,
        CatalogDomain::Lineage,
        CatalogDomain::Search,
    ];

    vec![
        Family {
            id: "format-capability-marker",
            root: Root::Workspace,
            prefix: FORMAT_MARKER_PATH.into(),
            key_template: "manifests/format-capability-marker.json",
            samples: strings([FORMAT_MARKER_PATH]),
            access: vec![always(Api, &[Read]), always(Compactor, &[Read])],
            create: NONE,
            overwrite: NONE,
            unreached: Some(Unreached {
                reason: "only the offline cutover tooling publishes the ADR-045 format-capability marker; no deployed binary writes it",
                confined: &[("publish_format_marker(", &[AUTHZ_FORMATS])],
            }),
            shared_prefix_group: None,
            anchors: vec![
                key(
                    AUTHZ_FORMATS,
                    Item::Const("FORMAT_MARKER_PATH"),
                    r#""manifests/format-capability-marker.json""#,
                ),
                does(
                    Read,
                    AUTHZ_FORMATS,
                    Item::Fn("load_format_marker"),
                    ".head_raw(FORMAT_MARKER_PATH)",
                ),
                caller(
                    API_CATALOG_AUTHORITY,
                    Item::Fn("require_format_writes"),
                    "load_format_gate(&storage, FormatAccess::Write)",
                ),
                caller(
                    TIER1_COMPACTOR,
                    Item::Fn("sync_compact_catalog"),
                    "require_new_format_writes(&self.storage)",
                ),
            ],
            note: "the ADR-045 activation check reads the scope's format-capability marker on every catalog read and write path; a marker it cannot read fails closed with FORMAT_MARKER_UNREADABLE and is never treated as absent; the compactor reads it before it publishes a snapshot with owned rows",
        },
        Family {
            id: "catalog-allocation-registry",
            root: Root::AllocationRegistry,
            prefix: ALLOCATION_RECORD.into(),
            key_template: "admin/catalog-storage-allocation.json",
            samples: strings([ALLOCATION_RECORD]),
            access: vec![
                always(Component::CatalogProvisioner, &[Read, Create, Overwrite]),
                gated(Api, &[Read], &[Gate::CatalogEnrollment]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    "crates/arco-catalog/src/storage_allocation.rs",
                    Item::Const("ALLOCATION_RECORD"),
                    r#""admin/catalog-storage-allocation.json""#,
                ),
                does(
                    Create,
                    "crates/arco-catalog/src/storage_allocation.rs",
                    Item::Fn("provision_inner"),
                    "WritePrecondition::DoesNotExist",
                ),
                does(
                    Overwrite,
                    "crates/arco-catalog/src/storage_allocation.rs",
                    Item::Fn("provision_inner"),
                    "WritePrecondition::MatchesVersion(version)",
                ),
                does(
                    Overwrite,
                    "crates/arco-catalog/src/storage_allocation.rs",
                    Item::Fn("advance_authorization"),
                    "WritePrecondition::MatchesVersion(version)",
                ),
            ],
            note: "the offline provisioner reserves an allocation create-only and uses version match to mark it ready or advance its authorization generation after a restore; enrolled runtime only reads the independent record",
        },
        Family {
            id: "catalog-storage-identity",
            root: Root::Workspace,
            prefix: IDENTITY_CLAIM.into(),
            key_template: "manifests/storage-identity.json",
            samples: strings([IDENTITY_CLAIM]),
            access: vec![
                always(Component::CatalogProvisioner, &[Read, Create]),
                gated(Api, &[Read], &[Gate::CatalogEnrollment]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    "crates/arco-catalog/src/storage_allocation.rs",
                    Item::Const("IDENTITY_CLAIM"),
                    r#""manifests/storage-identity.json""#,
                ),
                does(
                    Create,
                    "crates/arco-catalog/src/storage_allocation.rs",
                    Item::Fn("provision_inner"),
                    "IDENTITY_CLAIM,",
                ),
            ],
            note: "the offline provisioner creates the claim once; runtime checks it and cannot create, replace, or delete it",
        },
        Family {
            id: "catalog-bootstrap-record",
            root: Root::Workspace,
            prefix: CatalogPaths::BOOTSTRAP.into(),
            key_template: "manifests/bootstrap.json",
            samples: strings([CatalogPaths::BOOTSTRAP]),
            access: vec![
                always(Component::CatalogProvisioner, &[Read, Create, Overwrite]),
                always(Api, &[Read, Create, Overwrite]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Const("BOOTSTRAP"),
                    r#""manifests/bootstrap.json""#,
                ),
                does(
                    Read,
                    TIER1_WRITER,
                    Item::Fn("initialize_inner"),
                    "self.storage.head_raw(CatalogPaths::BOOTSTRAP)",
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("initialize_inner"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Overwrite,
                    TIER1_WRITER,
                    Item::Fn("initialize_inner"),
                    "WritePrecondition::MatchesVersion(meta.version)",
                ),
                caller(
                    CATALOG_AUTHORITY,
                    Item::Fn("legacy"),
                    "writer.initialize().await?;",
                ),
            ],
            note: "the legacy writer conditionally creates a provisioning record, completes it by version match, and validates initialized state without rewriting the record; validated legacy catalogs register completion with create-if-absent",
        },
        Family {
            id: "catalog-root-manifest",
            root: Root::Workspace,
            prefix: CatalogPaths::ROOT_MANIFEST.into(),
            key_template: "manifests/root.manifest.json",
            samples: strings([CatalogPaths::ROOT_MANIFEST]),
            access: vec![
                always(Component::CatalogProvisioner, &[Read, Create, Overwrite]),
                always(Api, &[Read, Create, Overwrite]),
                always(Compactor, &[Read]),
                always(AntiEntropy, &[Read]),
            ],
            create: UNCONDITIONAL,
            overwrite: UNCONDITIONAL,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Const("ROOT_MANIFEST"),
                    r#""manifests/root.manifest.json""#,
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("bootstrap_manifests"),
                    "WritePrecondition::None,",
                ),
                does(
                    Overwrite,
                    TIER1_WRITER,
                    Item::Fn("bootstrap_manifests"),
                    "WritePrecondition::None,",
                ),
                does(
                    Read,
                    ANTI_ENTROPY,
                    Item::Fn("read_root_manifest"),
                    ".get_raw(CatalogPaths::ROOT_MANIFEST)",
                ),
            ],
            note: "provisioning and validated legacy migration publish the root manifest without a precondition under the domain lock; initialized catalogs validate it without rewriting it",
        },
        Family {
            id: "catalog-domain-pointers",
            root: Root::Workspace,
            prefix: "manifests/".into(),
            key_template: "manifests/{domain}.pointer.json",
            samples: tier1
                .into_iter()
                .map(CatalogPaths::domain_manifest_pointer)
                .collect(),
            access: vec![
                always(Component::CatalogProvisioner, &[Read, Create, Overwrite])
                    .except(&[FORMAT_MARKER_PATH, IDENTITY_CLAIM]),
                always(Api, &[Read, Create, Overwrite])
                    .except(&[FORMAT_MARKER_PATH, IDENTITY_CLAIM]),
                always(Compactor, &[Read, Create, Overwrite])
                    .except(&[FORMAT_MARKER_PATH, IDENTITY_CLAIM]),
                always(AntiEntropy, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: Some("workspace-manifests"),
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("domain_manifest_pointer"),
                    r#"format!("manifests/{}.pointer.json", domain.as_str())"#,
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("bootstrap_tier1_manifest"),
                    "let pointer_path = CatalogPaths::domain_manifest_pointer(domain);",
                ),
                does(
                    Create,
                    CORE_PUBLISH,
                    Item::Fn("publish_snapshot_pointer_transaction"),
                    ".map_or(WritePrecondition::DoesNotExist, |v| {",
                ),
                does(
                    Overwrite,
                    CORE_PUBLISH,
                    Item::Fn("publish_snapshot_pointer_transaction"),
                    "WritePrecondition::MatchesVersion(v.to_string())",
                ),
                does(
                    Create,
                    CORE_PUBLISH,
                    Item::Fn("publish"),
                    "None => self.storage.create_if_absent(key, data).await?,",
                ),
                does(
                    Overwrite,
                    CORE_PUBLISH,
                    Item::Fn("publish"),
                    "Some(version) => self.storage.cas(key, data, version).await?,",
                ),
                caller(
                    TIER1_WRITER,
                    Item::Fn("repair_legacy_catalog_manifest_history"),
                    "match publish_snapshot_pointer_transaction(",
                ),
                caller(
                    TIER1_COMPACTOR,
                    Item::Fn("sync_compact_catalog"),
                    "&ManifestKey::domain_pointer(CatalogDomain::Catalog),",
                ),
                does(
                    Read,
                    ANTI_ENTROPY,
                    Item::Fn("resolve_tier1_manifest_path"),
                    "let pointer_bytes = self.storage.get_raw(&pointer_path).await.map_err(|e| {",
                ),
            ],
            note: "the legacy writer creates missing pointers and repairs the catalog pointer's history; each Tier-1 compaction publishes its pointer by version match",
        },
        Family {
            id: "catalog-executions-manifest",
            root: Root::Workspace,
            prefix: CatalogPaths::domain_manifest(CatalogDomain::Executions),
            key_template: "manifests/executions.manifest.json",
            samples: vec![CatalogPaths::domain_manifest(CatalogDomain::Executions)],
            access: vec![
                always(Component::CatalogProvisioner, &[Read, Create]),
                always(Api, &[Read, Create]),
                always(Compactor, &[Read, Overwrite]),
                always(AntiEntropy, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("domain_manifest"),
                    r#"format!("manifests/{}.manifest.json", domain.as_str())"#,
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("bootstrap_manifests"),
                    "self.ensure_json_exists(&root.executions_manifest_path, &ExecutionsManifest::new())",
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("ensure_json_exists"),
                    ".put_raw(path, bytes, WritePrecondition::DoesNotExist)",
                ),
                does(
                    Overwrite,
                    CATALOG_COMPACTOR,
                    Item::Fn("publish_manifest"),
                    "WritePrecondition::MatchesVersion(current_version.to_string()),",
                ),
            ],
            note: "the legacy writer creates the executions manifest during provisioning and validates it when reopening initialized state; the executions compactor advances it by version match",
        },
        Family {
            id: "catalog-manifest-snapshots",
            root: Root::Workspace,
            prefix: "manifests/".into(),
            key_template: "manifests/{domain}/{manifest_id}.json",
            samples: tier1
                .into_iter()
                .map(|domain| {
                    CatalogPaths::domain_manifest_snapshot(domain, "00000000000000000001")
                })
                .collect(),
            access: vec![
                always(Component::CatalogProvisioner, &[Read, Create])
                    .except(&[FORMAT_MARKER_PATH, IDENTITY_CLAIM]),
                always(Api, &[Read, Create]).except(&[FORMAT_MARKER_PATH, IDENTITY_CLAIM]),
                always(Compactor, &[Read, Create]).except(&[FORMAT_MARKER_PATH, IDENTITY_CLAIM]),
                always(AntiEntropy, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: Some("workspace-manifests"),
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("domain_manifest_snapshot"),
                    r#"format!("manifests/{}/{}.json", domain.as_str(), manifest_id)"#,
                ),
                does(
                    Create,
                    TIER1_WRITER,
                    Item::Fn("bootstrap_tier1_manifest"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Create,
                    TIER1_COMPACTOR,
                    Item::Fn("sync_compact_lineage"),
                    "arco_core::WritePrecondition::DoesNotExist,",
                ),
                does(
                    Read,
                    ANTI_ENTROPY,
                    Item::Fn("read_tier1_manifest"),
                    "let data = self.storage.get_raw(&resolved_path).await.map_err(|e| {",
                ),
            ],
            note: "immutable domain manifests: the legacy writer creates bootstrap snapshots and every Tier-1 compaction creates one",
        },
        Family {
            id: "orchestration-deploy-manifests",
            root: Root::Workspace,
            prefix: ApiPaths::MANIFEST_PREFIX.into(),
            key_template: "manifests/{manifest_id}.json",
            samples: vec![ApiPaths::manifest_path(SAMPLE_ULID)],
            access: vec![
                always(Api, &[Read, Create, List]).except(&[FORMAT_MARKER_PATH, IDENTITY_CLAIM]),
                always(FlowAutomationReconciler, &[Read]),
                always(FlowDispatcher, &[Read]),
                always(FlowSweeper, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: Some("workspace-manifests"),
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("manifest_path"),
                    r#"format!("{}{manifest_id}.json", Self::MANIFEST_PREFIX)"#,
                ),
                does(
                    Create,
                    MANIFEST_ROUTES,
                    Item::Fn("deploy_manifest"),
                    "let path = manifest_path(&manifest_id);",
                ),
                does(
                    List,
                    MANIFEST_ROUTES,
                    Item::Fn("list_manifests"),
                    ".list_meta(prefix)",
                ),
                does(
                    List,
                    ORCHESTRATION_ROUTES,
                    Item::Fn("load_latest_manifest"),
                    ".list_meta(MANIFEST_PREFIX)",
                ),
                does(
                    Read,
                    ACCEPTED_PLAN,
                    Item::Fn("decode_accepted_run_plan"),
                    "ApiPaths::manifest_path(&manifest.manifest_id)",
                ),
                does(
                    Read,
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("load_backfill_manifest"),
                    "ApiPaths::manifest_path(&manifest.manifest_id)",
                ),
            ],
            note: "deploy_manifest creates each manifest once; the manifests route and the latest-manifest fallback list every key under manifests/; dispatch and sweep read an accepted run's frozen manifest",
        },
        Family {
            id: "orchestration-deploy-idempotency",
            root: Root::Workspace,
            prefix: ApiPaths::MANIFEST_IDEMPOTENCY_PREFIX.into(),
            key_template: "manifests/idempotency/{encoded_key}.json",
            samples: vec![ApiPaths::manifest_idempotency_path("deploy-key")],
            access: vec![always(Api, &[Read, Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("manifest_idempotency_path"),
                    r#"format!("{}{encoded}.json", Self::MANIFEST_IDEMPOTENCY_PREFIX)"#,
                ),
                does(
                    Create,
                    MANIFEST_ROUTES,
                    Item::Fn("deploy_manifest"),
                    "let record_path = manifest_idempotency_path(&key);",
                ),
                does(
                    Read,
                    MANIFEST_ROUTES,
                    Item::Fn("load_idempotency_record"),
                    "let path = manifest_idempotency_path(idempotency_key);",
                ),
            ],
            note: "deploy_manifest records the Idempotency-Key create-only",
        },
        Family {
            id: "orchestration-deploy-manifest-index",
            root: Root::Workspace,
            prefix: ApiPaths::MANIFEST_LATEST_INDEX_PATH.into(),
            key_template: "manifests/_index.json",
            samples: strings([ApiPaths::MANIFEST_LATEST_INDEX_PATH]),
            access: vec![
                always(Api, &[Read, Create, Overwrite]),
                always(FlowAutomationReconciler, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Const("MANIFEST_LATEST_INDEX_PATH"),
                    r#""manifests/_index.json""#,
                ),
                does(
                    Create,
                    MANIFEST_ROUTES,
                    Item::Fn("decide_manifest_index"),
                    "WritePrecondition::DoesNotExist",
                ),
                does(
                    Overwrite,
                    MANIFEST_ROUTES,
                    Item::Fn("decide_manifest_index"),
                    "WritePrecondition::MatchesVersion(",
                ),
                does(
                    Read,
                    MANIFEST_ROUTES,
                    Item::Fn("decide_manifest_index"),
                    ".get_raw(MANIFEST_LATEST_INDEX_PATH)",
                ),
                does(
                    Read,
                    ORCHESTRATION_ROUTES,
                    Item::Fn("load_latest_manifest"),
                    "storage.get_raw(MANIFEST_LATEST_INDEX_PATH)",
                ),
                does(
                    Read,
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("load_deployed_manifest"),
                    "ApiPaths::manifest_latest_index_path()",
                ),
            ],
            note: "a deploy creates the latest-manifest index if absent or replaces it by version match; a deploy with an Idempotency-Key replaces only the version it started from and creates the index only if there was none then, and a deploy without one matches what it read under the orchestration compaction lock",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn delta_families() -> Vec<Family> {
    use Component::{Api, FlowSweeper, FlowWorker};
    use Op::{Create, List, Overwrite, Read};
    let delta = sample_delta_paths();
    let registered =
        DeltaPaths::new(delta.table_id(), "warehouse/sales/orders").expect("sample table location");

    vec![
        Family {
            id: "delta-coordinator-state",
            root: Root::Workspace,
            prefix: "delta/coordinator/".into(),
            key_template: "delta/coordinator/{table_id}.json",
            samples: vec![delta.coordinator_state()],
            access: vec![always(Api, &[Read, Create, Overwrite])],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("coordinator_state"),
                    r#"format!("delta/coordinator/{}.json", self.table_id)"#,
                ),
                does(
                    Create,
                    DELTA_COORDINATOR,
                    Item::Fn("store_state"),
                    "let precondition = expected_version.map_or(WritePrecondition::DoesNotExist, |v| {",
                ),
                does(
                    Overwrite,
                    DELTA_COORDINATOR,
                    Item::Fn("store_state"),
                    "WritePrecondition::MatchesVersion(v.to_string())",
                ),
                does(
                    Read,
                    DELTA_COORDINATOR,
                    Item::Fn("load_state"),
                    "let path = self.paths.coordinator_state();",
                ),
            ],
            note: "staging binds the coordinator state create-only; reserve, finalize and the operator root migration advance it by version match",
        },
        Family {
            id: "delta-staging",
            root: Root::Workspace,
            prefix: "delta/staging/".into(),
            key_template: "delta/staging/{table_id}/{stage_id}.json",
            samples: vec![delta.staging_payload(SAMPLE_ULID)],
            access: vec![always(Api, &[Read, Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("staging_payload"),
                    r#"format!("delta/staging/{}/{}.json", self.table_id, ulid)"#,
                ),
                does(
                    Create,
                    DELTA_COORDINATOR,
                    Item::Fn("stage_commit_payload"),
                    ".put_raw(&staged_path, payload, WritePrecondition::DoesNotExist)",
                ),
            ],
            note: "native Delta commits stage payloads create-only",
        },
        Family {
            id: "delta-owner-batch-staging",
            root: Root::Workspace,
            prefix: "delta/staging/owner-batches/".into(),
            key_template: "delta/staging/owner-batches/{table_id}/{batch_id}.json",
            samples: vec![format!(
                "delta/staging/owner-batches/{SAMPLE_TABLE_ID}/0190f5d4-6a2b-7c3d-8e4f-0123456789ac.json"
            )],
            access: vec![gated(Api, &[Read, Create], &[Gate::EventStreams])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    DELTA_OWNER_APPEND,
                    Item::Fn("owner_batch_staged_path"),
                    r#""delta/staging/owner-batches/{}/{key}.json","#,
                ),
                does(
                    Create,
                    DELTA_OWNER_APPEND,
                    Item::Fn("commit_owner_appends"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Read,
                    DELTA_COORDINATOR,
                    Item::Fn("read_staged_payload"),
                    "self.storage.get_raw(staged_path)",
                ),
            ],
            note: "the API stages Event Stream batches create-only and reads the exact staged log while recovering a reservation",
        },
        Family {
            id: "delta-idempotency-markers",
            root: Root::Workspace,
            prefix: "delta/idempotency/".into(),
            key_template: "delta/idempotency/{table_id}/{hash_prefix}/{key_hash}.json",
            samples: vec![delta.idempotency_marker("commit-key")],
            access: vec![always(Api, &[Read, Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("idempotency_marker_from_hash"),
                    r#""delta/idempotency/{}/{prefix}/{key_hash}.json","#,
                ),
                does(
                    Create,
                    DELTA_COORDINATOR,
                    Item::Fn("put_idempotency_record"),
                    ".put_raw(&path, Bytes::from(json), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Read,
                    DELTA_COORDINATOR,
                    Item::Fn("read_idempotency_record"),
                    "let path = self.paths.idempotency_marker(key);",
                ),
            ],
            note: "native Delta commits record their Idempotency-Key create-only",
        },
        Family {
            id: "delta-table-logs",
            root: Root::Table,
            prefix: "_delta_log/".into(),
            key_template: "_delta_log/{version:020}.json",
            samples: vec![
                table_relative(
                    &delta,
                    &delta.delta_log_json(0).expect("sample log version"),
                ),
                table_relative(
                    &registered,
                    &registered.delta_log_json(0).expect("sample log version"),
                ),
            ],
            access: vec![always(Api, &[Read, Create, List])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("delta_log_prefix"),
                    r#"format!("{}/_delta_log/", self.table_root)"#,
                ),
                key(
                    FLOW_PATHS,
                    Item::Fn("delta_log_json"),
                    r#"Ok(format!("{}{version:020}.json", self.delta_log_prefix()))"#,
                ),
                does(
                    Create,
                    DELTA_COORDINATOR,
                    Item::Fn("commit"),
                    "let delta_log_path = self.paths.delta_log_json(reserved.version)?;",
                ),
                does(
                    Create,
                    DELTA_COORDINATOR,
                    Item::Fn("recover_inflight"),
                    "let delta_log_path = self.paths.delta_log_json(inflight.version)?;",
                ),
                does(
                    Read,
                    DELTA_COORDINATOR,
                    Item::Fn("validate_state_root"),
                    "if self.log_storage.head_raw(&path).await?.is_none() {",
                ),
                does(
                    List,
                    DELTA_COORDINATOR,
                    Item::Fn("validate_state_root"),
                    ".list_page_meta(&legacy.delta_log_prefix(), None, 1)",
                ),
                does(
                    Read,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("next_log_slot_occupied"),
                    "self.log_storage.head_raw(&next).await?.is_some()",
                ),
                does(
                    Read,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("next_log_slot_occupied"),
                    "self.log_storage.head_raw(&checkpoint).await?.is_some()",
                ),
                does(
                    List,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("next_log_slot_occupied"),
                    ".list_page_meta(&self.paths.delta_log_prefix(), None, 1)",
                ),
                does(
                    List,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("log_versions"),
                    ".list_page_meta(&prefix, cursor.as_deref(), LOG_PAGE)",
                ),
                does(
                    List,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("require_empty_history"),
                    ".list_page_meta(&paths.delta_log_prefix(), None, 1)",
                ),
                does(
                    Create,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("relocate_log"),
                    ".put_raw(&path, bytes.clone(), WritePrecondition::DoesNotExist)",
                ),
                does(
                    List,
                    UC_DELTA_COMMITS,
                    Item::Fn("preview_finalized_version"),
                    ".list_page_meta(&target.paths.delta_log_prefix(), None, 1)",
                ),
            ],
            note: "coordinated commits create each log version create-only; before it binds a coordinator state without committed history to a registered location, the coordinator lists that location's log, and otherwise it reads the next log version by exact key, and also the `_last_checkpoint` pointer of a default location without committed history; it lists the default location when it adopts a coordinator state that predates root binding; the operator root migration lists the registered and default locations' logs page by page and copies versions that exist only at the default location create-only; and the Unity Catalog preview lists a table's log",
        },
        Family {
            id: "table-data-files",
            root: Root::Table,
            prefix: String::new(),
            key_template: "{data_file}",
            samples: strings(["part-00000-0190f5d4.parquet"]),
            access: vec![gated(
                Api,
                &[Read, Create],
                &[Gate::EventStreams, Gate::Usage],
            )],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    UC_EVENT_STREAM_ROUTES,
                    Item::Fn("prepare_event"),
                    r#"let path = format!("{}/{filename}", paths.table_root());"#,
                ),
                does(
                    Create,
                    UC_EVENT_STREAM_ROUTES,
                    Item::Fn("prepare_event"),
                    ".put_raw(&path, data.clone(), WritePrecondition::DoesNotExist)",
                ),
                caller(
                    UC_USAGE,
                    Item::Fn("stage_replacement"),
                    r#"&format!("{}/{}", paths.table_root(), entry.file()),"#,
                ),
                does(
                    Create,
                    UC_USAGE,
                    Item::Fn("write_once"),
                    ".put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)",
                ),
            ],
            note: "event-stream and usage ingest write Parquet data files directly under the bound table's location, create-only",
        },
        Family {
            id: "flow-worker-smoke-data",
            root: Root::Workspace,
            prefix: "warehouse/pipeline_smoke/".into(),
            key_template: "warehouse/pipeline_smoke/{run_id}/{task_key}/part-00000-{suffix}.parquet",
            samples: strings(["warehouse/pipeline_smoke/run/extract/part-00000-run.parquet"]),
            access: vec![always(FlowWorker, &[Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_WORKER,
                    Item::Fn("smoke_table_location"),
                    r#""warehouse/pipeline_smoke/{}/{}","#,
                ),
                does(
                    Create,
                    FLOW_WORKER,
                    Item::Fn("materialize_delta_table"),
                    "WritePrecondition::DoesNotExist,",
                ),
            ],
            note: "the reference worker writes its smoke table's data file create-only; the API commits the table's log",
        },
        Family {
            id: "flow-task-outputs",
            root: Root::Workspace,
            prefix: "outputs/".into(),
            key_template: "outputs/{run_id}/{task_key}/attempt-{attempt}-{attempt_id}/part-00000.parquet",
            samples: strings(["outputs/run/analytics.daily/attempt-1-att_1/part-00000.parquet"]),
            access: vec![always(Api, &[Read, Create]), always(FlowSweeper, &[Read])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_OUTPUT_UPLOAD,
                    Item::Fn("task_output_path"),
                    r#""outputs/{run}/{task}/attempt-{attempt}-{attempt_id}/part-00000.parquet""#,
                ),
                does(
                    Create,
                    FLOW_OUTPUT_UPLOAD,
                    Item::Fn("store"),
                    ".put_raw(path, body, WritePrecondition::DoesNotExist)",
                ),
                does(
                    Read,
                    FLOW_OUTPUT_UPLOAD,
                    Item::Fn("stored_output_matches"),
                    ".get_range_with_ownership(path, offset..end)",
                ),
                does(
                    Read,
                    FLOW_INPUT_READ,
                    Item::Fn("read"),
                    ".get_range_with_ownership(path, offset..end)",
                ),
                caller(
                    FLOW_SWEEPER_SERVICE,
                    Item::Fn("retry_pending_publications"),
                    "ScopedStoragePublicationVerifier::new(state.storage.clone())",
                ),
            ],
            note: "the task output upload route writes one attempt's Parquet output create-only at a key it derives from the task token's attempt scope, and reads an existing object back to answer an identical re-upload; the task input read route reads a verified output back, checked against its descriptor, for a downstream task in the same run. The sweeper reads the winning attempt's output to retry a pending verification",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn orchestration_families() -> Vec<Family> {
    use Component::{
        Api, FlowAutomationReconciler, FlowCompactor, FlowDispatcher, FlowSweeper, FlowTimerIngest,
    };
    use Op::{Create, Delete, List, Overwrite, Read};
    const LOCAL_FLOW: &[Gate] = &[Gate::FlowLocalCompaction];
    const LOCAL_API: &[Gate] = &[Gate::ApiLocalOrchestrationCompaction];

    vec![
        Family {
            id: "orchestration-run-key-reservations",
            root: Root::Workspace,
            prefix: "run_keys/".into(),
            key_template: "run_keys/{hex_run_key}.json",
            samples: strings(["run_keys/72756e2d6b6579.json"]),
            access: vec![always(Api, &[Read, Create, Overwrite])],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    RUN_KEY,
                    Item::Fn("reservation_path"),
                    r#"format!("run_keys/{hex_encoded}.json")"#,
                ),
                does(
                    Create,
                    RUN_KEY,
                    Item::Fn("reserve_run_key"),
                    ".put_raw(&path, Bytes::from(json), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Overwrite,
                    ORCHESTRATION_ROUTES,
                    Item::Fn("backfill_run_key"),
                    "WritePrecondition::MatchesVersion(meta.version),",
                ),
                does(
                    Read,
                    RUN_KEY,
                    Item::Fn("get_reservation"),
                    "let path = reservation_path(run_key);",
                ),
            ],
            note: "run-key reservations are created once; the fingerprint backfill updates them by version match",
        },
        Family {
            id: "orchestration-backfill-idempotency",
            root: Root::Workspace,
            prefix: ApiPaths::BACKFILL_IDEMPOTENCY_PREFIX.into(),
            key_template: "orchestration/backfills/idempotency/{encoded_key}.json",
            samples: vec![ApiPaths::backfill_idempotency_path("backfill-key")],
            access: vec![always(Api, &[Read, Create, Overwrite])],
            create: CREATE_ONLY,
            overwrite: &[Cond::IfMatch, Cond::Unconditional],
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("backfill_idempotency_path"),
                    r#"format!("{}{encoded}.json", Self::BACKFILL_IDEMPOTENCY_PREFIX)"#,
                ),
                does(
                    Create,
                    ORCHESTRATION_ROUTES,
                    Item::Fn("store_backfill_idempotency_record"),
                    "write_backfill_idempotency_record(storage, record, WritePrecondition::DoesNotExist).await?;",
                ),
                does(
                    Overwrite,
                    ORCHESTRATION_ROUTES,
                    Item::Fn("finalize_backfill_idempotency_record"),
                    "let precondition = expected_version.map_or(WritePrecondition::None, |version| {",
                ),
                caller(
                    ORCHESTRATION_ROUTES,
                    Item::Fn("write_backfill_idempotency_record"),
                    "let record_path = backfill_idempotency_path(&record.idempotency_key);",
                ),
            ],
            note: "create_backfill claims the key create-only and finalizes it by version match, or without a precondition when it holds no version",
        },
        Family {
            id: "orchestration-accepted-plans",
            root: Root::Workspace,
            prefix: "accepted_plans/".into(),
            key_template: "accepted_plans/{plan_id}.json",
            samples: strings(["accepted_plans/plan_01.json"]),
            access: vec![
                always(Api, &[Read, Create]),
                always(FlowAutomationReconciler, &[Read, Create]),
                always(FlowDispatcher, &[Read]),
                always(FlowSweeper, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    ACCEPTED_PLAN,
                    Item::Fn("plan_path"),
                    r#""accepted_plans/{plan_id}.json""#,
                ),
                does(
                    Create,
                    ACCEPTED_PLAN,
                    Item::Fn("persist"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Read,
                    ACCEPTED_PLAN,
                    Item::Fn("persist"),
                    "if storage.get_raw(&path).await?.as_ref() != bytes.as_slice() {",
                ),
                does(
                    Read,
                    ACCEPTED_PLAN,
                    Item::Fn("load_accepted_run_plan"),
                    "let bytes = read_metadata(storage, &plan_path(plan_id)?).await?;",
                ),
            ],
            note: "manual and automation runs freeze plans create-only; dispatch and sweep load them",
        },
        Family {
            id: "orchestration-backfill-manifests",
            root: Root::Workspace,
            prefix: "backfill_planning/".into(),
            key_template: "backfill_planning/{backfill_id}.json",
            samples: strings(["backfill_planning/bf_01.json"]),
            access: vec![
                always(Api, &[Read, Create]),
                always(FlowAutomationReconciler, &[Read]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("backfill_manifest_path"),
                    r#""backfill_planning/{backfill_id}.json""#,
                ),
                does(
                    Create,
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("pin_backfill_manifest"),
                    "WritePrecondition::DoesNotExist",
                ),
                does(
                    Read,
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("load_backfill_manifest"),
                    "read_metadata_if_present(storage, &path)",
                ),
            ],
            note: "backfill admission pins the manifest defining range partitions; the reconciler reads the reference",
        },
        Family {
            id: "orchestration-automation-rejections",
            root: Root::Workspace,
            prefix: "automation_rejections/".into(),
            key_template: "automation_rejections/{request_digest}.json",
            samples: strings(["automation_rejections/abcd.json"]),
            access: vec![always(FlowAutomationReconciler, &[Read, Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("freeze_rejection"),
                    r#""automation_rejections/{digest}.json""#,
                ),
                does(
                    Create,
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("freeze_rejection"),
                    "WritePrecondition::DoesNotExist",
                ),
                does(
                    Read,
                    FLOW_INTERIM_PLANNING,
                    Item::Fn("freeze_rejection"),
                    "read_metadata(storage, &path)",
                ),
            ],
            note: "automation reserves a stable event identity for each rejected request or legacy backfill",
        },
        Family {
            id: "orchestration-task-logs",
            root: Root::Workspace,
            prefix: "logs/".into(),
            key_template: "logs/{run_id}/{task_key}/attempt-{attempt}.log",
            samples: strings(["logs/run-1/extract/attempt-1.log"]),
            access: vec![always(Api, &[Read, Create, List])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    ORCHESTRATION_ROUTES,
                    Item::Fn("prepare_run_log"),
                    r#""logs/{run_id}/{task_key}/attempt-{attempt}.log""#,
                ),
                does(
                    Create,
                    "crates/arco-api/src/routes/tasks.rs",
                    Item::Fn("upload_task_logs"),
                    ".put_raw(&response.path, body, WritePrecondition::DoesNotExist)",
                ),
                does(
                    List,
                    ORCHESTRATION_ROUTES,
                    Item::Fn("read_run_log_page"),
                    ".list_page_meta(prefix, start_after, limit)",
                ),
            ],
            note: "only the active attempt's task-token callback stores logs, create-only; log reads page through a run's logs by listing",
        },
        Family {
            id: "orchestration-state-artifacts",
            root: Root::Workspace,
            prefix: format!("{}/", FlowPaths::ORCHESTRATION_STATE_PREFIX),
            key_template: "state/orchestration/{l0/{delta_id}|base/{snapshot_id}}/{table}.parquet, state/orchestration/manifests/{revision}.json",
            samples: vec![
                format!(
                    "{}/runs.parquet",
                    FlowPaths::orchestration_l0_dir(SAMPLE_ULID)
                ),
                format!(
                    "{}/runs.parquet",
                    FlowPaths::orchestration_base_snapshot_dir(SAMPLE_ULID)
                ),
                "state/orchestration/manifests/00000000000000000001.json".to_string(),
            ],
            access: vec![
                always(FlowCompactor, &[Read, Create, List]),
                gated(FlowCompactor, &[Delete], &[Gate::OrchestrationRepair]),
                always(Api, &[Read]),
                gated(Api, &[Create], LOCAL_API),
                always(FlowDispatcher, &[Read]),
                gated(FlowDispatcher, &[Create], LOCAL_FLOW),
                always(FlowSweeper, &[Read]),
                gated(FlowSweeper, &[Create], LOCAL_FLOW),
                always(FlowAutomationReconciler, &[Read]),
                gated(FlowAutomationReconciler, &[Create], LOCAL_FLOW),
                gated(FlowTimerIngest, &[Read, Create], LOCAL_FLOW),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("orchestration_l0_dir"),
                    r#"format!("{}/l0/{delta_id}", Self::ORCHESTRATION_STATE_PREFIX)"#,
                ),
                key(
                    FLOW_PATHS,
                    Item::Fn("orchestration_base_snapshot_dir"),
                    r#"format!("{}/base/{snapshot_id}", Self::ORCHESTRATION_STATE_PREFIX)"#,
                ),
                key(
                    FLOW_CRATE_PATHS,
                    Item::Const("ORCHESTRATION_MANIFEST_SNAPSHOT_PREFIX"),
                    r#""state/orchestration/manifests""#,
                ),
                does(
                    Read,
                    FLOW_COMPACTOR_SERVICE,
                    Item::Fn("compact_events_internal"),
                    ".head_raw(&orchestration_manifest_snapshot_path(&id))",
                ),
                does(
                    Create,
                    FLOW_COMPACTOR_SERVICE,
                    Item::Fn("write_parquet_file"),
                    ".put_raw(path, bytes, WritePrecondition::DoesNotExist)",
                ),
                does(
                    List,
                    FLOW_RECONCILER,
                    Item::Fn("list_paths"),
                    "let metas = self.storage.list_meta(&scoped_prefix).await?;",
                ),
                does(
                    List,
                    FLOW_RECONCILER,
                    Item::Fn("list_top_level_dirs"),
                    "let metas = self.storage.list_meta(prefix).await?;",
                ),
                caller(
                    FLOW_RECONCILER,
                    Item::Fn("check"),
                    "let manifest_paths = self.list_paths(ORCHESTRATION_MANIFEST_PREFIX).await?;",
                ),
                caller(
                    FLOW_RECONCILER,
                    Item::Fn("repair_with_scope"),
                    "let manifest_paths = self.list_paths(ORCHESTRATION_MANIFEST_PREFIX).await?;",
                ),
                does(
                    Delete,
                    FLOW_RECONCILER,
                    Item::Fn("repair_with_scope"),
                    "self.storage.delete(manifest_path).await?;",
                ),
                does(
                    Delete,
                    FLOW_RECONCILER,
                    Item::Fn("delete_prefix"),
                    "self.storage.delete(&path).await?;",
                ),
            ],
            note: "the flow compactor writes immutable L0, base and manifest objects create-only and lists them for on-demand checks or opt-in periodic repair checks; any controller or API without a remote compactor URL compacts in-process and writes them itself",
        },
        Family {
            id: "orchestration-manifest-pointer",
            root: Root::Workspace,
            prefix: "state/orchestration/manifest.pointer.json".into(),
            key_template: "state/orchestration/manifest.pointer.json",
            samples: strings(["state/orchestration/manifest.pointer.json"]),
            access: vec![
                always(FlowCompactor, &[Read, Create, Overwrite]),
                always(Api, &[Read]),
                gated(Api, &[Overwrite], LOCAL_API),
                always(FlowDispatcher, &[Read]),
                gated(FlowDispatcher, &[Overwrite], LOCAL_FLOW),
                always(FlowSweeper, &[Read]),
                gated(FlowSweeper, &[Overwrite], LOCAL_FLOW),
                always(FlowAutomationReconciler, &[Read]),
                gated(FlowAutomationReconciler, &[Overwrite], LOCAL_FLOW),
                gated(FlowTimerIngest, &[Read, Overwrite], LOCAL_FLOW),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_CRATE_PATHS,
                    Item::Const("ORCHESTRATION_MANIFEST_POINTER_PATH"),
                    r#""state/orchestration/manifest.pointer.json""#,
                ),
                caller(
                    FLOW_COMPACTOR_SERVICE,
                    Item::Fn("publish_manifest"),
                    "match publish_snapshot_pointer_transaction(",
                ),
                does(
                    Create,
                    FLOW_BOOTSTRAP,
                    Item::Fn("provision_workspace"),
                    "WritePrecondition::DoesNotExist",
                ),
                does(
                    Overwrite,
                    CORE_PUBLISH,
                    Item::Fn("publish_snapshot_pointer_transaction"),
                    "WritePrecondition::MatchesVersion(v.to_string())",
                ),
            ],
            note: "provisioning and exact fenced restore can create a pointer; live publishers must replace an existing pointer by version match",
        },
        Family {
            id: "orchestration-bootstrap-reservation",
            root: Root::Workspace,
            prefix: "state/orchestration/bootstrap-reservation.v1".into(),
            key_template: "state/orchestration/bootstrap-reservation.v1",
            samples: strings(["state/orchestration/bootstrap-reservation.v1"]),
            access: vec![always(FlowCompactor, &[Read, Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_BOOTSTRAP,
                    Item::Const("RESERVATION"),
                    r#""state/orchestration/bootstrap-reservation.v1""#,
                ),
                does(
                    Read,
                    FLOW_BOOTSTRAP,
                    Item::Fn("reserve_for_restore"),
                    "storage.get_raw(RESERVATION).await?",
                ),
                does(
                    Create,
                    FLOW_BOOTSTRAP,
                    Item::Fn("reserve"),
                    "WritePrecondition::DoesNotExist",
                ),
            ],
            note: "permanent create-only allocation record for operator provisioning and exact restore",
        },
        Family {
            id: "orchestration-retained-cuts",
            root: Root::Workspace,
            prefix: "state/orchestration/recovery-cuts/".into(),
            key_template: "state/orchestration/recovery-cuts/{sealed-cut}.json",
            samples: strings(["state/orchestration/recovery-cuts/cut-01.json"]),
            access: vec![always(FlowCompactor, &[Read])],
            create: NONE,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_COMPACTOR_MAIN,
                    Item::Const("RETAINED_CUT_PREFIX"),
                    r#""state/orchestration/recovery-cuts/""#,
                ),
                does(
                    Read,
                    FLOW_COMPACTOR_MAIN,
                    Item::Fn("restore_handler"),
                    ".get_raw(&request.retained_cut_path)",
                ),
            ],
            note: "an operator uploads a previously exported sealed cut in an independent recovery domain; the compactor only reads it after the request pins its trusted digest",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn retention_families() -> Vec<Family> {
    use Component::{Compactor, ControlStoreWorker};
    use Op::{Create, Delete, List, Overwrite, Read};
    const RECORD_OWNERS: &[&str] = &[
        WORKSPACE_SNAPSHOT,
        "crates/arco-catalog/src/workspace_snapshot_service.rs",
        GC_REACHABILITY,
        GC_COLLECTOR,
    ];

    vec![
        Family {
            id: "retention-mutation-epoch",
            root: Root::Workspace,
            prefix: RETENTION_MUTATION_EPOCH_PATH.into(),
            key_template: "retention/coordination/mutation-epoch.json",
            samples: strings([RETENTION_MUTATION_EPOCH_PATH]),
            access: vec![
                always(ControlStoreWorker, &[Read, Create, Overwrite]),
                gated(
                    Compactor,
                    &[Read, Create, Overwrite],
                    &[Gate::CatalogRepair],
                ),
            ],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    RETENTION_COORDINATION,
                    Item::Const("RETENTION_MUTATION_EPOCH_PATH"),
                    r#""retention/coordination/mutation-epoch.json""#,
                ),
                does(
                    Create,
                    RETENTION_COORDINATION,
                    Item::Fn("claim_inner"),
                    "None => (1, WritePrecondition::DoesNotExist),",
                ),
                does(
                    Overwrite,
                    RETENTION_COORDINATION,
                    Item::Fn("claim_inner"),
                    "(epoch, WritePrecondition::MatchesVersion(observed_version))",
                ),
                does(
                    Overwrite,
                    RETENTION_COORDINATION,
                    Item::Fn("settle"),
                    "WritePrecondition::MatchesVersion(self.claimed_version.clone()),",
                ),
                caller(
                    CONTROL_MVP,
                    Item::Fn("collect_gc_page_at"),
                    "let mut epoch = match RetentionMutationEpoch::claim(",
                ),
                caller(
                    MAINTENANCE,
                    Item::Fn("activate"),
                    "let mut epoch = match RetentionMutationEpoch::claim_maintenance_root(",
                ),
                caller(
                    CATALOG_RECONCILER,
                    Item::Fn("repair_with_scope"),
                    "let mut epoch = match RetentionMutationEpoch::claim(",
                ),
                does(
                    Read,
                    CONTROL_STORE_WORKER,
                    Item::Fn("read_epoch_record"),
                    "let bytes = storage.get_raw(RETENTION_MUTATION_EPOCH_PATH).await?;",
                ),
            ],
            note: "control-store GC, maintenance root publication and catalog repair claim the workspace retention epoch create-only, then by version match",
        },
        Family {
            id: "managed-delta-hold-enrollment",
            root: Root::Workspace,
            prefix: ENROLLMENT_PATH.into(),
            key_template: "retention/managed-delta-holds/v1/enrollment.json",
            samples: strings([ENROLLMENT_PATH]),
            access: vec![
                always(ControlStoreWorker, &[Read]),
                gated(Compactor, &[Read], &[Gate::CatalogRepair]),
            ],
            create: NONE,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    MANAGED_DELTA_HOLDS,
                    Item::Const("ENROLLMENT_PATH"),
                    r#""retention/managed-delta-holds/v1/enrollment.json""#,
                ),
                does(
                    Read,
                    RETENTION_COORDINATION,
                    Item::Fn("claim_inner"),
                    "require_no_enrollment(storage.head_raw(ENROLLMENT_PATH).await?.as_ref())?;",
                ),
                does(
                    Read,
                    HOLD_SET_LOADER,
                    Item::Fn("load_hold_set"),
                    ".read_optional_exact_record(storage, ENROLLMENT_PATH, MAX_ENROLLMENT_BYTES)",
                ),
            ],
            note: "a retention epoch claim without a hold set witness checks that the workspace is not enrolled, and every collector reads the record before it deletes; nothing writes it yet",
        },
        Family {
            id: "managed-delta-hold-set",
            root: Root::Workspace,
            prefix: HOLD_SET_PATH.into(),
            key_template: "retention/managed-delta-holds/v1/current.json",
            samples: strings([HOLD_SET_PATH]),
            access: vec![
                always(ControlStoreWorker, &[Read]),
                gated(Compactor, &[Read], &[Gate::CatalogRepair]),
            ],
            create: NONE,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    MANAGED_DELTA_HOLDS,
                    Item::Const("HOLD_SET_PATH"),
                    r#""retention/managed-delta-holds/v1/current.json""#,
                ),
                does(
                    Read,
                    HOLD_SET_LOADER,
                    Item::Fn("load_hold_set"),
                    ".read_optional_exact_record(storage, HOLD_SET_PATH, MAX_HOLD_SET_BYTES)",
                ),
                caller(
                    GC_REACHABILITY,
                    Item::Fn("load_hold_set_once"),
                    "self.hold_set = load_hold_set(storage, io).await?.map(Box::new);",
                ),
                caller(
                    GC_COLLECTOR,
                    Item::Fn("load_protection_set_at"),
                    "let hold_set = load_hold_set(storage, &mut WorkspaceIoBudget::new()).await?;",
                ),
            ],
            note: "every collector reads the selected hold set before its first delete; nothing writes it yet",
        },
        Family {
            id: "maintenance-retention-pins",
            root: Root::Workspace,
            prefix: "retention/pins/".into(),
            key_template: "retention/pins/{pin_id}/{latest|revisions/{revision}}.json",
            samples: vec![
                retention_pin_revision_path(SAMPLE_PIN_ID, 1).expect("sample pin revision"),
                retention_pin_latest_path(SAMPLE_PIN_ID).expect("sample pin selector"),
            ],
            access: vec![
                always(ControlStoreWorker, &[Read, Create, Delete, List]),
                gated(Compactor, &[Read, List], &[Gate::CatalogRepair]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    WORKSPACE_SNAPSHOT,
                    Item::Fn("retention_pin_latest_path"),
                    r#"format!("retention/pins/{pin_id}/latest.json")"#,
                ),
                does(
                    Create,
                    RETENTION_COORDINATION,
                    Item::Fn("put_immutable_reconciled"),
                    ".put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)",
                ),
                caller(
                    MAINTENANCE,
                    Item::Fn("activate"),
                    "&retention_pin_revision_path(&descriptor.pin_id(), 1)?,",
                ),
                does(
                    Delete,
                    CONTROL_MVP,
                    Item::Fn("collect_gc_page_at"),
                    "epoch.delete_reclaimable(&candidate.path).await?;",
                ),
                does(
                    Delete,
                    RETENTION_COORDINATION,
                    Item::Fn("delete_reclaimable"),
                    ".delete(path)",
                ),
                does(
                    List,
                    MAINTENANCE,
                    Item::Fn("expired_pin_page"),
                    ".list_page_meta(",
                ),
                does(
                    List,
                    GC_REACHABILITY,
                    Item::Fn("next_inner"),
                    r#".list_page(self.storage, "retention/pins/", self.cursor.as_deref(), 256)"#,
                ),
                does(
                    List,
                    GC_COLLECTOR,
                    Item::Fn("load_protection_set_at"),
                    r#".list_meta("retention/pins/")"#,
                ),
                caller(
                    MARKING,
                    Item::Fn("capture_snapshot"),
                    r#"let pins = inventory(worker, "retention/pins/", io).await?;"#,
                ),
            ],
            note: "maintenance activation publishes a source pin create-only under the retention epoch; GC lists pins to protect their targets and deletes expired ones; catalog repair lists them to build its protection set",
        },
        Family {
            id: "workspace-snapshot-records",
            root: Root::Workspace,
            prefix: "retention/snapshots/".into(),
            key_template: "retention/snapshots/{snapshot_id}.json",
            samples: vec![
                snapshot_record_path(SAMPLE_SNAPSHOT_ID).expect("sample snapshot record"),
            ],
            access: vec![
                always(ControlStoreWorker, &[Read]),
                gated(Compactor, &[Read], &[Gate::CatalogRepair]),
            ],
            create: NONE,
            overwrite: NONE,
            unreached: Some(Unreached {
                reason: "the workspace snapshot service has no caller in the deployed binaries; retention only reads the records a pin targets",
                confined: &[
                    ("snapshot_record_path(", RECORD_OWNERS),
                    ("WorkspaceSnapshotService::new(", &[WORKSPACE_RESTORE]),
                ],
            }),
            shared_prefix_group: None,
            anchors: vec![
                key(
                    WORKSPACE_SNAPSHOT,
                    Item::Fn("snapshot_record_path"),
                    r#"Ok(format!("retention/snapshots/{snapshot_id}.json"))"#,
                ),
                does(
                    Read,
                    GC_COLLECTOR,
                    Item::Fn("load_protection_set_at"),
                    "let snapshot_path = snapshot_record_path(snapshot_id)?;",
                ),
            ],
            note: "workspace snapshot records that retention pins can target",
        },
        Family {
            id: "workspace-export-records",
            root: Root::Workspace,
            prefix: "retention/exports/".into(),
            key_template: "retention/exports/{export_id}.json",
            samples: vec![export_record_path(SAMPLE_EXPORT_ID).expect("sample export record")],
            access: vec![
                always(ControlStoreWorker, &[Read]),
                gated(Compactor, &[Read], &[Gate::CatalogRepair]),
            ],
            create: NONE,
            overwrite: NONE,
            unreached: Some(Unreached {
                reason: "the workspace export service has no caller in the deployed binaries; retention only reads the records a pin targets",
                confined: &[("export_record_path(", RECORD_OWNERS)],
            }),
            shared_prefix_group: None,
            anchors: vec![key(
                WORKSPACE_SNAPSHOT,
                Item::Fn("export_record_path"),
                r#"Ok(format!("retention/exports/{export_id}.json"))"#,
            )],
            note: "workspace export records that retention pins can target",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn compactor_families() -> Vec<Family> {
    use Component::{AntiEntropy, Api, Compactor};
    use Op::{Create, Delete, List, Overwrite, Read};
    let tier1 = [
        CatalogDomain::Catalog,
        CatalogDomain::Lineage,
        CatalogDomain::Search,
    ];

    vec![
        Family {
            id: "catalog-tier1-snapshots",
            root: Root::Workspace,
            prefix: "snapshots/".into(),
            key_template: "snapshots/{domain}/v{version}/{file}.parquet",
            samples: tier1
                .into_iter()
                .map(|domain| StateKey::snapshot_file(domain, 1, "namespaces.parquet").to_string())
                .collect(),
            access: vec![
                always(Compactor, &[Read, Create, List]),
                gated(Compactor, &[Delete], &[Gate::CatalogRepair]),
                always(Api, &[Read]),
                gated(
                    Api,
                    &[Create],
                    &[Gate::ApiLocalTier1Compaction, Gate::UnityCatalog],
                ),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("snapshot_file"),
                    r#"format!("snapshots/{}/v{version}/{filename}", domain.as_str())"#,
                ),
                does(
                    Create,
                    TIER1_SNAPSHOT,
                    Item::Fn("put_state_if_absent"),
                    ".put_state(key, data.clone())",
                ),
                does(
                    List,
                    CATALOG_RECONCILER,
                    Item::Fn("list_files"),
                    "let paths = self.storage.list(prefix).await?;",
                ),
                caller(
                    CATALOG_RECONCILER,
                    Item::Fn("check"),
                    "let actual_paths = self.list_files(&snapshot_prefix).await?;",
                ),
                caller(
                    COMPACTOR_MAIN,
                    Item::Fn("run_repair_automation_once"),
                    "let report = match reconciler.check(*domain).await {",
                ),
                does(
                    Delete,
                    CATALOG_RECONCILER,
                    Item::Fn("repair_deletions_coordinated"),
                    "epoch.delete(&issue.path)",
                ),
                caller(
                    UC_COMMON,
                    Item::Fn("catalog_authority_unchecked"),
                    "CatalogAuthority::legacy(storage.clone(), Arc::new(Tier1Compactor::new(storage)))",
                ),
            ],
            note: "Tier-1 compaction writes snapshot Parquet create-only. Repair checks list snapshots, and full repair retains versioned files and deletes eligible unversioned orphans. The API compacts in-process without a remote compactor URL and under the Unity Catalog facade.",
        },
        Family {
            id: "catalog-tier2-state",
            root: Root::Workspace,
            prefix: CatalogPaths::state_dir(CatalogDomain::Executions),
            key_template: "state/executions/snapshot_v{version}_{ulid}.parquet",
            samples: vec![CatalogPaths::state_snapshot(
                CatalogDomain::Executions,
                1,
                SAMPLE_ULID,
            )],
            access: vec![
                always(Compactor, &[Read, Create, List]),
                gated(Compactor, &[Delete], &[Gate::CatalogRepair]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("state_snapshot"),
                    r#""state/{}/snapshot_v{version}_{ulid}.parquet","#,
                ),
                key(
                    CATALOG_PATHS,
                    Item::Fn("state_dir"),
                    r#"format!("state/{}/", domain.as_str())"#,
                ),
                caller(
                    CATALOG_COMPACTOR,
                    Item::Fn("compact_domain_with_events"),
                    "let path = CatalogPaths::state_snapshot(domain, snapshot_version, &snapshot_id);",
                ),
                does(
                    Create,
                    CATALOG_COMPACTOR,
                    Item::Fn("write_parquet"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    List,
                    CATALOG_RECONCILER,
                    Item::Fn("list_files"),
                    "let paths = self.storage.list(prefix).await?;",
                ),
                does(
                    Delete,
                    CATALOG_RECONCILER,
                    Item::Fn("repair_deletions_coordinated"),
                    "epoch.delete(&issue.path)",
                ),
            ],
            note: "The executions compactor writes Tier-2 Parquet create-only. Repair checks list it for the executions domain. Full repair retains versioned snapshots. A selected snapshot protects the entire state/executions/ prefix. Full repair can delete eligible unversioned orphans while the executions manifest selects no snapshot.",
        },
        Family {
            id: "catalog-quarantine",
            root: Root::Workspace,
            prefix: "quarantine/".into(),
            key_template: "quarantine/{domain}/{event_file}",
            samples: vec![CatalogPaths::quarantine_event(
                CatalogDomain::Executions,
                "01ARZ3NDEKTSV4RRFFQ69G5FAV.json",
            )],
            access: vec![always(Compactor, &[Create])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    CATALOG_PATHS,
                    Item::Fn("quarantine_event"),
                    r#"format!("quarantine/{}/{}", domain.as_str(), filename)"#,
                ),
                does(
                    Create,
                    CATALOG_COMPACTOR,
                    Item::Fn("quarantine_event_bytes"),
                    ".put_raw(&path, data, WritePrecondition::DoesNotExist)",
                ),
            ],
            note: "the executions compactor copies unknown-version and late events into quarantine create-only",
        },
        Family {
            id: "anti-entropy-cursors",
            root: Root::Workspace,
            prefix: "state/anti_entropy/".into(),
            key_template: "state/anti_entropy/{domain}/cursor.json",
            samples: strings(["state/anti_entropy/catalog/cursor.json"]),
            access: vec![
                always(AntiEntropy, &[Read, Create, Overwrite]),
                always(Compactor, &[Read, Create, Overwrite]),
            ],
            create: UNCONDITIONAL,
            overwrite: UNCONDITIONAL,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    ANTI_ENTROPY,
                    Item::Fn("cursor_path"),
                    r#"format!("state/anti_entropy/{}/cursor.json", self.config.domain)"#,
                ),
                does(
                    Create,
                    ANTI_ENTROPY,
                    Item::Fn("save_cursor"),
                    ".put_raw(&path, Bytes::from(bytes), WritePrecondition::None)",
                ),
                does(
                    Overwrite,
                    ANTI_ENTROPY,
                    Item::Fn("save_cursor"),
                    ".put_raw(&path, Bytes::from(bytes), WritePrecondition::None)",
                ),
                does(
                    Read,
                    ANTI_ENTROPY,
                    Item::Fn("load_cursor"),
                    "match self.storage.get_raw(&path).await {",
                ),
                caller(
                    COMPACTOR_MAIN,
                    Item::Fn("run_auto_anti_entropy"),
                    "let mut job = anti_entropy::AntiEntropyJob::new(state.storage.clone(), config);",
                ),
            ],
            note: "anti-entropy, run as a job or automatically by the compactor when idle, overwrites its scan cursor without a precondition",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn gated_families() -> Vec<Family> {
    use Component::Api;
    use Op::{Create, Delete, List, Overwrite, Read};
    const UC: &[Gate] = &[Gate::UnityCatalog];
    const ICEBERG: &[Gate] = &[Gate::Iceberg];
    const MANAGED: &[Gate] = &[Gate::ManagedDelta];
    // The Unity Catalog governance routes and the native managed-root routes
    // publish the storage-governance projection; creating a managed root
    // needs ARCO_MANAGED_DELTA_ROOT.
    const GOVERNANCE_PUBLISHERS: &[Gate] = &[Gate::UnityCatalog, Gate::ManagedDelta];
    let delta = sample_delta_paths();
    let table_id = delta.table_id();

    vec![
        Family {
            id: "uc-delta-preview-records",
            root: Root::Workspace,
            prefix: "uc/delta_preview/".into(),
            key_template: "uc/delta_preview/{table_id}.json",
            samples: vec![format!("uc/delta_preview/{SAMPLE_TABLE_ID}.json")],
            access: vec![gated(Api, &[Read, Create, Overwrite], UC)],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    UC_DELTA_COMMITS,
                    Item::Fn("delta_preview_backfill_path"),
                    r#""uc/delta_preview/{table_id}.json""#,
                ),
                does(
                    Create,
                    UC_DELTA_COMMITS,
                    Item::Fn("store_backfill_state"),
                    "let precondition = expected_version.map_or(WritePrecondition::DoesNotExist, |version| {",
                ),
                does(
                    Overwrite,
                    UC_DELTA_COMMITS,
                    Item::Fn("store_backfill_state"),
                    "WritePrecondition::MatchesVersion(version)",
                ),
                does(
                    Read,
                    UC_DELTA_COMMITS,
                    Item::Fn("load_backfill_state"),
                    "let path = delta_preview_backfill_path(table_id);",
                ),
            ],
            note: "Unity Catalog Delta preview backfill reports advance a per-table record by version match",
        },
        Family {
            id: "governance-projection-files",
            root: Root::Workspace,
            prefix: "snapshots/metastore/".into(),
            key_template: "snapshots/metastore/v{sequence}/{file}.parquet",
            samples: strings(["snapshots/metastore/v1/storage_governance.parquet"]),
            access: vec![gated(Api, &[Read, Create], GOVERNANCE_PUBLISHERS)],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    METASTORE_PUBLISH,
                    Item::Fn("write_projection_set"),
                    r#""snapshots/metastore/v{ledger_watermark_sequence}/""#,
                ),
                does(
                    Create,
                    METASTORE_PUBLISH,
                    Item::Fn("put_if_absent"),
                    ".put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)",
                ),
                caller(
                    METASTORE_PUBLISH,
                    Item::Fn("write_projection_set"),
                    "put_if_absent(storage, &path, bytes).await?;",
                ),
                caller(
                    MANAGED_ROOTS,
                    Item::Fn("write_managed_root"),
                    "publish_storage_governance_projection(storage).await",
                ),
            ],
            note: "the API-side storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, writes projection Parquet create-only",
        },
        Family {
            id: "governance-projection-manifests",
            root: Root::Workspace,
            prefix: "manifests/metastore_projection/".into(),
            key_template: "manifests/metastore_projection/{manifest_id}.json",
            samples: strings(["manifests/metastore_projection/00000000000000000001.json"]),
            access: vec![gated(Api, &[Read, Create], GOVERNANCE_PUBLISHERS)],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    METASTORE_PUBLISH,
                    Item::Const("METASTORE_PROJECTION_MANIFEST_PREFIX"),
                    r#""manifests/metastore_projection/""#,
                ),
                does(
                    Create,
                    METASTORE_PUBLISH,
                    Item::Fn("put_manifest_if_absent"),
                    ".put_raw(path, bytes, WritePrecondition::DoesNotExist)",
                ),
                caller(
                    METASTORE_PUBLISH,
                    Item::Fn("write_projection_set"),
                    r#"let manifest_path = format!("{METASTORE_PROJECTION_MANIFEST_PREFIX}{manifest_id}.json");"#,
                ),
            ],
            note: "the storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, writes each projection manifest create-only",
        },
        Family {
            id: "governance-projection-pointer",
            root: Root::Workspace,
            prefix: "manifests/metastore_projection.pointer.json".into(),
            key_template: "manifests/metastore_projection.pointer.json",
            samples: strings(["manifests/metastore_projection.pointer.json"]),
            access: vec![gated(
                Api,
                &[Read, Create, Overwrite],
                GOVERNANCE_PUBLISHERS,
            )],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    METASTORE_PUBLISH,
                    Item::Const("METASTORE_PROJECTION_POINTER"),
                    r#""manifests/metastore_projection.pointer.json""#,
                ),
                does(
                    Create,
                    METASTORE_PUBLISH,
                    Item::Fn("write_projection_set"),
                    "None => WritePrecondition::DoesNotExist,",
                ),
                does(
                    Overwrite,
                    METASTORE_PUBLISH,
                    Item::Fn("write_projection_set"),
                    "Some(current) => WritePrecondition::MatchesVersion(current.pointer_version.clone()),",
                ),
            ],
            note: "the storage-governance publisher, which the Unity Catalog governance routes and the native managed-root routes run, advances its pointer by version match; managed Delta reads it to resolve governed roots",
        },
        Family {
            id: "event-stream-records",
            root: Root::Workspace,
            prefix: "event-streams/v1/".into(),
            key_template: "event-streams/v1/{tables/{table_id}.sha256|{stream}.sha256|pins/{pin_id}.json}",
            samples: strings([
                "event-streams/v1/tables/0190f5d4-6a2b-7c3d-8e4f-0123456789ab.sha256",
                "event-streams/v1/stream.sha256",
                "event-streams/v1/pins/pin.json",
            ]),
            access: vec![
                always(Api, &[Read]),
                gated(Api, &[Create], &[Gate::EventStreams]),
            ],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    UC_EVENT_STREAMS,
                    Item::Fn("event_stream_table_path"),
                    r#""event-streams/v1/tables/{table_id}.sha256""#,
                ),
                key(
                    UC_EVENT_STREAM_ROUTES,
                    Item::Fn("stream_binding_path"),
                    r#""event-streams/v1/{}.sha256""#,
                ),
                key(
                    UC_EVENT_STREAM_PINS,
                    Item::Fn("pin_path"),
                    r#""event-streams/v1/pins/{pin_id}.json""#,
                ),
                does(
                    Create,
                    UC_EVENT_STREAM_ROUTES,
                    Item::Fn("validate_binding"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Create,
                    UC_EVENT_STREAM_PINS,
                    Item::Fn("create"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Read,
                    UC_EVENT_STREAMS,
                    Item::Fn("is_event_stream_table"),
                    ".head_raw(&event_stream_table_path(table_id))",
                ),
                caller(
                    API_DELTA_ROUTES,
                    Item::Fn("owner_api"),
                    "is_event_stream_table(storage, table_id).await?",
                ),
            ],
            note: "event-stream ingest records table, stream and pin digests create-only; native Delta stage and commit read the table marker on every deployment to refuse stream-owned tables",
        },
        Family {
            id: "usage-records",
            root: Root::Workspace,
            prefix: "usage/v1/".into(),
            key_template: "usage/v1/{tables/{table}.sha256|destination.sha256|indexes/{table}/{digest}.json}",
            samples: strings([
                "usage/v1/tables/table.sha256",
                "usage/v1/destination.sha256",
                "usage/v1/indexes/table/digest.json",
            ]),
            access: vec![always(Api, &[Read]), gated(Api, &[Create], &[Gate::Usage])],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    UC_USAGE,
                    Item::Fn("ownership_path"),
                    r#""usage/v1/tables/{table}.sha256""#,
                ),
                key(
                    UC_USAGE,
                    Item::Fn("ensure_destination"),
                    r#""usage/v1/destination.sha256""#,
                ),
                key(
                    UC_USAGE,
                    Item::Fn("index_path"),
                    r#""usage/v1/indexes/{table}/{digest}.json""#,
                ),
                does(
                    Create,
                    UC_USAGE,
                    Item::Fn("write_once"),
                    ".put_raw(path, bytes.clone(), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Read,
                    UC_USAGE,
                    Item::Fn("is_usage_table"),
                    "storage.head_raw(&ownership_path(table))",
                ),
                caller(
                    API_DELTA_ROUTES,
                    Item::Fn("owner_api"),
                    "arco_uc::is_usage_table(storage, table_id).await?",
                ),
            ],
            note: "usage ingest records digests and indexes create-only; native Delta stage and commit read the table marker on every deployment to refuse usage-owned tables",
        },
        Family {
            id: "iceberg-table-pointers",
            root: Root::Workspace,
            prefix: format!("{}/", IcebergPaths::POINTER_PREFIX),
            key_template: "_catalog/iceberg_pointers/{table_uuid}.json",
            samples: vec![IcebergPaths::pointer_path(&table_id)],
            access: vec![gated(Api, &[Read, Create, Overwrite, Delete], ICEBERG)],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("pointer_path"),
                    r#"format!("{}/{table_uuid}{}", Self::POINTER_PREFIX, Self::JSON_SUFFIX)"#,
                ),
                does(
                    Create,
                    ICEBERG_POINTER,
                    Item::Fn("create"),
                    ".put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Overwrite,
                    ICEBERG_POINTER,
                    Item::Fn("compare_and_swap"),
                    "let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());",
                ),
                does(
                    Delete,
                    ICEBERG_POINTER,
                    Item::Fn("delete"),
                    ".delete(&path)",
                ),
            ],
            note: "Iceberg table pointers are created once, advanced by version match and deleted when a table is dropped",
        },
        Family {
            id: "iceberg-idempotency-markers",
            root: Root::Workspace,
            prefix: format!("{}/", IcebergPaths::IDEMPOTENCY_PREFIX),
            key_template: "_catalog/iceberg_idempotency/{table_uuid}/{hash_prefix}/{key_hash}.json",
            samples: vec![IcebergPaths::idempotency_marker_path(
                &table_id,
                SAMPLE_KEY_HASH,
            )],
            access: vec![gated(Api, &[Read, Create, Overwrite], ICEBERG)],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("idempotency_marker_path"),
                    "Self::IDEMPOTENCY_PREFIX,",
                ),
                does(
                    Create,
                    ICEBERG_IDEMPOTENCY,
                    Item::Fn("claim"),
                    ".put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Overwrite,
                    ICEBERG_IDEMPOTENCY,
                    Item::Fn("finalize"),
                    "let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());",
                ),
            ],
            note: "Iceberg commits claim an idempotency marker create-only and finalize it by version match",
        },
        Family {
            id: "iceberg-transaction-records",
            root: Root::Workspace,
            prefix: format!("{}/", IcebergPaths::TRANSACTIONS_PREFIX),
            key_template: "_catalog/iceberg_transactions/{tx_id}.json",
            samples: vec![IcebergPaths::transaction_record_path(SAMPLE_ULID)],
            access: vec![gated(Api, &[Read, Create, Overwrite], ICEBERG)],
            create: CREATE_ONLY,
            overwrite: COMPARE_AND_SWAP,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("transaction_record_path"),
                    r#"format!("{}/{tx_id}{}", Self::TRANSACTIONS_PREFIX, Self::JSON_SUFFIX)"#,
                ),
                does(
                    Create,
                    ICEBERG_TRANSACTIONS,
                    Item::Fn("create"),
                    ".put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Overwrite,
                    ICEBERG_TRANSACTIONS,
                    Item::Fn("put_cas"),
                    "let precondition = WritePrecondition::MatchesVersion(expected_version.as_str().to_string());",
                ),
            ],
            note: "Iceberg multi-table transactions record their state create-only and advance it by version match",
        },
        Family {
            id: "iceberg-commit-receipts",
            root: Root::Workspace,
            prefix: "events/".into(),
            key_template: "events/{date}/iceberg/{pending|committed}/{commit_key}.json",
            samples: vec![
                IcebergPaths::pending_receipt_path(sample_date(), SAMPLE_ULID),
                IcebergPaths::committed_receipt_path(sample_date(), SAMPLE_ULID),
            ],
            access: vec![gated(Api, &[Read, Create], ICEBERG)],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    FLOW_PATHS,
                    Item::Fn("pending_receipt_prefix"),
                    r#"format!("events/{}/iceberg/pending/", date.format("%Y-%m-%d"))"#,
                ),
                does(
                    Create,
                    ICEBERG_COMMIT,
                    Item::Fn("write_pending_receipt"),
                    ".put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Create,
                    ICEBERG_COMMIT,
                    Item::Fn("write_committed_receipt"),
                    ".put(&path, Bytes::from(bytes), WritePrecondition::DoesNotExist)",
                ),
            ],
            note: "Iceberg commits record pending and committed receipts create-only",
        },
        Family {
            id: "iceberg-table-metadata",
            root: Root::Table,
            prefix: "metadata/".into(),
            key_template: "metadata/{version}-{uuid}.metadata.json",
            samples: strings(["metadata/00000-0190f5d4-6a2b-7c3d-8e4f-0123456789ab.metadata.json"]),
            access: vec![gated(Api, &[Read, Create, Delete], ICEBERG)],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    ICEBERG_TABLES,
                    Item::Fn("create_table"),
                    r#""{storage_relative_location}/metadata/00000-{table_uuid}.metadata.json""#,
                ),
                does(
                    Create,
                    ICEBERG_PUBLISH_TABLE,
                    Item::Fn("write_metadata"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Create,
                    ICEBERG_COMMIT,
                    Item::Fn("commit_table"),
                    "WritePrecondition::DoesNotExist,",
                ),
                does(
                    Delete,
                    ICEBERG_PUBLISH_TABLE,
                    Item::Fn("roll_back"),
                    "self.storage.delete(&self.metadata_path).await",
                ),
                caller(
                    ICEBERG_TABLES,
                    Item::Fn("register_table"),
                    "let published = TablePublication {",
                ),
            ],
            note: "Iceberg table creation and registration write the first metadata file create-only, and each removes its own file on rollback; commits create later metadata files create-only",
        },
        Family {
            id: "managed-delta-placements",
            root: Root::Workspace,
            prefix: "delta/placements/".into(),
            key_template: "delta/placements/{table_id}.json",
            samples: vec![format!("delta/placements/{SAMPLE_TABLE_ID}.json")],
            access: vec![always(Api, &[Read]), gated(Api, &[Create], MANAGED)],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    MANAGED_DELTA,
                    Item::Fn("placement_path"),
                    r#"format!("delta/placements/{table_id}.json")"#,
                ),
                does(
                    Create,
                    MANAGED_DELTA,
                    Item::Fn("create"),
                    "&placement_path(table_id),",
                ),
                does(
                    Read,
                    MANAGED_DELTA,
                    Item::Fn("load_placement"),
                    "let path = placement_path(table_id);",
                ),
                caller(
                    MANAGED_DELTA,
                    Item::Fn("resolve_analytical_storage"),
                    "load_placement(catalog, parse_table_id(table)?).await?",
                ),
            ],
            note: "placement markers sit in catalog storage and bind a table to the managed root create-only; native Delta stage and commit read the marker on every deployment",
        },
        Family {
            id: "managed-delta-probes",
            root: Root::ManagedDelta,
            prefix: "managed-delta/probes/".into(),
            key_template: "managed-delta/probes/{operation_id}",
            samples: vec![format!("managed-delta/probes/{SAMPLE_TABLE_ID}")],
            access: vec![gated(Api, &[Read, Create, Delete], MANAGED)],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    MANAGED_DELTA,
                    Item::Fn("probe_target"),
                    r#"format!("managed-delta/probes/{operation_id}")"#,
                ),
                does(
                    Create,
                    API_DELTA_ROUTES,
                    Item::Fn("probe_managed_delta_storage"),
                    ".put_raw(&path, payload.clone(), WritePrecondition::DoesNotExist)",
                ),
                does(
                    Delete,
                    API_DELTA_ROUTES,
                    Item::Fn("probe_managed_delta_storage"),
                    "storage.delete(&path).await.map_err(backend_failure)?;",
                ),
            ],
            note: "the managed storage probe writes, reads back and deletes one object under the managed root",
        },
        Family {
            id: "managed-delta-table-logs",
            root: Root::ManagedDelta,
            prefix: "tables/".into(),
            key_template: "tables/{table_id}/_delta_log/{version:020}.json",
            samples: vec![delta.delta_log_json(0).expect("sample log version")],
            access: vec![gated(Api, &[Read, Create, List], MANAGED)],
            create: CREATE_ONLY,
            overwrite: NONE,
            unreached: None,
            shared_prefix_group: None,
            anchors: vec![
                key(
                    MANAGED_DELTA,
                    Item::Fn("table_uri"),
                    "DeltaPaths::legacy(table_id).table_root()",
                ),
                does(
                    Create,
                    DELTA_COORDINATOR,
                    Item::Fn("commit"),
                    "let delta_log_path = self.paths.delta_log_json(reserved.version)?;",
                ),
                does(
                    List,
                    DELTA_COORDINATOR,
                    Item::Fn("validate_state_root"),
                    ".list_page_meta(&legacy.delta_log_prefix(), None, 1)",
                ),
                does(
                    List,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("log_versions"),
                    ".list_page_meta(&prefix, cursor.as_deref(), LOG_PAGE)",
                ),
                does(
                    List,
                    DELTA_ROOT_MIGRATION,
                    Item::Fn("require_empty_history"),
                    ".list_page_meta(&paths.delta_log_prefix(), None, 1)",
                ),
            ],
            note: "placed tables keep their Delta logs under the managed root; the coordinator writes them through its log storage, and the operator root migration lists them page by page",
        },
    ]
}

#[allow(clippy::too_many_lines)]
fn unreached_families() -> Vec<Family> {
    let unreached = |id, prefix: &str, key_template, samples, unreached, anchors, note| Family {
        id,
        root: Root::Workspace,
        prefix: prefix.to_string(),
        key_template,
        samples,
        access: Vec::new(),
        create: NONE,
        overwrite: NONE,
        unreached: Some(unreached),
        shared_prefix_group: None,
        anchors,
        note,
    };

    vec![
        unreached(
            "tier2-sequence-counters",
            "sequence/",
            "sequence/{domain}.sequence.json",
            vec![CatalogPaths::sequence_counter(CatalogDomain::Executions)],
            Unreached {
                reason: "EventWriter, the only writer, is constructed only by tests",
                confined: &[
                    (
                        "sequence_counter(",
                        &[CATALOG_PATHS, "crates/arco-catalog/src/event_writer.rs"],
                    ),
                    ("EventWriter::new(", &["crates/arco-catalog/src/writer.rs"]),
                    (".event_writer(", &[]),
                ],
            },
            vec![key(
                CATALOG_PATHS,
                Item::Fn("sequence_counter"),
                r#"format!("sequence/{}.sequence.json", domain.as_str())"#,
            )],
            "Tier-2 ingest sequence counters",
        ),
        unreached(
            "orchestration-inbox-bundles",
            "_inbox/orchestration/",
            "_inbox/orchestration/{run}/{producer}/{attempt}/{bundle}",
            vec![FlowPaths::orchestration_l0_inbox_bundle_path(
                "run", "producer", "attempt", "bundle",
            )],
            Unreached {
                reason: "the ADR-041 event log that writes inbox bundles has no production caller",
                confined: &[
                    (
                        "orchestration_l0_inbox_bundle_path(",
                        &[
                            FLOW_PATHS,
                            "crates/arco-flow/src/orchestration/event_log.rs",
                        ],
                    ),
                    (
                        "L0InboxWriter",
                        &["crates/arco-flow/src/orchestration/event_log.rs"],
                    ),
                ],
            },
            vec![key(
                FLOW_PATHS,
                Item::Fn("orchestration_l0_inbox_bundle_path"),
                "Self::ORCHESTRATION_INBOX_PREFIX",
            )],
            "ADR-041 L0 inbox bundles",
        ),
        unreached(
            "orchestration-receipt-segments",
            "receipts/orchestration/",
            "receipts/orchestration/{run}/{producer}/{receipt}",
            vec![FlowPaths::orchestration_receipt_segment_path(
                "run", "producer", "receipt",
            )],
            Unreached {
                reason: "the ADR-041 event log that writes receipt segments has no production caller",
                confined: &[("orchestration_receipt_segment_path(", &[FLOW_PATHS])],
            },
            vec![key(
                FLOW_PATHS,
                Item::Fn("orchestration_receipt_segment_path"),
                "Self::ORCHESTRATION_RECEIPT_PREFIX",
            )],
            "ADR-041 receipt segments",
        ),
        unreached(
            "flow-execution-ledger",
            "ledger/flow/",
            "ledger/flow/{domain}/{date}/{event_id}.json",
            vec![FlowPaths::flow_event_path(
                "executions",
                "2026-11-29",
                SAMPLE_ULID,
            )],
            Unreached {
                reason: "written only by the arco-flow outbox LedgerWriter, which no deployed binary constructs",
                confined: &[(
                    "flow_event_path(",
                    &[
                        FLOW_PATHS,
                        FLOW_CRATE_PATHS,
                        "crates/arco-flow/src/outbox.rs",
                    ],
                )],
            },
            vec![key(
                FLOW_PATHS,
                Item::Fn("flow_event_path"),
                "Self::FLOW_LEDGER_PREFIX",
            )],
            "legacy scheduler execution events",
        ),
        unreached(
            "identity-reference-records",
            "retention/identity-references/",
            "retention/identity-references/{reference}.json",
            strings(["retention/identity-references/reference.json"]),
            Unreached {
                reason: "identity references belong to the tenant identity root, which no deployed binary constructs",
                confined: &[("retention/identity-references/", &[IDENTITY_PROBE])],
            },
            vec![key(
                IDENTITY_PROBE,
                Item::Const("REFERENCE_PREFIX"),
                r#""retention/identity-references/""#,
            )],
            "identity-probe retention references",
        ),
        unreached(
            "deprecated-core-paths",
            "core/",
            "core/{snapshots/v{version}/...|commits/...}",
            strings([
                "core/snapshots/v1/catalogs.parquet",
                "core/commits/commit.json",
            ]),
            Unreached {
                reason: "deprecated ScopedStorage path helpers that no code calls",
                confined: &[(".core_snapshot_path(", &[]), (".core_commit_path(", &[])],
            },
            vec![key(
                SCOPED_STORAGE,
                Item::Fn("core_snapshot_path"),
                r#""core/snapshots/v{version}/""#,
            )],
            "pre-ADR-003 core/ layout",
        ),
        unreached(
            "deprecated-governance-paths",
            "governance/",
            "governance/{tags|owners}.parquet",
            strings(["governance/tags.parquet", "governance/owners.parquet"]),
            Unreached {
                reason: "deprecated ScopedStorage path helpers that no code calls",
                confined: &[
                    (".governance_tags_path(", &[]),
                    (".governance_owners_path(", &[]),
                ],
            },
            vec![key(
                SCOPED_STORAGE,
                Item::Fn("governance_tags_path"),
                r#""governance/tags.parquet""#,
            )],
            "pre-ADR-003 governance/ layout, now the search domain",
        ),
    ]
}

// ============================================================================
// Fixture
// ============================================================================

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Contract {
    schema: String,
    summary: String,
    normative_operations: Vec<String>,
    read_coverage: String,
    limits: Vec<String>,
    operations: Vec<Term>,
    conditions: Vec<Term>,
    roots: Vec<RootDoc>,
    components: Vec<ComponentDoc>,
    gates: Vec<GateDoc>,
    families: Vec<FamilyDoc>,
    shared_prefix_groups: Vec<GroupDoc>,
    write_exclusions: Vec<ExclusionDoc>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Term {
    id: String,
    meaning: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootDoc {
    id: String,
    template: String,
    description: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ComponentDoc {
    id: String,
    binary: String,
    role: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GateDoc {
    id: String,
    enabled_when: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FamilyDoc {
    id: String,
    root: String,
    prefix: String,
    key_template: String,
    description: String,
    conditions: ConditionsDoc,
    access: Vec<AccessDoc>,
    unreached_writer: Option<String>,
    shared_prefix_group: Option<String>,
    code: Vec<CodeDoc>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConditionsDoc {
    create: Vec<String>,
    overwrite: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct AccessDoc {
    component: String,
    operations: Vec<String>,
    when: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    except: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExclusionDoc {
    family: String,
    root: String,
    key: String,
    denied_operations: Vec<String>,
    excluded_from: Vec<String>,
    only_writer: String,
    reason: String,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CodeDoc {
    file: String,
    item: String,
    shows: Vec<String>,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GroupDoc {
    id: String,
    root: String,
    prefix: String,
    families: Vec<String>,
    reason: String,
}

const SUMMARY_TEXT: &str = "Object-storage access each deployed Arco component needs, derived from the code. Keys are relative to the catalog bucket or container; map the operations to your provider's permissions yourself.";
const READ_COVERAGE: &str = "non-normative: reads are recorded where a write protocol depends on them (lock fencing, compare-and-swap, create-conflict read-back) and on a few known read paths; other reads are not registered, so give each component read access to every root and prefix it uses";
const LIMITS: [&str; 5] = [
    "The registry is maintained from the code by hand and checked against it; a call site that writes, deletes or lists an unregistered family is not detected until a call-site tripwire exists.",
    "Anchors prove that the named code exists; they do not prove which binary reaches it.",
    "Gated access applies only when the named configuration enables it.",
    "Conditional permission templates (key-prefix, path and list-prefix conditions) must be verified on the target provider before you rely on them.",
    "Metastore-root library provisioning uses version-2 allocation records; deployed enrollment grants describe workspace CLI/server entry points only. Metastore-root serving and provisioning require an explicit deployment contract before activation.",
];

fn ids<T>(items: impl IntoIterator<Item = T>, id: impl Fn(T) -> &'static str) -> Vec<String> {
    items.into_iter().map(|item| id(item).to_string()).collect()
}

fn canonical_ops(ops: &[Op]) -> Vec<String> {
    ids(Op::ALL.into_iter().filter(|op| ops.contains(op)), Op::id)
}

fn canonical_conds(conds: &[Cond]) -> Vec<String> {
    ids(
        Cond::ALL.into_iter().filter(|cond| conds.contains(cond)),
        Cond::id,
    )
}

fn code_docs(anchors: &[Anchor]) -> Vec<CodeDoc> {
    let mut order = Vec::new();
    let mut shows: BTreeMap<(&str, Item), BTreeSet<Shows>> = BTreeMap::new();
    for anchor in anchors {
        let item = (anchor.file, anchor.item);
        if !shows.contains_key(&item) {
            order.push(item);
        }
        shows.entry(item).or_default().insert(anchor.shows);
    }
    order
        .into_iter()
        .map(|(file, item)| CodeDoc {
            file: file.to_string(),
            item: item.label(),
            shows: shows[&(file, item)]
                .iter()
                .map(|shows| shows.label().to_string())
                .collect(),
        })
        .collect()
}

fn contract() -> Contract {
    let families = registry();
    Contract {
        schema: SCHEMA.to_string(),
        summary: SUMMARY_TEXT.to_string(),
        normative_operations: ids(Op::ALL.into_iter().filter(|op| op.normative()), Op::id),
        read_coverage: READ_COVERAGE.to_string(),
        limits: LIMITS.iter().map(ToString::to_string).collect(),
        operations: Op::ALL
            .into_iter()
            .map(|op| Term {
                id: op.id().to_string(),
                meaning: op.meaning().to_string(),
            })
            .collect(),
        conditions: Cond::ALL
            .into_iter()
            .map(|cond| Term {
                id: cond.id().to_string(),
                meaning: cond.meaning().to_string(),
            })
            .collect(),
        roots: Root::ALL
            .into_iter()
            .map(|root| RootDoc {
                id: root.id().to_string(),
                template: root.template().to_string(),
                description: root.description().to_string(),
            })
            .collect(),
        components: Component::ALL
            .into_iter()
            .map(|component| ComponentDoc {
                id: component.id().to_string(),
                binary: component.binary().to_string(),
                role: component.role().to_string(),
            })
            .collect(),
        gates: Gate::ALL
            .into_iter()
            .map(|gate| GateDoc {
                id: gate.id().to_string(),
                enabled_when: gate.enabled_when().to_string(),
            })
            .collect(),
        families: families
            .iter()
            .map(|family| FamilyDoc {
                id: family.id.to_string(),
                root: family.root.id().to_string(),
                prefix: family.prefix.clone(),
                key_template: family.key_template.to_string(),
                description: family.note.to_string(),
                conditions: ConditionsDoc {
                    create: canonical_conds(family.create),
                    overwrite: canonical_conds(family.overwrite),
                },
                access: family
                    .access
                    .iter()
                    .map(|access| AccessDoc {
                        component: access.component.id().to_string(),
                        operations: canonical_ops(access.ops),
                        when: ids(access.when.iter().copied(), Gate::id),
                        except: access.except.iter().map(ToString::to_string).collect(),
                    })
                    .collect(),
                unreached_writer: family
                    .unreached
                    .as_ref()
                    .map(|unreached| unreached.reason.to_string()),
                shared_prefix_group: family.shared_prefix_group.map(str::to_string),
                code: code_docs(&family.anchors),
            })
            .collect(),
        shared_prefix_groups: shared_prefix_groups()
            .into_iter()
            .map(|group| GroupDoc {
                id: group.id.to_string(),
                root: group.root.id().to_string(),
                prefix: group.prefix.to_string(),
                families: families
                    .iter()
                    .filter(|family| family.shared_prefix_group == Some(group.id))
                    .map(|family| family.id.to_string())
                    .collect(),
                reason: group.reason.to_string(),
            })
            .collect(),
        write_exclusions: write_exclusions()
            .into_iter()
            .map(|exclusion| ExclusionDoc {
                family: exclusion.family.to_string(),
                root: exclusion.root.id().to_string(),
                key: exclusion.key.to_string(),
                denied_operations: canonical_ops(&EXCLUDED_OPS),
                excluded_from: families
                    .iter()
                    .flat_map(|family| {
                        family
                            .access
                            .iter()
                            .filter(|access| access.except.contains(&exclusion.key))
                            .map(move |access| format!("{}:{}", access.component.id(), family.id))
                    })
                    .collect(),
                only_writer: exclusion.writer.to_string(),
                reason: exclusion.reason.to_string(),
            })
            .collect(),
    }
}

fn fixture_text(contract: &Contract) -> String {
    let mut text = serde_json::to_string_pretty(contract).expect("serialize the contract");
    text.push('\n');
    text
}

// ============================================================================
// Guide page
// ============================================================================

fn cell(text: &str) -> String {
    text.replace('|', "\\|")
}

fn code(text: &str) -> String {
    if text.is_empty() {
        "(empty)".to_string()
    } else {
        format!("`{}`", cell(text))
    }
}

fn table(header: &[&str], rows: &[Vec<String>]) -> String {
    let mut out = format!("| {} |\n", header.join(" | "));
    out.push_str(&format!("|{}\n", "---|".repeat(header.len())));
    for row in rows {
        out.push_str(&format!("| {} |\n", row.join(" | ")));
    }
    out
}

fn joined(values: &[String], separator: &str, empty: &str) -> String {
    if values.is_empty() {
        empty.to_string()
    } else {
        values.join(separator)
    }
}

fn when_text(when: &[String]) -> String {
    if when.is_empty() {
        "always".to_string()
    } else {
        when.iter()
            .map(|gate| code(gate))
            .collect::<Vec<_>>()
            .join(" or ")
    }
}

fn render_terms(terms: &[Term], normative: Option<&[String]>) -> String {
    let rows: Vec<Vec<String>> = terms
        .iter()
        .map(|term| {
            let mut row = vec![code(&term.id), cell(&term.meaning)];
            if let Some(normative) = normative {
                row.push(
                    if normative.contains(&term.id) {
                        "yes"
                    } else {
                        "no"
                    }
                    .to_string(),
                );
            }
            row
        })
        .collect();
    if normative.is_some() {
        table(&["Operation", "Meaning", "Normative"], &rows)
    } else {
        table(&["Condition", "Meaning"], &rows)
    }
}

fn render_roots(contract: &Contract) -> String {
    let rows: Vec<Vec<String>> = contract
        .roots
        .iter()
        .map(|root| {
            vec![
                code(&root.id),
                code(&root.template),
                cell(&root.description),
            ]
        })
        .collect();
    table(&["Root", "Keys start with", "Scope"], &rows)
}

fn render_components(contract: &Contract) -> String {
    let rows: Vec<Vec<String>> = contract
        .components
        .iter()
        .map(|component| {
            vec![
                code(&component.id),
                code(&component.binary),
                cell(&component.role),
            ]
        })
        .collect();
    table(&["Component", "Binary", "Role"], &rows)
}

fn render_gates(contract: &Contract) -> String {
    let rows: Vec<Vec<String>> = contract
        .gates
        .iter()
        .map(|gate| vec![code(&gate.id), cell(&gate.enabled_when)])
        .collect();
    table(&["Gate", "Enabled when"], &rows)
}

fn render_families(contract: &Contract) -> String {
    let rows: Vec<Vec<String>> = contract
        .families
        .iter()
        .map(|family| {
            vec![
                code(&family.id),
                code(&family.root),
                code(&family.key_template),
                joined(&family.conditions.create, " or ", "-"),
                joined(&family.conditions.overwrite, " or ", "-"),
                cell(&family.description),
            ]
        })
        .collect();
    table(
        &[
            "Family",
            "Root",
            "Key template",
            "Create",
            "Overwrite",
            "Notes",
        ],
        &rows,
    )
}

fn render_access(contract: &Contract) -> String {
    let mut out = String::new();
    for component in &contract.components {
        let rows: Vec<Vec<String>> = contract
            .families
            .iter()
            .flat_map(|family| {
                family
                    .access
                    .iter()
                    .filter(|access| access.component == component.id)
                    .map(|access| {
                        let operations = if access.except.is_empty() {
                            access.operations.join(", ")
                        } else {
                            format!(
                                "{}; no write to {}",
                                access.operations.join(", "),
                                access
                                    .except
                                    .iter()
                                    .map(|key| code(key))
                                    .collect::<Vec<_>>()
                                    .join(", ")
                            )
                        };
                        vec![
                            code(&family.id),
                            code(&family.root),
                            code(&family.prefix),
                            operations,
                            when_text(&access.when),
                        ]
                    })
            })
            .collect();
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&format!(
            "### `{}` (`{}`)\n\n",
            component.id, component.binary
        ));
        out.push_str(&table(
            &["Family", "Root", "Prefix", "Operations", "Enabled when"],
            &rows,
        ));
    }
    out
}

fn render_listing(contract: &Contract) -> String {
    let mut rows = Vec::new();
    for component in &contract.components {
        for family in &contract.families {
            for access in &family.access {
                if access.component == component.id
                    && access.operations.iter().any(|op| op == Op::List.id())
                {
                    rows.push(vec![
                        code(&component.id),
                        code(&family.id),
                        code(&family.root),
                        code(&family.prefix),
                        when_text(&access.when),
                    ]);
                }
            }
        }
    }
    table(
        &["Component", "Family", "Root", "Prefix", "Enabled when"],
        &rows,
    )
}

fn render_shared_prefixes(contract: &Contract) -> String {
    let rows: Vec<Vec<String>> = contract
        .shared_prefix_groups
        .iter()
        .map(|group| {
            vec![
                code(&group.id),
                code(&group.root),
                code(&group.prefix),
                group
                    .families
                    .iter()
                    .map(|family| code(family))
                    .collect::<Vec<_>>()
                    .join(", "),
                cell(&group.reason),
            ]
        })
        .collect();
    table(&["Group", "Root", "Prefix", "Families", "Why"], &rows)
}

fn render_write_exclusions(contract: &Contract) -> String {
    let rows: Vec<Vec<String>> = contract
        .write_exclusions
        .iter()
        .map(|exclusion| {
            vec![
                code(&exclusion.key),
                code(&exclusion.root),
                exclusion.denied_operations.join(", "),
                joined(
                    &exclusion
                        .excluded_from
                        .iter()
                        .map(|grant| {
                            let (component, family) =
                                grant.split_once(':').unwrap_or((grant.as_str(), ""));
                            format!("{} ({})", code(component), code(family))
                        })
                        .collect::<Vec<_>>(),
                    ", ",
                    "-",
                ),
                cell(&exclusion.only_writer),
                cell(&exclusion.reason),
            ]
        })
        .collect();
    table(
        &[
            "Key",
            "Root",
            "Denied operations",
            "Excluded from these grants",
            "Only writer",
            "Why",
        ],
        &rows,
    )
}

fn render_unreached(contract: &Contract) -> String {
    let rows: Vec<Vec<String>> = contract
        .families
        .iter()
        .filter_map(|family| {
            family.unreached_writer.as_ref().map(|reason| {
                vec![
                    code(&family.id),
                    code(&family.root),
                    code(&family.prefix),
                    cell(reason),
                ]
            })
        })
        .collect();
    table(
        &[
            "Family",
            "Root",
            "Prefix",
            "Why no deployed component writes it",
        ],
        &rows,
    )
}

/// `(block name, rendered markdown)` for every generated block of the page.
fn page_blocks(contract: &Contract) -> Vec<(&'static str, String)> {
    vec![
        (
            "operations",
            render_terms(&contract.operations, Some(&contract.normative_operations)),
        ),
        ("conditions", render_terms(&contract.conditions, None)),
        ("roots", render_roots(contract)),
        ("components", render_components(contract)),
        ("gates", render_gates(contract)),
        ("families", render_families(contract)),
        ("access", render_access(contract)),
        ("listing", render_listing(contract)),
        ("shared-prefixes", render_shared_prefixes(contract)),
        ("unreached", render_unreached(contract)),
        ("write-exclusions", render_write_exclusions(contract)),
    ]
}

fn block_markers(name: &str) -> (String, String) {
    (
        format!("<!-- generated:storage-access-contract:{name}:begin -->\n"),
        format!("<!-- generated:storage-access-contract:{name}:end -->"),
    )
}

/// Replaces every generated block of `page` with its rendering, failing when a
/// block's markers are missing or repeated.
fn render_page(page: &str, contract: &Contract) -> String {
    let mut out = page.to_string();
    for (name, rendered) in page_blocks(contract) {
        let (begin, end) = block_markers(name);
        assert_eq!(
            out.matches(&begin).count(),
            1,
            "{PAGE} must contain the marker {begin:?} exactly once"
        );
        let start = out.find(&begin).expect("begin marker") + begin.len();
        let stop = start
            + out[start..]
                .find(&end)
                .unwrap_or_else(|| panic!("{PAGE}: {end:?} must follow {begin:?}"));
        out.replace_range(start..stop, &format!("\n{rendered}\n"));
    }
    out
}

// ============================================================================
// Source scanning
// ============================================================================

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("xtask lives under the workspace root")
        .to_path_buf()
}

fn read_repo_file(relative: &str) -> String {
    fs::read_to_string(repo_root().join(relative))
        .unwrap_or_else(|err| panic!("read {relative}: {err}"))
}

const fn is_ident_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Marks every byte of Rust source that is code, as opposed to a comment, a
/// string or a character literal, so item and brace scanning can ignore the
/// text inside them.
fn code_mask(text: &str) -> Vec<bool> {
    let bytes = text.as_bytes();
    let mut mask = vec![true; bytes.len()];
    let mut i = 0;
    while i < bytes.len() {
        let byte = bytes[i];
        let next = bytes.get(i + 1).copied();
        let start = i;
        if byte == b'/' && next == Some(b'/') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
        } else if byte == b'/' && next == Some(b'*') {
            let mut depth = 0usize;
            while i < bytes.len() {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                    if depth == 0 {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
        } else if (byte == b'r' || (byte == b'b' && next == Some(b'r')))
            && (i == 0 || !is_ident_byte(bytes[i - 1]))
            && {
                let mut j = i + if byte == b'b' { 2 } else { 1 };
                while bytes.get(j) == Some(&b'#') {
                    j += 1;
                }
                bytes.get(j) == Some(&b'"')
            }
        {
            i += if byte == b'b' { 2 } else { 1 };
            let mut hashes = 0;
            while bytes[i] == b'#' {
                hashes += 1;
                i += 1;
            }
            i += 1;
            while i < bytes.len() {
                if bytes[i] == b'"' && bytes[i + 1..].iter().take(hashes).all(|b| *b == b'#') {
                    i += 1 + hashes;
                    break;
                }
                i += 1;
            }
        } else if byte == b'"' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'"' {
                i += if bytes[i] == b'\\' { 2 } else { 1 };
            }
            i += 1;
        } else if byte == b'\'' {
            // A character literal, or a lifetime or label (left as code).
            if next == Some(b'\\') {
                // Skip the quote, the backslash and the escaped character.
                i += 3;
                while i < bytes.len() && bytes[i] != b'\'' {
                    i += 1;
                }
                i += 1;
            } else if let Some(ch) = text[i + 1..].chars().next() {
                let after = i + 1 + ch.len_utf8();
                if bytes.get(after) == Some(&b'\'') {
                    i = after + 1;
                } else {
                    i += 1;
                    continue;
                }
            } else {
                i += 1;
                continue;
            }
        } else {
            i += 1;
            continue;
        }
        let end = i.min(bytes.len());
        mask[start..end].fill(false);
    }
    mask
}

/// Index of the delimiter that closes the one at `open`, counting only code.
fn matching_close(bytes: &[u8], mask: &[bool], open: usize) -> Option<usize> {
    let mut depth = 0usize;
    for (index, byte) in bytes.iter().enumerate().skip(open) {
        if !mask[index] {
            continue;
        }
        match byte {
            b'{' | b'(' | b'[' => depth += 1,
            b'}' | b')' | b']' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index);
                }
            }
            _ => {}
        }
    }
    None
}

/// Byte ranges of the bodies of every item named `item` in Rust source `text`:
/// the block of a function that has one, or the initializer of a constant.
fn item_bodies(text: &str, item: Item) -> Vec<(usize, usize)> {
    let (keyword, name) = match item {
        Item::Fn(name) => ("fn", name),
        Item::Const(name) => ("const", name),
    };
    let bytes = text.as_bytes();
    let mask = code_mask(text);
    let mut bodies = Vec::new();
    let mut search = 0;
    while let Some(found) = text[search..].find(name) {
        let start = search + found;
        search = start + name.len();
        let end = start + name.len();
        if !mask[start]
            || (start > 0 && is_ident_byte(bytes[start - 1]))
            || bytes.get(end).copied().is_some_and(is_ident_byte)
        {
            continue;
        }
        let before = text[..start].trim_end();
        let Some(keyword_start) = before.len().checked_sub(keyword.len()) else {
            continue;
        };
        if &before[keyword_start..] != keyword
            || (keyword_start > 0 && is_ident_byte(bytes[keyword_start - 1]))
        {
            continue;
        }
        // Scan the signature (or the constant's type) to the body.
        let mut depth = 0i32;
        let mut index = end;
        let body = loop {
            let Some(&byte) = bytes.get(index) else {
                break None;
            };
            if mask[index] {
                match (item, byte) {
                    (_, b'(' | b'[') => depth += 1,
                    (_, b')' | b']') => depth -= 1,
                    (Item::Fn(_), b'{') if depth == 0 => {
                        break matching_close(bytes, &mask, index).map(|close| (index, close + 1));
                    }
                    (Item::Fn(_), b';') if depth == 0 => break None,
                    (Item::Const(_), b'=') if depth == 0 => {
                        let mut close = index + 1;
                        let mut nesting = 0i32;
                        while let Some(&next) = bytes.get(close) {
                            if mask[close] {
                                match next {
                                    b'{' | b'(' | b'[' => nesting += 1,
                                    b'}' | b')' | b']' => nesting -= 1,
                                    b';' if nesting == 0 => break,
                                    _ => {}
                                }
                            }
                            close += 1;
                        }
                        break Some((index + 1, close));
                    }
                    _ => {}
                }
            }
            index += 1;
        };
        if let Some(range) = body {
            bodies.push(range);
        }
    }
    bodies
}

/// Whether a source file is test-only by its name or location.
fn is_test_source(path: &str) -> bool {
    let mut components: Vec<&str> = path.split('/').collect();
    let file = components.pop().unwrap_or_default();
    components.contains(&"tests")
        || file == "tests.rs"
        || file.ends_with("_tests.rs")
        || file.starts_with("test_")
}

/// Whether a column-0 attribute line gates the next item on `test` alone.
/// `cfg(any(test, ...))` items also build in production and stay scanned.
fn is_test_gate(line: &str) -> bool {
    line.starts_with("#[cfg(test)]") || line.starts_with("#[cfg(all(test,")
}

/// `(line number, line)` of the production code in a rustfmt-formatted
/// source file: comment lines are dropped, and so is every top-level item
/// gated on `test`. A gated item runs from its attributes through the lines
/// that are blank, indented or close a bracket at column 0, which is how
/// rustfmt lays out an item body. Anything unusual stays scanned, so the
/// filter can only report too much, never hide production code.
fn production_lines(text: &str) -> Vec<(usize, &str)> {
    #[derive(PartialEq)]
    enum Skip {
        None,
        Attributes,
        Body,
    }
    if text.lines().any(|line| line.trim() == "#![cfg(test)]") {
        return Vec::new();
    }
    let mut lines = Vec::new();
    let mut skip = Skip::None;
    for (index, line) in text.lines().enumerate() {
        let column_zero = line.chars().next().is_some_and(|c| !c.is_whitespace());
        if skip == Skip::Attributes {
            if column_zero && !line.starts_with("#[") && !line.starts_with("//") {
                skip = Skip::Body;
            }
            continue;
        }
        if skip == Skip::Body && (!column_zero || line.starts_with(['}', ')', ']'])) {
            continue;
        }
        skip = Skip::None;
        if column_zero && is_test_gate(line) {
            skip = Skip::Attributes;
            continue;
        }
        if line.trim_start().starts_with("//") {
            continue;
        }
        lines.push((index + 1, line));
    }
    lines
}

/// `(repo-relative path, text)` of every non-test source file of the
/// deployed crates.
fn deployed_sources() -> Vec<(String, String)> {
    fn walk(dir: &Path, files: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).unwrap_or_else(|err| panic!("read {}: {err}", dir.display()))
        {
            let path = entry.expect("directory entry").path();
            if path.is_dir() {
                walk(&path, files);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                files.push(path);
            }
        }
    }
    let root = repo_root();
    let mut files = Vec::new();
    for krate in DEPLOYED_CRATES {
        walk(&root.join("crates").join(krate).join("src"), &mut files);
    }
    files.sort();
    files
        .into_iter()
        .filter_map(|path| {
            let relative = path
                .strip_prefix(&root)
                .expect("source under the repo")
                .to_str()
                .expect("UTF-8 path")
                .replace('\\', "/");
            if is_test_source(&relative) {
                return None;
            }
            let text = fs::read_to_string(&path)
                .unwrap_or_else(|err| panic!("read {}: {err}", path.display()));
            Some((relative, text))
        })
        .collect()
}

/// Why `anchor` does not hold, or `None` when its needle sits inside the named
/// item, on a production line of a non-test source file.
fn anchor_problem(anchor: &Anchor, cache: &mut BTreeMap<&'static str, String>) -> Option<String> {
    if is_test_source(anchor.file) {
        return Some(format!("{} is a test source", anchor.file));
    }
    let text = cache
        .entry(anchor.file)
        .or_insert_with(|| read_repo_file(anchor.file));
    let bodies = item_bodies(text, anchor.item);
    if bodies.is_empty() {
        return Some(format!(
            "{} has no {} with a body",
            anchor.file,
            anchor.item.label()
        ));
    }
    let production: BTreeSet<usize> = production_lines(text)
        .into_iter()
        .map(|(number, _)| number)
        .collect();
    for (start, end) in bodies {
        let body = &text[start..end];
        let mut from = 0;
        while let Some(found) = body[from..].find(anchor.needle) {
            let at = start + from + found;
            let line = text[..at].matches('\n').count() + 1;
            if production.contains(&line) {
                return None;
            }
            from += found + 1;
        }
    }
    Some(format!(
        "{} {} no longer contains {:?} in production code",
        anchor.file,
        anchor.item.label(),
        anchor.needle
    ))
}

// ============================================================================
// Checks
// ============================================================================

fn bless() -> bool {
    std::env::var(BLESS_ENV).is_ok_and(|value| value == "1")
}

#[test]
#[allow(clippy::too_many_lines)]
fn registry_is_well_formed() {
    let families = registry();
    let mut problems = Vec::new();
    let mut ids = BTreeSet::new();
    let mut components_used = BTreeSet::new();
    let mut gates_used = BTreeSet::new();
    for family in &families {
        let id = family.id;
        if !ids.insert(id) {
            problems.push(format!("{id}: duplicate family id"));
        }
        if family.note.is_empty() || family.key_template.is_empty() {
            problems.push(format!("{id}: needs a key template and a note"));
        }
        if family.prefix.is_empty() && family.root != Root::Table {
            problems.push(format!(
                "{id}: only a table-location family may use an empty prefix"
            ));
        }
        if family.samples.is_empty() {
            problems.push(format!("{id}: needs samples"));
        }
        for sample in &family.samples {
            if !sample.starts_with(&family.prefix) {
                problems.push(format!(
                    "{id}: sample {sample} does not start with {}",
                    family.prefix
                ));
            }
            if sample.starts_with('/') || sample.starts_with("tenant=") {
                problems.push(format!(
                    "{id}: sample {sample} must be relative to its root"
                ));
            }
        }
        let mut entries = BTreeSet::new();
        for access in &family.access {
            components_used.insert(access.component);
            gates_used.extend(access.when.iter().copied());
            if access.ops.is_empty() {
                problems.push(format!("{id}: {:?} has no operations", access.component));
            }
            let unique: BTreeSet<Op> = access.ops.iter().copied().collect();
            if unique.len() != access.ops.len() {
                problems.push(format!("{id}: {:?} repeats an operation", access.component));
            }
            if !entries.insert((access.component, access.when)) {
                problems.push(format!(
                    "{id}: {:?} has two entries enabled by {:?}; merge them",
                    access.component, access.when
                ));
            }
        }
        if family.access.is_empty() && family.unreached.is_none() {
            problems.push(format!("{id}: a family no component touches must say why"));
        }
        for (op, conds) in [
            (Op::Create, family.create),
            (Op::Overwrite, family.overwrite),
        ] {
            if family.uses(op) == conds.is_empty() {
                problems.push(format!(
                    "{id}: declare the {} conditions exactly when a component performs {}",
                    op.id(),
                    op.id()
                ));
            }
        }
        if family.create.contains(&Cond::IfMatch) {
            problems.push(format!("{id}: a create cannot match a version"));
        }
        if family.overwrite.contains(&Cond::IfAbsent) {
            problems.push(format!("{id}: an overwrite cannot require absence"));
        }
        let shows: BTreeSet<Shows> = family.anchors.iter().map(|anchor| anchor.shows).collect();
        if !shows.contains(&Shows::Key) {
            problems.push(format!("{id}: anchor the code that builds its keys"));
        }
        for op in Op::ALL.into_iter().filter(|op| op.normative()) {
            // Legacy binaries can still need this grant during rollout.
            // There is no reservation-delete call site in the current ledger.
            let legacy_reservation_delete = id == "metastore-ledger-sequences" && op == Op::Delete;
            if family.uses(op) && !shows.contains(&Shows::Op(op)) && !legacy_reservation_delete {
                problems.push(format!("{id}: anchor the code that performs {}", op.id()));
            }
        }
        if family.root == Root::Bucket
            && !family
                .anchors
                .iter()
                .any(|anchor| anchor.needle.contains(".backend().clone()"))
        {
            problems.push(format!(
                "{id}: a bucket-root family must anchor the unscoped backend call that reaches it"
            ));
        }
        if let Some(unreached) = &family.unreached {
            if unreached.reason.is_empty() || unreached.confined.is_empty() {
                problems.push(format!(
                    "{id}: an unreached writer needs a reason and confined builders"
                ));
            }
            if family.uses(Op::Create) || family.uses(Op::Overwrite) || family.uses(Op::Delete) {
                problems.push(format!(
                    "{id}: a family whose writer is unreached cannot grant writes"
                ));
            }
        }
    }
    for component in Component::ALL {
        if !components_used.contains(&component) {
            problems.push(format!("{component:?} touches no family"));
        }
    }
    for gate in Gate::ALL {
        if !gates_used.contains(&gate) {
            problems.push(format!("gate {} enables nothing", gate.id()));
        }
    }
    assert!(
        problems.is_empty(),
        "registry problems:\n{}",
        problems.join("\n")
    );
}

#[test]
fn reservation_delete_stays_gated_for_legacy_api_writers() {
    let families = registry();
    let reservations = families
        .iter()
        .find(|family| family.id == "metastore-ledger-sequences")
        .expect("metastore ledger reservation family");
    assert!(matches!(
        reservations.access.as_slice(),
        [
            Access {
                component: Component::Api,
                ops: [Op::Read, Op::List],
                when: [],
                except: [],
            },
            Access {
                component: Component::Api,
                ops: [Op::Create, Op::Delete],
                when: [Gate::UnityCatalog, Gate::ManagedDelta],
                except: [],
            },
            Access {
                component: Component::Bootstrap,
                ops: [Op::Read, Op::List, Op::Create],
                when: [],
                except: [],
            },
        ]
    ));
}

#[test]
fn every_anchor_sits_inside_its_item() {
    let mut cache = BTreeMap::new();
    let mut problems = Vec::new();
    for family in registry() {
        for anchor in &family.anchors {
            if let Some(problem) = anchor_problem(anchor, &mut cache) {
                problems.push(format!("{}: {problem}", family.id));
            }
        }
    }
    for component in Component::ALL {
        if let Some(problem) = anchor_problem(&component.entry(), &mut cache) {
            problems.push(format!("component {}: {problem}", component.id()));
        }
    }
    for gate in Gate::ALL {
        if let Some(problem) = anchor_problem(&gate.anchor(), &mut cache) {
            problems.push(format!("gate {}: {problem}", gate.id()));
        }
    }
    assert!(
        problems.is_empty(),
        "{} anchors no longer hold; update the storage access contract:\n{}",
        problems.len(),
        problems.join("\n")
    );
}

/// Within a root, a component's access to a key is governed by the family with
/// the longest prefix the key starts with among the families that component
/// touches. Families that tie on that prefix must share a declared group.
#[test]
fn ownership_follows_the_longest_prefix_for_each_component() {
    let families = registry();
    let groups = shared_prefix_groups();
    let mut problems = Vec::new();
    let mut exercised = BTreeSet::new();
    for family in &families {
        for component in family.components() {
            for sample in &family.samples {
                let candidates: Vec<&Family> = families
                    .iter()
                    .filter(|other| {
                        other.root == family.root
                            && other.components().contains(&component)
                            && sample.starts_with(&other.prefix)
                    })
                    .collect();
                let longest = candidates
                    .iter()
                    .map(|other| other.prefix.len())
                    .max()
                    .unwrap_or_default();
                let owners: Vec<&str> = candidates
                    .iter()
                    .filter(|other| other.prefix.len() == longest)
                    .map(|other| other.id)
                    .collect();
                if family.prefix.len() < longest {
                    problems.push(format!(
                        "{}: {component:?} reaches sample {sample} through the more specific {owners:?}",
                        family.id
                    ));
                    continue;
                }
                if owners.len() > 1 {
                    let tied: BTreeSet<Option<&str>> = candidates
                        .iter()
                        .filter(|other| other.prefix.len() == longest)
                        .map(|other| other.shared_prefix_group)
                        .collect();
                    match tied.into_iter().collect::<Vec<_>>().as_slice() {
                        [Some(group)] => {
                            exercised.insert(*group);
                        }
                        _ => problems.push(format!(
                            "{}: {component:?} reaches sample {sample} through {owners:?}, which share a prefix without a declared shared-prefix group",
                            family.id
                        )),
                    }
                }
            }
        }
    }
    for group in &groups {
        let members: Vec<&Family> = families
            .iter()
            .filter(|family| family.shared_prefix_group == Some(group.id))
            .collect();
        if members.len() < 2 {
            problems.push(format!("group {} needs at least two families", group.id));
        }
        for member in &members {
            if member.root != group.root || member.prefix != group.prefix {
                problems.push(format!(
                    "group {}: {} is not at {:?} {}",
                    group.id, member.id, group.root, group.prefix
                ));
            }
        }
        if !exercised.contains(group.id) {
            problems.push(format!(
                "group {} is stale: none of its families tie for any component",
                group.id
            ));
        }
    }
    for family in &families {
        if let Some(group) = family.shared_prefix_group
            && !groups.iter().any(|declared| declared.id == group)
        {
            problems.push(format!(
                "{}: unknown shared-prefix group {group}",
                family.id
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "ownership problems:\n{}",
        problems.join("\n")
    );
}

/// List call sites that the contract must keep modeling: the API manifests
/// route and the control-store maintenance inventory.
const KNOWN_LIST_SITES: [(Component, &str, &str, Item); 3] = [
    (
        Component::Api,
        "orchestration-deploy-manifests",
        MANIFEST_ROUTES,
        Item::Fn("list_manifests"),
    ),
    (
        Component::ControlStoreWorker,
        "control-state-kernel",
        MARKING,
        Item::Fn("inventory"),
    ),
    (
        Component::ControlStoreWorker,
        "maintenance-retention-pins",
        MARKING,
        Item::Fn("capture_snapshot"),
    ),
];

/// Components whose protocols are built to need no listing, so a deployment
/// can omit list permission for them. The flow sweeper proves ledger freshness
/// from one exact-key read of the orchestration compaction lock (#337).
const NON_LISTING_COMPONENTS: [Component; 1] = [Component::FlowSweeper];

#[test]
fn listing_is_tied_to_code_that_lists() {
    let families = registry();
    let mut problems = Vec::new();
    for family in &families {
        let anchors: Vec<&Anchor> = family
            .anchors
            .iter()
            .filter(|anchor| anchor.shows == Shows::Op(Op::List))
            .collect();
        if family.uses(Op::List) {
            if !anchors.iter().any(|anchor| anchor.needle.contains("list")) {
                problems.push(format!(
                    "{}: declares a listing but anchors no code that calls a list method",
                    family.id
                ));
            }
        } else if !anchors.is_empty() {
            problems.push(format!(
                "{}: anchors a listing that no component's access declares",
                family.id
            ));
        }
    }
    for (component, family_id, file, item) in KNOWN_LIST_SITES {
        let Some(family) = families.iter().find(|family| family.id == family_id) else {
            problems.push(format!("{family_id}: missing"));
            continue;
        };
        if !family
            .access
            .iter()
            .any(|access| access.component == component && access.ops.contains(&Op::List))
        {
            problems.push(format!("{family_id}: {component:?} must keep its listing"));
        }
        if !family
            .anchors
            .iter()
            .any(|anchor| anchor.file == file && anchor.item == item)
        {
            problems.push(format!(
                "{family_id}: anchor the listing in {file} {}",
                item.label()
            ));
        }
    }
    assert!(
        problems.is_empty(),
        "listing problems:\n{}",
        problems.join("\n")
    );
}

#[test]
fn non_listing_components_list_nothing() {
    let listed: Vec<String> = registry()
        .iter()
        .flat_map(|family| {
            family
                .access
                .iter()
                .filter(|access| {
                    NON_LISTING_COMPONENTS.contains(&access.component)
                        && access.ops.contains(&Op::List)
                })
                .map(move |access| format!("{:?} lists {}", access.component, family.id))
        })
        .collect();
    assert!(
        listed.is_empty(),
        "these components must keep working without list permission:\n{}",
        listed.join("\n")
    );
}

#[test]
fn fixture_is_the_serialized_registry() {
    let expected = fixture_text(&contract());
    let path = repo_root().join(FIXTURE);
    if bless() {
        fs::write(path.as_path(), expected.as_bytes())
            .unwrap_or_else(|err| panic!("write {FIXTURE}: {err}"));
        return;
    }
    let actual = fs::read_to_string(&path).unwrap_or_else(|err| {
        panic!("read {FIXTURE}: {err}; run `{BLESS_ENV}=1 cargo test -p xtask --test storage_access_contract`")
    });
    let parsed: Contract = serde_json::from_str(&actual)
        .unwrap_or_else(|err| panic!("{FIXTURE} does not parse as {SCHEMA}: {err}"));
    assert_eq!(parsed.schema, SCHEMA);
    assert!(
        actual == expected,
        "{FIXTURE} is not the serialized registry; run `{BLESS_ENV}=1 cargo test -p xtask --test storage_access_contract` and review the diff"
    );
}

#[test]
fn guide_page_renders_the_fixture() {
    let contract = if bless() {
        contract()
    } else {
        let text = fs::read_to_string(repo_root().join(FIXTURE))
            .unwrap_or_else(|err| panic!("read {FIXTURE}: {err}"));
        serde_json::from_str(&text)
            .unwrap_or_else(|err| panic!("{FIXTURE} does not parse as {SCHEMA}: {err}"))
    };
    let page = read_repo_file(PAGE);
    let rendered = render_page(&page, &contract);
    if bless() {
        fs::write(repo_root().join(PAGE), rendered.as_bytes())
            .unwrap_or_else(|err| panic!("write {PAGE}: {err}"));
        return;
    }
    assert!(
        rendered == page,
        "{PAGE} does not render {FIXTURE}; run `{BLESS_ENV}=1 cargo test -p xtask --test storage_access_contract` and review the diff"
    );
}

#[test]
fn guide_page_is_linked_and_provider_neutral() {
    let summary = read_repo_file(SUMMARY);
    assert!(
        summary.contains("(./reference/storage-access-contract.md)"),
        "{SUMMARY} must link the storage access contract page"
    );
    let page = read_repo_file(PAGE);
    assert!(
        page.contains("(./storage-access-contract.v1.json)"),
        "{PAGE} must link its fixture"
    );
    let lower = page.to_ascii_lowercase();
    for marker in [
        "terraform",
        "gcloud",
        "arn:aws",
        "iam.gserviceaccount.com",
        "run.app",
        "\"statement\"",
        "\"effect\"",
        "resource \"",
    ] {
        assert!(
            !lower.contains(marker),
            "{PAGE} must stay provider-neutral and policy-free, found {marker:?}"
        );
    }
}

/// Every grant that can create, overwrite or delete keys under a prefix that
/// covers a protected key ([`write_exclusions`]) must exclude that key, and
/// the protected key's own family must have no deployed writer. An `except`
/// entry must name a protected key under its grant's prefix.
#[test]
fn write_grants_exclude_protected_keys() {
    let families = registry();
    let exclusions = write_exclusions();
    let mut problems = Vec::new();
    for exclusion in &exclusions {
        match families.iter().find(|family| family.id == exclusion.family) {
            None => problems.push(format!("{}: no such family", exclusion.family)),
            Some(owner) => {
                if owner.root != exclusion.root || owner.prefix != exclusion.key {
                    problems.push(format!(
                        "{}: the protected key must be the family's exact prefix",
                        owner.id
                    ));
                }
                let writers = owner
                    .access
                    .iter()
                    .filter(|access| access.writes())
                    .collect::<Vec<_>>();
                let valid = if exclusion.offline_create {
                    matches!(writers.as_slice(), [access] if matches!(access.component, Component::Bootstrap | Component::CatalogProvisioner) && access.ops == [Op::Read, Op::Create] && owner.create == CREATE_ONLY)
                } else {
                    writers.is_empty() && owner.unreached.is_some()
                };
                if !valid {
                    problems.push(format!(
                        "{}: a protected family has only its explicitly allowed offline grants",
                        owner.id
                    ));
                }
            }
        }
        for family in &families {
            if family.id == exclusion.family
                || family.root != exclusion.root
                || !exclusion.key.starts_with(family.prefix.as_str())
            {
                continue;
            }
            for access in family.access.iter().filter(|access| access.writes()) {
                if !access.except.contains(&exclusion.key) {
                    problems.push(format!(
                        "{} on {} (prefix {:?}) can write the protected key {:?}; add .except(&[..])",
                        access.component.id(),
                        family.id,
                        family.prefix,
                        exclusion.key
                    ));
                }
            }
        }
    }
    for family in &families {
        for access in &family.access {
            for key in access.except {
                let known = exclusions.iter().any(|exclusion| {
                    exclusion.key == *key
                        && exclusion.root == family.root
                        && key.starts_with(family.prefix.as_str())
                });
                if !known {
                    problems.push(format!(
                        "{} on {} excludes {key:?}, which is not a protected key under its prefix",
                        access.component.id(),
                        family.id
                    ));
                }
            }
        }
    }
    assert!(problems.is_empty(), "{}", problems.join("\n"));
}

/// Defense in depth for the protected format-capability marker: the marker
/// writer is compiled only with `arco-catalog`'s `format-marker-admin` feature
/// (or in that crate's own tests). Only dev-dependencies enable the feature.
/// The normal build of every workspace package with a binary target, alone
/// or all together, with any of their own features, never selects it
/// (checked with `cargo tree -e no-dev`), and the release image builds only
/// those packages with their own features (never `--workspace` or
/// `--all-features`), so no released binary can call the normal marker publisher.
/// The narrower orphan recovery writer has its own dispatch and grant checks. Test builds, and a `--workspace --all-features` build
/// (which turns on `arco-catalog`'s own features), do select it. The
/// unreached-writer confinement below also keeps production code from
/// calling it outside `authz/formats.rs`.
#[test]
fn the_normal_marker_writer_is_not_compiled_into_runtime_binaries() {
    const FEATURE: &str = "format-marker-admin";
    let formats = read_repo_file(AUTHZ_FORMATS);
    let writer = formats
        .find("pub async fn publish_format_marker(")
        .expect("the marker writer");
    let before = formats[..writer].trim_end();
    assert!(
        before.ends_with(&format!("#[cfg(any(test, feature = \"{FEATURE}\"))]")),
        "{AUTHZ_FORMATS}: publish_format_marker must be gated on the {FEATURE} feature"
    );

    let mut problems = Vec::new();
    for dir in ["crates", "tools"] {
        let entries = fs::read_dir(repo_root().join(dir)).expect("read the crate directory");
        for entry in entries {
            let manifest = entry.expect("entry").path().join("Cargo.toml");
            let Ok(text) = fs::read_to_string(&manifest) else {
                continue;
            };
            let name = manifest
                .strip_prefix(repo_root())
                .unwrap_or(&manifest)
                .display()
                .to_string();
            let mut section = String::new();
            for line in text.lines() {
                let trimmed = line.trim();
                if trimmed.starts_with('[') {
                    section = trimmed.to_string();
                    continue;
                }
                if !trimmed.contains(FEATURE) || trimmed.starts_with('#') {
                    continue;
                }
                let dev = section == "[dev-dependencies]"
                    || (section.starts_with("[target.") && section.ends_with(".dev-dependencies]"));
                let definition = name == "crates/arco-catalog/Cargo.toml"
                    && section == "[features]"
                    && trimmed.starts_with(&format!("{FEATURE} ="));
                if !dev && !definition {
                    problems.push(format!("{name} {section}: {trimmed}"));
                }
            }
        }
    }
    assert!(
        problems.is_empty(),
        "only dev-dependencies may enable {FEATURE}:\n{}",
        problems.join("\n")
    );

    // The normal build of every package with a binary target.
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let metadata = std::process::Command::new(&cargo)
        .current_dir(repo_root())
        .args(["metadata", "--format-version", "1", "--no-deps", "--locked"])
        .output()
        .expect("cargo metadata");
    assert!(metadata.status.success(), "cargo metadata failed");
    let metadata: serde_json::Value =
        serde_json::from_slice(&metadata.stdout).expect("cargo metadata JSON");
    let runtime_packages: Vec<String> = metadata["packages"]
        .as_array()
        .expect("packages")
        .iter()
        .filter(|package| {
            package["name"] != "xtask"
                && package["targets"].as_array().is_some_and(|targets| {
                    targets.iter().any(|target| {
                        target["kind"]
                            .as_array()
                            .is_some_and(|kinds| kinds.iter().any(|kind| kind == "bin"))
                    })
                })
        })
        .filter_map(|package| package["name"].as_str().map(str::to_string))
        .collect();
    assert!(
        runtime_packages.iter().any(|name| name == "arco-api"),
        "the runtime binaries include arco-api: {runtime_packages:?}"
    );
    let mut selections: Vec<Vec<String>> = runtime_packages
        .iter()
        .map(|package| vec![package.clone()])
        .collect();
    // The release image builds the binary packages together.
    selections.push(runtime_packages.clone());
    for packages in &selections {
        let package = packages.join(" ");
        for features in [None, Some("--all-features")] {
            let mut tree = std::process::Command::new(&cargo);
            tree.current_dir(repo_root()).arg("tree");
            for name in packages {
                tree.args(["-p", name]);
            }
            tree.args([
                "-e",
                "no-dev",
                "-f",
                "{p} [{f}]",
                "--prefix",
                "none",
                "--locked",
            ]);
            if let Some(flag) = features {
                tree.arg(flag);
            }
            let output = tree.output().expect("cargo tree");
            assert!(output.status.success(), "cargo tree -p {package} failed");
            let text = String::from_utf8_lossy(&output.stdout);
            let selected: Vec<&str> = text
                .lines()
                .filter(|line| line.starts_with("arco-catalog ") && line.contains(FEATURE))
                .collect();
            assert!(
                selected.is_empty(),
                "the normal build of {package} ({features:?}) selects {FEATURE}: {selected:?}"
            );
        }
    }

    // The release image builds packages with their own features only.
    let dockerfile = read_repo_file("Dockerfile");
    for line in dockerfile.lines().filter(|line| line.contains(" build ")) {
        assert!(
            !line.contains("--workspace") && !line.contains("--all-features"),
            "Dockerfile builds with workspace-wide features, which select {FEATURE}: {line}"
        );
    }
    assert!(
        dockerfile.contains("cargo auditable build --release --locked ${package_args}"),
        "Dockerfile: the release build must select its packages explicitly"
    );
}

/// Only the offline subcommand may request filler repair from deployed code.
#[test]
fn filler_repair_is_confined_to_the_offline_command() {
    let mut callers = Vec::new();
    for (path, source) in deployed_sources() {
        if production_lines(&source).iter().any(|(_, line)| {
            line.contains("repair_slots")
                && !line.trim_start().starts_with("pub async fn repair_slots")
        }) {
            callers.push(path);
        }
    }
    assert_eq!(callers, ["crates/arco-api/src/ledger_repair.rs"]);
}

/// The deployed serving role cannot reach the exact recovery-marker writer.
#[test]
fn recovery_marker_is_confined_to_the_offline_bootstrap_command() {
    for (needle, owner) in [
        ("put_exact(FORMAT_MARKER_PATH", ORPHAN),
        (".recover_orphaned_metastore(", API_BOOTSTRAP),
        (".bootstrap_metastore(", API_BOOTSTRAP),
    ] {
        let callers = deployed_sources()
            .into_iter()
            .filter_map(|(path, source)| {
                production_lines(&source)
                    .iter()
                    .any(|(_, line)| line.contains(needle))
                    .then_some(path)
            })
            .collect::<Vec<_>>();
        assert_eq!(callers, [owner], "{needle}");
    }
}

#[test]
fn offline_grants_exclude_activation_identity_writes_and_governance_deletes() {
    let families = registry();
    for family in &families {
        for access in family
            .access
            .iter()
            .filter(|access| access.component == Component::Bootstrap)
        {
            if access.ops.contains(&Op::Delete) {
                assert_eq!(family.prefix, "decision-audit/v1/probes/");
            }
            if family.root == Root::TenantIdentity
                || family.prefix == LEDGER_PROTOCOL_ACTIVATION_PATH
            {
                assert_eq!(access.ops, [Op::Read]);
            }
        }
    }
}

/// A family whose writer no deployed component reaches must stay that way: its
/// builders may appear in production code only in the files that own the
/// unreached writer (or only read its records). Without this, a writer that a
/// deployed binary starts to reach ships with no access in the contract.
#[test]
fn unreached_writers_stay_unreached() {
    let sources = deployed_sources();
    assert!(
        sources.len() >= 100,
        "expected the deployed crates' sources, found {}",
        sources.len()
    );
    let production: Vec<(&str, Vec<(usize, &str)>)> = sources
        .iter()
        .map(|(path, text)| (path.as_str(), production_lines(text)))
        .collect();

    let mut problems = Vec::new();
    for family in registry() {
        let Some(unreached) = &family.unreached else {
            continue;
        };
        for (needle, owners) in unreached.confined {
            if !sources.iter().any(|(_, text)| text.contains(needle)) {
                problems.push(format!(
                    "{}: {needle:?} appears nowhere in the deployed crates; confine a builder that exists",
                    family.id
                ));
            }
            for (path, lines) in &production {
                let uses: Vec<usize> = lines
                    .iter()
                    .filter(|(_, line)| line.contains(needle))
                    .map(|(number, _)| *number)
                    .collect();
                if owners.contains(path) {
                    if uses.is_empty() {
                        problems.push(format!(
                            "{}: {path} is listed as an owner of {needle:?} but no longer uses it",
                            family.id
                        ));
                    }
                } else if let Some(line) = uses.first() {
                    problems.push(format!(
                        "{}: registered as unreached ({}), but {path}:{line} uses {needle:?}; register the access, or list the file as an owner with a reason",
                        family.id, unreached.reason
                    ));
                }
            }
        }
    }
    assert!(
        problems.is_empty(),
        "unreached-writer claims no longer hold:\n{}",
        problems.join("\n")
    );
}

#[test]
fn builder_constants_match_the_registry() {
    // Builder-backed prefixes depend on these constants, so a layout change
    // reaches the registry.
    assert_eq!(
        format!("{}/", arco_catalog::idempotency::CATALOG_IDEMPOTENCY_PREFIX),
        "_catalog/idempotency/"
    );
    assert_eq!(
        format!("{}/", FlowPaths::ORCHESTRATION_STATE_PREFIX),
        "state/orchestration/"
    );
    assert_eq!(
        format!("{}/", FlowPaths::ORCHESTRATION_LEDGER_PREFIX),
        "ledger/orchestration/"
    );
    assert_eq!(format!("{}/", ControlPlaneTxPaths::PREFIX), "transactions/");
    assert_eq!(CONTROL_STATE_OBJECT_PREFIX, "control/");
    assert!(CATALOG_AUDIT_PROJECTION_PREFIX.starts_with(CONTROL_STATE_OBJECT_PREFIX));
    assert_eq!(
        RETENTION_MUTATION_EPOCH_PATH,
        "retention/coordination/mutation-epoch.json"
    );
}

#[test]
fn item_scanner_finds_bodies_and_ignores_strings_and_comments() {
    let text = r####"
// fn ghost() { needle_comment }
/* fn ghost() { needle_block /* nested } */ } */
trait Store {
    fn target(&self) -> u8;
}
impl Store for Thing {
    pub(crate) async fn target(&self, value: [u8; 4]) -> Result<(), Error>
    where
        T: Fn(&str) -> bool,
    {
        let brace = '{';
        let quote = '\'';
        let text = "} fn target() {";
        let raw = r#"}" }"#;
        let lifetime: &'static str = "x";
        needle_inside
    }
}
fn target_suffix() { needle_other }
const TARGET: &str = "needle_const";
"####;
    let bodies = item_bodies(text, Item::Fn("target"));
    assert_eq!(
        bodies.len(),
        1,
        "only the impl method has a body: {bodies:?}"
    );
    let body = &text[bodies[0].0..bodies[0].1];
    assert!(body.contains("needle_inside"), "{body}");
    assert!(!body.contains("needle_other"), "{body}");
    assert!(item_bodies(text, Item::Fn("ghost")).is_empty());
    let consts = item_bodies(text, Item::Const("TARGET"));
    assert_eq!(consts.len(), 1);
    assert!(text[consts[0].0..consts[0].1].contains("needle_const"));
    assert!(item_bodies(text, Item::Const("TARGE")).is_empty());
}

#[test]
fn production_line_filter_skips_only_test_gated_items() {
    let text = "\
fn kept_a() { needle_a }
#[cfg(test)]
// A comment between the gate and the item.
#[allow(clippy::too_many_lines)]
mod tests {
    fn skipped() { needle_b }

    const RAW: &str = \"}\";
}
#[cfg(test)]
use crate::needle_c;
#[cfg(any(test, feature = \"gcp\"))]
fn kept_d() { needle_d }
#[cfg(all(test, feature = \"test-utils\"))]
fn skipped_e() {
    needle_e
}
fn kept_f() {
    // needle_f
    needle_g
}
";
    let lines = production_lines(text);
    let kept: Vec<&str> = lines.iter().map(|(_, line)| *line).collect();
    let joined = kept.join("\n");
    for needle in ["needle_a", "needle_d", "needle_g"] {
        assert!(
            joined.contains(needle),
            "{needle} is production code: {kept:?}"
        );
    }
    for needle in ["needle_b", "needle_c", "needle_e", "needle_f"] {
        assert!(
            !joined.contains(needle),
            "{needle} is test code or a comment: {kept:?}"
        );
    }
    assert!(
        lines.contains(&(13, "fn kept_d() { needle_d }")),
        "line numbers are 1-based: {lines:?}"
    );
    assert!(production_lines("#![cfg(test)]\nfn f() { needle }\n").is_empty());

    assert!(is_test_source(
        "crates/arco-api/src/routes/delta/probe_tests.rs"
    ));
    assert!(is_test_source(
        "crates/arco-catalog/src/state_store/control_mvp/maintenance/tests.rs"
    ));
    assert!(!is_test_source(
        "crates/arco-catalog/src/state_store/control_mvp/maintenance.rs"
    ));
}

/// Crash points exist only for recovery qualification. No manifest may enable
/// the `fault-injection` feature except the two feature definitions, and no
/// image build file may name it, so no release build can select it.
#[test]
fn fault_injection_is_never_enabled_by_a_manifest_or_image_build() {
    const FEATURE: &str = "fault-injection";
    let mut problems = Vec::new();
    for dir in ["crates", "tools"] {
        for entry in fs::read_dir(repo_root().join(dir)).expect("read the crate directory") {
            let manifest = entry.expect("entry").path().join("Cargo.toml");
            let Ok(text) = fs::read_to_string(&manifest) else {
                continue;
            };
            let name = manifest
                .strip_prefix(repo_root())
                .unwrap_or(&manifest)
                .display()
                .to_string();
            let mut section = String::new();
            for line in text.lines() {
                let trimmed = line.trim();
                if trimmed.starts_with('[') {
                    section = trimmed.to_string();
                }
                if !trimmed.contains(FEATURE) || trimmed.starts_with('#') {
                    continue;
                }
                let definition = section == "[features]"
                    && trimmed.starts_with(&format!("{FEATURE} ="))
                    && matches!(
                        name.as_str(),
                        "crates/arco-catalog/Cargo.toml" | "crates/arco-api/Cargo.toml"
                    );
                if !definition {
                    problems.push(format!("{name} {section}: {trimmed}"));
                }
            }
        }
    }
    for file in [
        "Dockerfile",
        "Dockerfile.local-uat",
        "docker/Dockerfile",
        "Dockerfile.release",
    ] {
        if let Ok(text) = fs::read_to_string(repo_root().join(file))
            && text.contains(FEATURE)
        {
            problems.push(format!("{file} names {FEATURE}"));
        }
    }
    assert!(
        problems.is_empty(),
        "{FEATURE} may only be defined, never enabled:\n{}",
        problems.join("\n")
    );
}
