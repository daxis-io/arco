//! The exact Arco read path (the oracle) and the controlled single-writer
//! catalog fixture that pins the revision feed.
//!
//! The oracle is the state store's retained reader, `read_at(token)`: it
//! resolves the exact manifest a [`StateToken`] names, independent of the
//! current head. The catalog API's `get_table` reads the current head and is
//! never used as an oracle here.
//!
//! The catalog projection audit outbox is not a change feed and the probe
//! never reads it. The revision feed is the fixture itself: one writer, no
//! projection drain (a no-op notifier), and every mutation bracketed by the
//! state tokens pinned immediately before and after it.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arco_catalog::{
    ArcoStateAdmin as _, ArcoStateReader, CatalogError, CatalogProjectionNotifier,
    ControlCatalogAuthority, ControlMvpStateStore, DurableAuthorityBinding,
    DurableMaintenanceWorker, MaintenanceStatus, ProjectionIntentV1, RegisterTableInSchemaRequest,
    ScanRequest, StateScope, StateToken, Table, WriteOptions,
};
use arco_core::{MemoryBackend, ScopedStorage};

use crate::ProbeError;
use crate::keys::{
    TableRow, decode_index_id, decode_table_name, table_name_index_key, table_name_index_prefix,
    table_object_key,
};

/// One name-index entry with its validated row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexedRow {
    /// Exact authority name-index key.
    pub index_key: Vec<u8>,
    /// Decoded table name.
    pub name: String,
    /// Validated row.
    pub row: TableRow,
}

/// Exact, token-pinned reads of the real control-plane state store.
#[derive(Clone)]
pub struct ArcoOracle {
    store: ControlMvpStateStore,
    scope: StateScope,
}

impl ArcoOracle {
    /// Opens a state-store handle for `scope` on `storage`.
    ///
    /// # Errors
    ///
    /// Returns store construction (scope validation) errors.
    pub fn open(storage: &ScopedStorage, scope: &StateScope) -> Result<Self, ProbeError> {
        Ok(Self {
            store: ControlMvpStateStore::new(storage.clone(), scope.clone())?,
            scope: scope.clone(),
        })
    }

    /// The state scope this oracle reads.
    pub const fn scope(&self) -> &StateScope {
        &self.scope
    }

    /// Current authority head.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn current_token(&self) -> Result<StateToken, ProbeError> {
        Ok(self.store.current_state_token().await?)
    }

    /// Opens the retained reader at exactly `token`.
    ///
    /// # Errors
    ///
    /// Returns authority errors, including the scope-mismatch validation error
    /// for a token of another scope.
    pub async fn reader_at(
        &self,
        token: &StateToken,
    ) -> Result<Box<dyn ArcoStateReader>, ProbeError> {
        Ok(self.store.read_at(token.clone()).await?)
    }

    /// Exact lookup of `name` under `schema_id` at `token`.
    ///
    /// # Errors
    ///
    /// Returns authority errors or a row that disagrees with its index entry.
    pub async fn lookup_at(
        &self,
        token: &StateToken,
        schema_id: &str,
        name: &str,
    ) -> Result<Option<TableRow>, ProbeError> {
        let reader = self.reader_at(token).await?;
        lookup_with(reader.as_ref(), schema_id, name).await
    }

    /// Every table under `schema_id` at `token`, validated.
    ///
    /// # Errors
    ///
    /// Returns authority errors, keys that do not round-trip through the
    /// probe's key encoding, or rows that disagree with their index entry.
    pub async fn scan_tables_at(
        &self,
        token: &StateToken,
        schema_id: &str,
    ) -> Result<Vec<IndexedRow>, ProbeError> {
        let reader = self.reader_at(token).await?;
        scan_tables_with(reader.as_ref(), schema_id).await
    }
}

/// Lookup through an already opened retained reader.
///
/// # Errors
///
/// Returns authority errors or a row that disagrees with its index entry.
pub async fn lookup_with(
    reader: &dyn ArcoStateReader,
    schema_id: &str,
    name: &str,
) -> Result<Option<TableRow>, ProbeError> {
    let Some(id) = reader.get(&table_name_index_key(schema_id, name)).await? else {
        return Ok(None);
    };
    let id = decode_index_id(&id)?;
    let row = reader
        .get(&table_object_key(&id))
        .await?
        .ok_or_else(|| ProbeError::Invariant(format!("index entry {name} -> {id} has no row")))?;
    TableRow::decode_for(row, schema_id, name, &id).map(Some)
}

/// Full scan of one schema's table name index through a retained reader.
///
/// # Errors
///
/// See [`ArcoOracle::scan_tables_at`].
pub async fn scan_tables_with(
    reader: &dyn ArcoStateReader,
    schema_id: &str,
) -> Result<Vec<IndexedRow>, ProbeError> {
    let prefix = table_name_index_prefix(schema_id);
    let mut request = ScanRequest::new(&prefix);
    let mut rows = Vec::new();
    loop {
        let page = reader.scan(request).await?;
        for entry in page.entries() {
            let key = entry.key().to_vec();
            let name = decode_table_name(schema_id, &key).ok_or_else(|| {
                ProbeError::Invariant(format!("name-index key does not round-trip: {key:?}"))
            })?;
            let id = decode_index_id(entry.value().bytes())?;
            let row = reader.get(&table_object_key(&id)).await?.ok_or_else(|| {
                ProbeError::Invariant(format!("index entry {name} -> {id} has no row"))
            })?;
            rows.push(IndexedRow {
                index_key: key,
                row: TableRow::decode_for(row, schema_id, &name, &id)?,
                name,
            });
        }
        let Some(continuation) = page.continuation().cloned() else {
            return Ok(rows);
        };
        request = ScanRequest::new(&prefix).with_token(continuation);
    }
}

/// Post-commit notifier that does nothing, so no projection drain commits to
/// the catalog domain behind the fixture's back.
struct NoopNotifier;

impl CatalogProjectionNotifier for NoopNotifier {
    fn notify(&self, _intent: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

/// One authoritative revision advance: the tokens pinned immediately before
/// and after a single fixture mutation, and the table names it touched.
#[derive(Debug, Clone)]
pub struct RevisionAdvance {
    /// Head pinned immediately before the mutation.
    pub pre: StateToken,
    /// Head pinned immediately after the mutation.
    pub post: StateToken,
    /// Table names (under the fixture schema) whose index entry may differ.
    pub touched_names: Vec<String>,
}

/// One rename with its pinned tokens.
#[derive(Debug, Clone)]
pub struct PinnedRename {
    /// The revision advance.
    pub advance: RevisionAdvance,
    /// What `rename_table` returned (a `Table`, not a token).
    pub table: Table,
}

/// Controlled single-writer catalog over a scoped in-memory backend.
pub struct CatalogFixture {
    /// Scoped storage shared by the authority, the oracle and maintenance.
    pub storage: ScopedStorage,
    /// Catalog state scope.
    pub scope: StateScope,
    /// The real control/v1 catalog authority (format 9 production path).
    pub authority: ControlCatalogAuthority,
    /// Oracle over a separate state-store handle on the same storage.
    pub oracle: ArcoOracle,
    /// Catalog name.
    pub catalog: String,
    /// Schema name.
    pub schema: String,
    /// Schema stable id.
    pub schema_id: String,
    maintenance: DurableMaintenanceWorker,
    commits_since_maintenance: AtomicU64,
    maintenance_runs: AtomicU64,
}

impl CatalogFixture {
    /// Creates the authority on a fresh `MemoryBackend` and commits one
    /// catalog and one schema.
    ///
    /// # Errors
    ///
    /// Returns authority construction or commit errors.
    pub async fn new(tenant: &str, workspace: &str) -> Result<Self, ProbeError> {
        let storage = ScopedStorage::new(Arc::new(MemoryBackend::new()), tenant, workspace)?;
        let scope = StateScope::new(tenant, workspace, "catalog");
        let authority = ControlCatalogAuthority::new(storage.clone(), scope.clone())?
            .with_projection_notifier(Arc::new(NoopNotifier));
        let oracle = ArcoOracle::open(&storage, &scope)?;
        let maintenance = DurableMaintenanceWorker::new(
            storage.clone(),
            scope.clone(),
            DurableAuthorityBinding::new([0x5d; 32]),
        )?;
        let catalog = "probe".to_string();
        let schema = "hot".to_string();
        authority
            .create_catalog(&catalog, None, WriteOptions::default())
            .await?;
        let created = authority
            .create_schema(&catalog, &schema, None, WriteOptions::default())
            .await?;
        Ok(Self {
            storage,
            scope,
            authority,
            oracle,
            catalog,
            schema,
            schema_id: created.id,
            maintenance,
            commits_since_maintenance: AtomicU64::new(2),
            maintenance_runs: AtomicU64::new(0),
        })
    }

    /// Current authority head.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn token(&self) -> Result<StateToken, ProbeError> {
        self.oracle.current_token().await
    }

    /// Registers one table (one authority commit) without maintenance.
    ///
    /// # Errors
    ///
    /// Returns authority commit errors.
    pub async fn register(&self, name: &str) -> Result<Table, ProbeError> {
        let table = self
            .authority
            .register_table_in_schema(
                &self.catalog,
                &self.schema,
                RegisterTableInSchemaRequest {
                    name: name.to_string(),
                    description: Some(format!("probe table {name}")),
                    location: Some(format!("memory://probe/{name}")),
                    format: Some("delta".to_string()),
                    table_type: Some("EXTERNAL".to_string()),
                    properties: None,
                    columns: Vec::new(),
                },
                WriteOptions::default(),
            )
            .await?;
        self.commits_since_maintenance
            .fetch_add(1, Ordering::SeqCst);
        Ok(table)
    }

    /// Registers one table and pins the tokens around the commit.
    ///
    /// # Errors
    ///
    /// Returns authority errors, or an invariant error if the commit did not
    /// advance the logical sequence by exactly one.
    pub async fn register_pinned(&self, name: &str) -> Result<RevisionAdvance, ProbeError> {
        let pre = self.token().await?;
        self.register(name).await?;
        let post = self.token().await?;
        require_single_step(&pre, &post)?;
        Ok(RevisionAdvance {
            pre,
            post,
            touched_names: vec![name.to_string()],
        })
    }

    /// Registers tables one commit at a time, running layout maintenance
    /// whenever the authority requests it (16 L0 segments), so seeding never
    /// reaches the 32-segment write backpressure.
    ///
    /// # Errors
    ///
    /// Returns authority commit or maintenance errors.
    pub async fn seed_tables(&self, names: &[String]) -> Result<Vec<Table>, ProbeError> {
        let mut tables = Vec::with_capacity(names.len());
        for name in names {
            tables.push(self.register(name).await?);
            self.maintain_if_requested().await?;
        }
        Ok(tables)
    }

    /// Renames one table with the head pinned immediately before and after.
    ///
    /// `rename_table` returns the renamed `Table`, not a state token, so the
    /// tokens come from `current_state_token` around the call. This is sound
    /// only because the fixture is the single writer.
    ///
    /// # Errors
    ///
    /// Returns authority errors, or an invariant error if the commit did not
    /// advance the logical sequence by exactly one.
    pub async fn rename_pinned(&self, old: &str, new: &str) -> Result<PinnedRename, ProbeError> {
        let pre = self.token().await?;
        let table = self
            .authority
            .rename_table(
                &self.catalog,
                &self.schema,
                old,
                new,
                WriteOptions::default(),
            )
            .await?;
        let post = self.token().await?;
        self.commits_since_maintenance
            .fetch_add(1, Ordering::SeqCst);
        require_single_step(&pre, &post)?;
        Ok(PinnedRename {
            advance: RevisionAdvance {
                pre,
                post,
                touched_names: vec![old.to_string(), new.to_string()],
            },
            table,
        })
    }

    /// Runs one layout-maintenance job to publication if the authority has
    /// requested one. Returns whether a job published.
    ///
    /// Publication keeps the logical sequence and installs a new manifest id.
    ///
    /// # Errors
    ///
    /// Returns maintenance errors.
    pub async fn maintain_if_requested(&self) -> Result<bool, ProbeError> {
        let now = chrono::Utc::now();
        let Some(plan) = self.maintenance.prepare_at(now).await? else {
            return Ok(false);
        };
        let job = plan.job_id().clone();
        let mut progress = self.maintenance.start_at(&plan, now).await?;
        for _ in 0..512 {
            if progress.status == MaintenanceStatus::Active {
                progress = self.maintenance.advance_at(&job, now).await?;
                continue;
            }
            match self.maintenance.publish_at(&job, now).await {
                Ok(Some(_)) => {
                    self.commits_since_maintenance.store(0, Ordering::SeqCst);
                    self.maintenance_runs.fetch_add(1, Ordering::SeqCst);
                    return Ok(true);
                }
                Ok(None) | Err(CatalogError::CasFailed { .. }) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Err(ProbeError::Invariant(
            "layout maintenance did not publish within 512 steps".to_string(),
        ))
    }

    /// Commits since the last maintenance publication (an upper bound on the
    /// L0 suffix the exact read path walks).
    pub fn commits_since_maintenance(&self) -> u64 {
        self.commits_since_maintenance.load(Ordering::SeqCst)
    }

    /// Maintenance publications run by this fixture.
    pub fn maintenance_runs(&self) -> u64 {
        self.maintenance_runs.load(Ordering::SeqCst)
    }

    /// A fresh state-store handle on the same storage (cold read cache).
    ///
    /// # Errors
    ///
    /// Returns store construction errors.
    pub fn fresh_oracle(&self) -> Result<ArcoOracle, ProbeError> {
        ArcoOracle::open(&self.storage, &self.scope)
    }
}

fn require_single_step(pre: &StateToken, post: &StateToken) -> Result<(), ProbeError> {
    if post.scope() != pre.scope() || post.logical_sequence() != pre.logical_sequence() + 1 {
        return Err(ProbeError::Invariant(format!(
            "fixture commit was not a single contiguous step: {} -> {}",
            pre.logical_sequence(),
            post.logical_sequence()
        )));
    }
    Ok(())
}
