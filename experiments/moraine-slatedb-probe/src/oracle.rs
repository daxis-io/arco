//! The exact Arco read path (the oracle) and the controlled single-writer
//! catalog fixture that pins the revision feed.
//!
//! The oracle is the state store's retained reader, `read_at(token)`: it
//! resolves the exact manifest a [`StateToken`] names, independent of the
//! current head. The catalog API's `get_table` reads the current head and is
//! never used as an oracle here.
//!
//! The catalog projection audit outbox is not a change feed and the probe
//! never reads it. The revision feed is the fixture itself: one in-process
//! lock around every mutation, no projection drain (a no-op notifier), and
//! every mutation bracketed by the state tokens pinned immediately before and
//! after it, issued as an opaque [`RevisionAdvance`].
//!
//! # Single-writer assumption
//!
//! Only the fixture may write the authority while it is in use, layout
//! maintenance included (the fixture runs maintenance inside its lock). The
//! fixture compares the full current head (scope, sequence and manifest id)
//! with the head it last published when it pins `pre`, so it detects outside
//! drift that is already visible at that moment. It cannot detect a
//! same-sequence republish, such as an outside layout-maintenance
//! publication, that lands after that check and before its catalog mutation
//! (or before it pins `post`). The mutation then commits on top of the
//! republished manifest, `post` is still exactly one sequence after `pre`,
//! and the issued advance claims `pre -> post` although `post`'s parent is
//! the republished manifest, not `pre`. A projection applying it would record
//! `pre`'s manifest in its lineage as an ancestor of `post`, which is false:
//! `AtLeast(pre)` reads would be admitted on ancestry that does not exist,
//! and if the republish were not layout-only the rows would be applied
//! against the wrong parent. An outside commit that advances the sequence in
//! that window is caught by the one-step check on `post`, but only after the
//! fixture's own commit has landed.
//!
//! A production design would need commit evidence that names the exact
//! parent manifest, or a conditional publication that commits only if the
//! head is still exactly `pre`. The probe has neither and makes no
//! multi-writer or concurrent-write detection claim.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arco_catalog::{
    ArcoStateAdmin as _, ArcoStateReader, CatalogError, CatalogProjectionNotifier,
    ControlCatalogAuthority, ControlMvpStateStore, DurableAuthorityBinding,
    DurableMaintenanceWorker, MaintenanceStatus, ProjectionIntentV1, RegisterTableInSchemaRequest,
    ScanRequest, StateScope, StateToken, Table, WriteOptions,
};
use arco_core::storage::StorageBackend;
use arco_core::{MemoryBackend, ScopedStorage};
use tokio::sync::{Mutex, MutexGuard};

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

/// One authoritative revision advance, issued only by [`CatalogFixture`].
///
/// It binds, inseparably, the head the fixture pinned immediately before one
/// mutation under its lock (after checking it is exactly the head the
/// fixture last published), the head pinned immediately after it, and every
/// table name that mutation can change. The fixture derives the names from
/// the mutation itself: a rename touches its old and its new name, a
/// registration its one name. That `post` descends from `pre` holds only
/// under the single-writer assumption described in the module docs.
///
/// The fields are private and there is no public constructor or setter, so
/// a caller can neither forge an advance, substitute its pre token, nor drop
/// a touched name. Each of these fails to compile only because the fields
/// are private (with public fields all three compile):
///
/// ```compile_fail
/// use moraine_slatedb_probe::oracle::RevisionAdvance;
/// fn forge(pre: arco_catalog::StateToken, post: arco_catalog::StateToken) -> RevisionAdvance {
///     RevisionAdvance { pre, post, touched_names: Vec::new() }
/// }
/// ```
///
/// ```compile_fail
/// use moraine_slatedb_probe::oracle::RevisionAdvance;
/// fn substitute(advance: &mut RevisionAdvance, stale: arco_catalog::StateToken) {
///     advance.pre = stale;
/// }
/// ```
///
/// ```compile_fail
/// use moraine_slatedb_probe::oracle::RevisionAdvance;
/// fn omit(advance: &mut RevisionAdvance) {
///     advance.touched_names.retain(|name| name != "orders_v2");
/// }
/// ```
///
/// Reading an issued advance compiles:
///
/// ```
/// use moraine_slatedb_probe::oracle::RevisionAdvance;
/// fn describe(advance: &RevisionAdvance) -> (&arco_catalog::StateToken, u64, usize) {
///     (
///         advance.pre(),
///         advance.post().logical_sequence(),
///         advance.touched_names().len(),
///     )
/// }
/// let _ = describe;
/// ```
#[derive(Debug, Clone)]
pub struct RevisionAdvance {
    pre: StateToken,
    post: StateToken,
    touched_names: Vec<String>,
}

impl RevisionAdvance {
    /// Head pinned immediately before the mutation.
    pub const fn pre(&self) -> &StateToken {
        &self.pre
    }

    /// Head pinned immediately after the mutation.
    pub const fn post(&self) -> &StateToken {
        &self.post
    }

    /// Every table name (under the fixture schema) the mutation can change.
    pub fn touched_names(&self) -> &[String] {
        &self.touched_names
    }
}

/// One rename with its issued advance.
#[derive(Debug, Clone)]
pub struct PinnedRename {
    /// The issued revision advance.
    pub advance: RevisionAdvance,
    /// What `rename_table` returned (a `Table`, not a token).
    pub table: Table,
}

/// Controlled single-writer catalog over one scoped storage backend.
///
/// Only this fixture may write the authority while it is in use, layout
/// maintenance included (see the module docs). Every mutation takes one
/// in-process lock, pins the current head, requires it to be exactly the head
/// this fixture last published (and, for [`Self::rename_after`], exactly the
/// caller's expected pre), commits once, pins the new head and records it.
/// The pre check catches outside drift already visible when `pre` is pinned,
/// and then nothing more commits. The one-step check on `post` catches an
/// outside commit that advanced the sequence meanwhile, after the fixture's
/// own commit. Neither catches a same-sequence republish between the pre
/// check and the post pin, so the ancestry of an issued advance rests on the
/// single-writer assumption, not on these checks.
pub struct CatalogFixture {
    /// Scoped storage shared by the authority, the oracle and maintenance.
    pub storage: ScopedStorage,
    /// Catalog state scope.
    pub scope: StateScope,
    /// Oracle over a separate state-store handle on the same storage.
    pub oracle: ArcoOracle,
    /// Catalog name.
    pub catalog: String,
    /// Schema name.
    pub schema: String,
    /// Schema stable id.
    pub schema_id: String,
    authority: ControlCatalogAuthority,
    maintenance: DurableMaintenanceWorker,
    head: Mutex<StateToken>,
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
        Self::new_on(Arc::new(MemoryBackend::new()), tenant, workspace).await
    }

    /// Creates the authority on `backend`, which must be empty and unshared,
    /// and commits one catalog and one schema.
    ///
    /// # Errors
    ///
    /// Returns authority construction or commit errors.
    pub async fn new_on(
        backend: Arc<dyn StorageBackend>,
        tenant: &str,
        workspace: &str,
    ) -> Result<Self, ProbeError> {
        let storage = ScopedStorage::new(backend, tenant, workspace)?;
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
        let head = oracle.current_token().await?;
        Ok(Self {
            storage,
            scope,
            oracle,
            catalog,
            schema,
            schema_id: created.id,
            authority,
            maintenance,
            head: Mutex::new(head),
            commits_since_maintenance: AtomicU64::new(2),
            maintenance_runs: AtomicU64::new(0),
        })
    }

    /// Current authority head (a fresh read, not the fixture's record).
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn token(&self) -> Result<StateToken, ProbeError> {
        self.oracle.current_token().await
    }

    /// Reads one table through the catalog API at the current head. A
    /// cross-check of ids only; never the exact-revision oracle.
    ///
    /// # Errors
    ///
    /// Returns authority read errors.
    pub async fn table_at_head(&self, name: &str) -> Result<Option<Table>, ProbeError> {
        Ok(self
            .authority
            .get_table(&self.catalog, &self.schema, name)
            .await?)
    }

    /// Registers one table (one commit under the fixture lock).
    ///
    /// # Errors
    ///
    /// Returns authority errors, or an invariant error when the head is not
    /// the one this fixture last published.
    pub async fn register(&self, name: &str) -> Result<Table, ProbeError> {
        Ok(self.register_issuing(name).await?.0)
    }

    /// Registers one table through a newly constructed authority handle.
    ///
    /// The fixture still serializes and records the commit, so this can be
    /// compared with its warm-handle path without changing authority
    /// semantics. Reusing `request_id` returns the original response without
    /// advancing the head.
    ///
    /// # Errors
    ///
    /// Returns authority errors or an invariant error when the head is not the
    /// one this fixture last published.
    pub async fn register_fresh_handle(
        &self,
        name: &str,
        request_id: &str,
    ) -> Result<(Table, StateToken), ProbeError> {
        let (mut guard, pre) = self.begin_write(None).await?;
        let authority = ControlCatalogAuthority::new(self.storage.clone(), self.scope.clone())?
            .with_projection_notifier(Arc::new(NoopNotifier));
        let table = authority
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
                WriteOptions::with_idempotency(request_id),
            )
            .await?;
        let post = self.oracle.current_token().await?;
        if post != pre {
            require_single_step(&pre, &post)?;
            self.commits_since_maintenance
                .fetch_add(1, Ordering::SeqCst);
        }
        *guard = post.clone();
        Ok((table, post))
    }

    /// Registers one table through the fixture's already-open authority handle
    /// with an idempotency key.
    ///
    /// # Errors
    ///
    /// Returns authority errors or an invariant error when the head is not the
    /// one this fixture last published.
    pub async fn register_with_request_id(
        &self,
        name: &str,
        request_id: &str,
    ) -> Result<(Table, StateToken), ProbeError> {
        let (mut guard, pre) = self.begin_write(None).await?;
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
                WriteOptions::with_idempotency(request_id),
            )
            .await?;
        let post = self.oracle.current_token().await?;
        if post != pre {
            require_single_step(&pre, &post)?;
            self.commits_since_maintenance
                .fetch_add(1, Ordering::SeqCst);
        }
        *guard = post.clone();
        Ok((table, post))
    }

    /// Registers one table and issues its advance.
    ///
    /// # Errors
    ///
    /// See [`Self::register`].
    pub async fn register_pinned(&self, name: &str) -> Result<RevisionAdvance, ProbeError> {
        Ok(self.register_issuing(name).await?.1)
    }

    async fn register_issuing(&self, name: &str) -> Result<(Table, RevisionAdvance), ProbeError> {
        let (guard, pre) = self.begin_write(None).await?;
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
        let post = self.finish_write(guard, &pre).await?;
        let advance = RevisionAdvance {
            pre,
            post,
            touched_names: vec![name.to_string()],
        };
        Ok((table, advance))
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

    /// Renames one table and issues its advance.
    ///
    /// `rename_table` returns the renamed `Table`, not a state token, so the
    /// fixture pins the head immediately before and after the call, under its
    /// lock.
    ///
    /// # Errors
    ///
    /// Returns authority errors, or an invariant error when the head is not
    /// the one this fixture last published.
    pub async fn rename_pinned(&self, old: &str, new: &str) -> Result<PinnedRename, ProbeError> {
        self.rename_issuing(None, old, new).await
    }

    /// Renames one table only if the current head is exactly `expected_pre`
    /// (scope, sequence and manifest id), checked under the fixture lock
    /// before the commit. Like every fixture check, it sees only drift that
    /// is already visible when it runs.
    ///
    /// # Errors
    ///
    /// Returns an invariant error, without committing, when `expected_pre`
    /// is not the current head or the current head is not the one this
    /// fixture last published; otherwise as [`Self::rename_pinned`].
    pub async fn rename_after(
        &self,
        expected_pre: &StateToken,
        old: &str,
        new: &str,
    ) -> Result<PinnedRename, ProbeError> {
        self.rename_issuing(Some(expected_pre), old, new).await
    }

    async fn rename_issuing(
        &self,
        expected_pre: Option<&StateToken>,
        old: &str,
        new: &str,
    ) -> Result<PinnedRename, ProbeError> {
        let (guard, pre) = self.begin_write(expected_pre).await?;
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
        let post = self.finish_write(guard, &pre).await?;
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
    /// requested one, under the fixture lock. Returns whether a job
    /// published.
    ///
    /// Publication keeps the logical sequence and installs a new manifest id;
    /// the fixture records that republished head as the next expected pre.
    ///
    /// # Errors
    ///
    /// Returns maintenance errors, or an invariant error when the head is not
    /// the one this fixture last published.
    pub async fn maintain_if_requested(&self) -> Result<bool, ProbeError> {
        let (mut guard, pre) = self.begin_write(None).await?;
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
                    let republished = self.oracle.current_token().await?;
                    if republished.scope() != pre.scope()
                        || republished.logical_sequence() != pre.logical_sequence()
                        || republished.authority_manifest_id() == pre.authority_manifest_id()
                    {
                        return Err(ProbeError::Invariant(format!(
                            "maintenance publication moved the head from {} to {}",
                            describe(&pre),
                            describe(&republished)
                        )));
                    }
                    *guard = republished;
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

    /// Takes the fixture lock and pins `pre`: the current head, which must be
    /// exactly the head this fixture last published and, when given, exactly
    /// `expected_pre`. Fails closed before anything commits, but only for
    /// drift already visible now; it cannot see a write that lands after this
    /// check (see the module docs).
    async fn begin_write(
        &self,
        expected_pre: Option<&StateToken>,
    ) -> Result<(MutexGuard<'_, StateToken>, StateToken), ProbeError> {
        let guard = self.head.lock().await;
        let observed = self.oracle.current_token().await?;
        if observed != *guard {
            return Err(ProbeError::Invariant(format!(
                "authority head {} is not the head this fixture published ({}); \
                 refusing to issue an advance after a write it did not make",
                describe(&observed),
                describe(&guard)
            )));
        }
        if let Some(expected) = expected_pre.filter(|expected| **expected != observed) {
            return Err(ProbeError::Invariant(format!(
                "expected pre {} is not the current head {}",
                describe(expected),
                describe(&observed)
            )));
        }
        Ok((guard, observed))
    }

    /// Pins `post` after the one commit made under `guard` and records it as
    /// the head this fixture published.
    async fn finish_write(
        &self,
        mut guard: MutexGuard<'_, StateToken>,
        pre: &StateToken,
    ) -> Result<StateToken, ProbeError> {
        let post = self.oracle.current_token().await?;
        require_single_step(pre, &post)?;
        *guard = post.clone();
        self.commits_since_maintenance
            .fetch_add(1, Ordering::SeqCst);
        Ok(post)
    }
}

fn describe(token: &StateToken) -> String {
    format!(
        "{}@{}",
        token.logical_sequence(),
        token.authority_manifest_id()
    )
}

fn require_single_step(pre: &StateToken, post: &StateToken) -> Result<(), ProbeError> {
    if post.scope() != pre.scope() || post.logical_sequence() != pre.logical_sequence() + 1 {
        return Err(ProbeError::Invariant(format!(
            "fixture commit was not a single step: {} -> {}",
            describe(pre),
            describe(post)
        )));
    }
    Ok(())
}
