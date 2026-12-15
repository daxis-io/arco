//! Local catalog contract campaign for the stock and journal arms.

#![allow(
    clippy::expect_used,
    clippy::panic,
    clippy::unwrap_used,
    reason = "small deterministic campaign fixture"
)]

use std::ops::Range;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;

use arco_catalog::{
    CatalogProjectionNotifier, ControlCatalogAuthority, ProjectionIntentV1,
    RegisterTableInSchemaRequest, StateScope, WriteOptions,
};
use arco_core::ScopedStorage;
use arco_core::storage::{
    ClassifiedBytes, ListPage, MemoryBackend, ObjectMeta, StorageBackend, WritePrecondition,
    WriteResult,
};
use async_trait::async_trait;
use bytes::Bytes;
use moraine_slatedb_probe::catalog_journal::CatalogJournalAuthority;
use moraine_slatedb_probe::journal::ObjectJournalAuthority;

const TENANT: &str = "catalog-campaign-tenant";
const WORKSPACE: &str = "catalog-campaign";

#[derive(Default)]
struct NoDelivery;

impl CatalogProjectionNotifier for NoDelivery {
    fn notify(&self, _: &ProjectionIntentV1) -> arco_catalog::Result<()> {
        Ok(())
    }
}

#[derive(Debug, Default)]
struct Counts {
    gets: AtomicU64,
    range_gets: AtomicU64,
    puts: AtomicU64,
    heads: AtomicU64,
    deletes: AtomicU64,
    lists: AtomicU64,
    list_pages: AtomicU64,
    read_bytes: AtomicU64,
    written_bytes: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default)]
struct Snapshot {
    gets: u64,
    range_gets: u64,
    puts: u64,
    heads: u64,
    deletes: u64,
    lists: u64,
    list_pages: u64,
    read_bytes: u64,
    written_bytes: u64,
}

impl Counts {
    fn snapshot(&self) -> Snapshot {
        Snapshot {
            gets: self.gets.load(Ordering::Relaxed),
            range_gets: self.range_gets.load(Ordering::Relaxed),
            puts: self.puts.load(Ordering::Relaxed),
            heads: self.heads.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            lists: self.lists.load(Ordering::Relaxed),
            list_pages: self.list_pages.load(Ordering::Relaxed),
            read_bytes: self.read_bytes.load(Ordering::Relaxed),
            written_bytes: self.written_bytes.load(Ordering::Relaxed),
        }
    }

    fn reset(&self) {
        for counter in [
            &self.gets,
            &self.range_gets,
            &self.puts,
            &self.heads,
            &self.deletes,
            &self.lists,
            &self.list_pages,
            &self.read_bytes,
            &self.written_bytes,
        ] {
            counter.store(0, Ordering::Relaxed);
        }
    }
}

#[derive(Debug)]
struct MeteredBackend {
    inner: MemoryBackend,
    counts: Arc<Counts>,
}

impl MeteredBackend {
    fn new(counts: Arc<Counts>) -> Self {
        Self {
            inner: MemoryBackend::new(),
            counts,
        }
    }
}

#[async_trait]
impl StorageBackend for MeteredBackend {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        self.counts.gets.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.get(path).await;
        if let Ok(bytes) = &result {
            self.counts
                .read_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
        result
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        self.counts.range_gets.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.get_range(path, range).await;
        if let Ok(bytes) = &result {
            self.counts
                .read_bytes
                .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        }
        result
    }

    async fn get_range_with_ownership(
        &self,
        path: &str,
        range: Range<u64>,
    ) -> arco_core::Result<ClassifiedBytes> {
        self.counts.range_gets.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.get_range_with_ownership(path, range).await;
        if let Ok(response) = &result {
            self.counts
                .read_bytes
                .fetch_add(response.bytes.len() as u64, Ordering::Relaxed);
        }
        result
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        self.counts.puts.fetch_add(1, Ordering::Relaxed);
        self.counts
            .written_bytes
            .fetch_add(data.len() as u64, Ordering::Relaxed);
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> arco_core::Result<()> {
        self.counts.deletes.fetch_add(1, Ordering::Relaxed);
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        self.counts.lists.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix).await
    }

    async fn list_page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        limit: usize,
    ) -> arco_core::Result<ListPage> {
        self.counts.list_pages.fetch_add(1, Ordering::Relaxed);
        self.inner.list_page(prefix, start_after, limit).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.counts.heads.fetch_add(1, Ordering::Relaxed);
        self.inner.head(path).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> arco_core::Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

fn table_request(name: &str) -> RegisterTableInSchemaRequest {
    RegisterTableInSchemaRequest {
        name: name.to_string(),
        description: Some(format!("campaign table {name}")),
        location: Some(format!("memory://campaign/{name}")),
        format: Some("delta".to_string()),
        table_type: Some("EXTERNAL".to_string()),
        properties: None,
        columns: Vec::new(),
    }
}

fn storage(backend: Arc<dyn StorageBackend>) -> ScopedStorage {
    ScopedStorage::new(backend, TENANT, WORKSPACE).expect("scoped storage")
}

fn total_requests(snapshot: Snapshot) -> u64 {
    snapshot.gets
        + snapshot.range_gets
        + snapshot.puts
        + snapshot.heads
        + snapshot.deletes
        + snapshot.lists
        + snapshot.list_pages
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stock_and_journal_catalog_arms_report_local_work() {
    let stock_counts = Arc::new(Counts::default());
    let stock_storage = storage(Arc::new(MeteredBackend::new(stock_counts.clone())));
    let stock_scope = StateScope::new(TENANT, WORKSPACE, "catalog");
    let stock = ControlCatalogAuthority::new(stock_storage.clone(), stock_scope.clone())
        .expect("stock authority")
        .with_projection_notifier(Arc::new(NoDelivery));
    stock
        .create_catalog("probe", None, WriteOptions::default())
        .await
        .expect("stock catalog");
    stock
        .create_schema("probe", "hot", None, WriteOptions::default())
        .await
        .expect("stock schema");
    stock
        .register_table_in_schema(
            "probe",
            "hot",
            table_request("seed"),
            WriteOptions::with_idempotency("seed"),
        )
        .await
        .expect("stock seed");
    stock_counts.reset();
    let stock_orders = stock
        .register_table_in_schema(
            "probe",
            "hot",
            table_request("orders"),
            WriteOptions::with_idempotency("orders"),
        )
        .await
        .expect("stock orders");
    let stock_renamed = stock
        .rename_table(
            "probe",
            "hot",
            "orders",
            "orders_v2",
            WriteOptions::with_idempotency("orders-rename"),
        )
        .await
        .expect("stock rename");
    let stock_replay = stock
        .register_table_in_schema(
            "probe",
            "hot",
            table_request("orders"),
            WriteOptions::with_idempotency("orders"),
        )
        .await
        .expect("stock replay");
    let stock_snapshot = stock_counts.snapshot();

    let journal_counts = Arc::new(Counts::default());
    let journal_storage = storage(Arc::new(MeteredBackend::new(journal_counts.clone())));
    let journal = CatalogJournalAuthority::new(
        ObjectJournalAuthority::new(journal_storage, "catalog", 8).expect("journal authority"),
    );
    journal.initialize().await.expect("journal initialize");
    journal
        .create_table("hot", "seed", "seed")
        .await
        .expect("journal seed");
    journal_counts.reset();
    let journal_orders = journal
        .create_table("hot", "orders", "orders")
        .await
        .expect("journal orders");
    let journal_renamed = journal
        .rename_table("hot", "orders", "orders_v2", "orders-rename")
        .await
        .expect("journal rename");
    let journal_replay = journal
        .create_table("hot", "orders", "orders")
        .await
        .expect("journal replay");
    let journal_foreground = journal_counts.snapshot();
    journal_counts.reset();
    journal.pack(2).await.expect("journal pack");
    let journal_maintenance = journal_counts.snapshot();

    assert_eq!(stock_orders.id, stock_replay.id);
    assert_eq!(stock_orders.id, stock_renamed.id);
    assert!(journal_replay.duplicate);
    assert_eq!(journal_replay.token, journal_orders.token);
    assert_eq!(journal_orders.table.id, journal_replay.table.id);
    assert_eq!(journal_orders.table.id, journal_renamed.table.id);
    assert_eq!(
        journal
            .tables_at(&journal_renamed.token, "hot")
            .await
            .expect("journal exact read")
            .keys()
            .collect::<Vec<_>>(),
        vec![&"orders_v2".to_string(), &"seed".to_string()]
    );

    assert!(stock_snapshot.puts > 0);
    assert!(journal_foreground.puts > 0);
    assert!(journal_maintenance.puts > 0);
    eprintln!(
        "contract-sequence stock={{requests:{}, puts:{}, read_bytes:{}, written_bytes:{}}} journal_foreground={{requests:{}, puts:{}, read_bytes:{}, written_bytes:{}}} journal_maintenance={{requests:{}, puts:{}, read_bytes:{}, written_bytes:{}}}",
        total_requests(stock_snapshot),
        stock_snapshot.puts,
        stock_snapshot.read_bytes,
        stock_snapshot.written_bytes,
        total_requests(journal_foreground),
        journal_foreground.puts,
        journal_foreground.read_bytes,
        journal_foreground.written_bytes,
        total_requests(journal_maintenance),
        journal_maintenance.puts,
        journal_maintenance.read_bytes,
        journal_maintenance.written_bytes
    );
}
