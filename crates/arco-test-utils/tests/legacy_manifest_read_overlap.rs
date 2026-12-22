//! Fixed-delay request traces for the legacy composite manifest read.
#![allow(clippy::unwrap_used)]

use std::io::{Write, stdout};
use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_catalog::manifest::DomainManifestPointer;
use arco_catalog::{
    CatalogWriter, ColumnDefinition, RegisterTableInSchemaRequest, Tier1Compactor, Tier1Writer,
    WriteOptions,
};
use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{CatalogDomain, CatalogPaths, Result, ScopedStorage};
use arco_test_utils::{StorageOp, TracingMemoryBackend};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::time::Instant;

const DELAY: Duration = Duration::from_millis(10);
const MANIFEST_WAITS: u32 = 8;
const MANIFEST_PEAK: usize = 1;
const CATALOG: &str = "catalog_a";
const SCHEMA: &str = "schema_a";

struct GetSample {
    path: String,
    bytes: usize,
    start: Instant,
    end: Instant,
}

struct ObservedBackend {
    inner: TracingMemoryBackend,
    gets: Mutex<Vec<GetSample>>,
}

#[async_trait]
impl StorageBackend for ObservedBackend {
    async fn get(&self, path: &str) -> Result<Bytes> {
        let start = Instant::now();
        let result = self.inner.get(path).await;
        self.gets.lock().unwrap().push(GetSample {
            path: path.to_owned(),
            bytes: result.as_ref().map_or(0, Bytes::len),
            start,
            end: Instant::now(),
        });
        result
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> Result<Bytes> {
        self.inner.get_range(path, range).await
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        self.inner.head(path).await
    }

    async fn put(
        &self,
        path: &str,
        data: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        self.inner.put(path, data, precondition).await
    }

    async fn delete(&self, path: &str) -> Result<()> {
        self.inner.delete(path).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn signed_url(&self, path: &str, expiry: Duration) -> Result<String> {
        self.inner.signed_url(path, expiry).await
    }
}

struct Fixture {
    backend: Arc<ObservedBackend>,
    storage: ScopedStorage,
    catalog: CatalogWriter,
    tier1: Tier1Writer,
}

impl Fixture {
    async fn new() -> Self {
        let backend = Arc::new(ObservedBackend {
            inner: TracingMemoryBackend::with_latency(DELAY),
            gets: Mutex::default(),
        });
        let storage = ScopedStorage::new(backend.clone(), "acme", "production").unwrap();
        let catalog = CatalogWriter::new(storage.clone())
            .with_sync_compactor(Arc::new(Tier1Compactor::new(storage.clone())));
        catalog.initialize().await.unwrap();
        let tier1 = Tier1Writer::new(storage.clone());
        Self {
            backend,
            storage,
            catalog,
            tier1,
        }
    }

    async fn create_table(&self, name: String) {
        self.catalog
            .register_table_in_schema(
                CATALOG,
                SCHEMA,
                RegisterTableInSchemaRequest {
                    name,
                    description: None,
                    location: None,
                    format: None,
                    table_type: None,
                    properties: None,
                    columns: vec![ColumnDefinition {
                        name: "id".into(),
                        data_type: "INT64".into(),
                        is_nullable: false,
                        ordinal: 0,
                        description: None,
                    }],
                },
                WriteOptions::default(),
            )
            .await
            .unwrap();
    }

    async fn manifest_objects(&self) -> Vec<(String, Bytes)> {
        let mut paths = vec![CatalogPaths::ROOT_MANIFEST.to_owned()];
        for domain in [
            CatalogDomain::Catalog,
            CatalogDomain::Lineage,
            CatalogDomain::Executions,
            CatalogDomain::Search,
        ] {
            if domain == CatalogDomain::Executions {
                paths.push(CatalogPaths::domain_manifest(domain));
            } else {
                let path = CatalogPaths::domain_manifest_pointer(domain);
                let bytes = self.storage.get_raw(&path).await.unwrap();
                let pointer: DomainManifestPointer = serde_json::from_slice(&bytes).unwrap();
                paths.push(path);
                paths.push(pointer.manifest_path);
            }
        }
        let mut objects = Vec::new();
        for path in paths {
            let bytes = self.storage.get_raw(&path).await.unwrap();
            objects.push((path, bytes));
        }
        objects
    }

    fn start_trace(&self) -> Instant {
        self.backend.gets.lock().unwrap().clear();
        self.backend.inner.clear_operations();
        Instant::now()
    }

    fn check_trace(
        &self,
        workload: &str,
        start: Instant,
        objects: &[(String, Bytes)],
        composite_reads: usize,
    ) -> Vec<StorageOp> {
        let elapsed = start.elapsed();
        let mut gets = std::mem::take(&mut *self.backend.gets.lock().unwrap());
        gets.sort_by_key(|get| get.start);
        let operations = self.backend.inner.operations();
        let mut groups = 0;
        for (index, get) in gets.iter().enumerate() {
            if !get.path.ends_with(CatalogPaths::ROOT_MANIFEST) {
                continue;
            }
            groups += 1;
            let group = &gets[index..index + objects.len()];
            let find = |object: usize| {
                let (path, bytes) = &objects[object];
                let get = group.iter().find(|get| get.path.ends_with(path)).unwrap();
                assert_eq!(get.bytes, bytes.len());
                get
            };
            for object in 1..objects.len() {
                assert!(get.end <= find(object).start, "root must complete first");
            }
            for (pointer, target) in [(1, 2), (3, 4), (6, 7)] {
                assert!(find(pointer).end <= find(target).start);
            }
            let simulated = group.iter().map(|get| get.end).max().unwrap() - get.start;
            assert_eq!(peak_gets(group), MANIFEST_PEAK);
            assert!(simulated >= DELAY * MANIFEST_WAITS);
            assert!(simulated <= (DELAY + Duration::from_millis(1)) * MANIFEST_WAITS);
        }
        assert_eq!(groups, composite_reads);

        let mut counts = [0; 6];
        for op in &operations {
            counts[match op {
                StorageOp::Get { .. } => 0,
                StorageOp::GetRange { .. } => 1,
                StorageOp::Head { .. } => 2,
                StorageOp::Put { .. } => 3,
                StorageOp::List { .. } => 4,
                StorageOp::Delete { .. } => 5,
            }] += 1;
        }
        if workload == "composite" {
            assert_eq!(counts, [8, 0, 0, 0, 0, 0]);
        }
        // Write directly so the workspace test job logs successful measurements.
        writeln!(
            stdout().lock(),
            "legacy manifest {workload}: GET/range/HEAD/PUT/LIST/DELETE={counts:?}, \
             GET bytes={}, peak GETs={}, elapsed={}ms, composite reads={groups}",
            gets.iter().map(|get| get.bytes).sum::<usize>(),
            peak_gets(&gets),
            elapsed.as_millis(),
        )
        .unwrap();

        operations
    }
}

fn peak_gets(gets: &[GetSample]) -> usize {
    gets.iter()
        .map(|sample| {
            gets.iter()
                .filter(|get| get.start <= sample.start && sample.start < get.end)
                .count()
        })
        .max()
        .unwrap_or(0)
}

#[tokio::test(start_paused = true)]
async fn composite_read() {
    let fixture = Fixture::new().await;
    let objects = fixture.manifest_objects().await;
    let start = fixture.start_trace();
    let manifest = fixture.tier1.read_manifest().await.unwrap();
    fixture.check_trace("composite", start, &objects, 1);
    for (actual, index) in [
        (serde_json::to_value(manifest.catalog).unwrap(), 2),
        (serde_json::to_value(manifest.lineage).unwrap(), 4),
        (serde_json::to_value(manifest.executions).unwrap(), 5),
        (serde_json::to_value(manifest.search).unwrap(), 7),
    ] {
        assert_eq!(
            actual,
            serde_json::from_slice::<serde_json::Value>(&objects[index].1).unwrap()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn table_create_and_forced_schema_drops() {
    for children in [0, 1, 10, 50] {
        let fixture = Fixture::new().await;
        fixture
            .catalog
            .create_catalog(CATALOG, None, WriteOptions::default())
            .await
            .unwrap();
        fixture
            .catalog
            .create_schema(CATALOG, SCHEMA, None, WriteOptions::default())
            .await
            .unwrap();
        for index in 0..children {
            fixture.create_table(format!("table_{index:02}")).await;
        }

        let objects = fixture.manifest_objects().await;
        let start = fixture.start_trace();
        let workload = if children == 0 {
            fixture.create_table("new_table".into()).await;
            "table_create".to_owned()
        } else {
            fixture
                .catalog
                .delete_schema_in_catalog(CATALOG, SCHEMA, true, WriteOptions::default())
                .await
                .unwrap();
            format!("force_drop_{children}")
        };
        let operations = fixture.check_trace(&workload, start, &objects, children + 2);
        let event_paths: Vec<_> = operations
            .iter()
            .filter_map(|operation| match operation {
                StorageOp::Put { path, .. } if path.contains("/ledger/catalog/") => Some(path),
                _ => None,
            })
            .collect();
        assert_eq!(event_paths.len(), children + 1);
        assert!(event_paths.windows(2).all(|pair| pair[0] < pair[1]));
        let manifest = fixture.tier1.read_manifest().await.unwrap();
        let watermark = manifest.catalog.watermark_event_id.unwrap();
        assert!(
            event_paths
                .last()
                .unwrap()
                .ends_with(&format!("/{watermark}.json"))
        );
    }
}
