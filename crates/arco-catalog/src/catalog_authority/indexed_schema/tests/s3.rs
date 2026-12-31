//! Paired checked-catalog schema commits through the S3 adapter.

use std::ops::Range;
use std::sync::{Mutex, OnceLock};

use arco_core::storage::ObjectMeta;
use arco_core::{StorageBackend, WriteResult};
use arco_storage_s3::S3StorageBackend;
use object_store::{QUALIFICATION_HTTP_OBSERVER, QualificationHttpObserver};
use serde::Serialize;
use serde_json::json;

use super::*;

#[derive(Default, Serialize)]
struct Wire {
    methods: BTreeMap<String, usize>,
    statuses: BTreeMap<u16, usize>,
    conditional_puts: usize,
    registry_reads: usize,
    retries: usize,
    body_bytes_read: usize,
    body_bytes_submitted: usize,
}

struct Target {
    bucket: String,
    prefix: String,
    host: String,
    wire: Mutex<Wire>,
}

static TARGET: OnceLock<Target> = OnceLock::new();

impl Target {
    fn admit() -> &'static Self {
        let prefix = std::env::var("ARCO_INDEXED_SCHEMA_S3_PREFIX").unwrap();
        let run = prefix
            .strip_prefix("conformance/s3/moraine-one-put-arco-indexed-checked-schema-")
            .unwrap();
        assert!(!run.is_empty());
        assert!(run.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
        let endpoint = std::env::var("AWS_ENDPOINT").unwrap();
        let bucket = std::env::var("ARCO_INDEXED_SCHEMA_S3_BUCKET").unwrap();
        let host = if endpoint == "http://127.0.0.1:9000" {
            assert_eq!(bucket, "arco-conformance");
            assert!(std::env::var("AWS_ACCESS_KEY_ID").is_ok_and(|v| v == "arco-emulator"));
            assert!(
                std::env::var("AWS_SECRET_ACCESS_KEY").is_ok_and(|v| v == "arco-emulator-password")
            );
            assert!(std::env::var_os("AWS_SESSION_TOKEN").is_none());
            "127.0.0.1".into()
        } else {
            let region = std::env::var("AWS_REGION").unwrap();
            assert!(
                !region.is_empty()
                    && region
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            );
            let host = format!("s3.{region}.amazonaws.com");
            assert_eq!(endpoint, format!("https://{host}"));
            assert!(!bucket.ends_with("--x-s3"));
            assert!(!std::env::vars().any(|(key, _)| key.to_ascii_lowercase().ends_with("proxy")));
            for key in [
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_SESSION_TOKEN",
            ] {
                assert!(std::env::var(key).is_ok_and(|value| !value.is_empty()));
            }
            host
        };
        assert!(
            TARGET
                .set(Self {
                    prefix,
                    bucket,
                    host,
                    wire: Mutex::default()
                })
                .is_ok()
        );
        assert!(
            QUALIFICATION_HTTP_OBSERVER
                .set(QualificationHttpObserver { before, after })
                .is_ok()
        );
        TARGET.get().unwrap()
    }

    fn take_wire(&self) -> Wire {
        std::mem::take(&mut *self.wire.lock().unwrap())
    }

    fn backend(&self, arm: &str, lane: &str) -> Arc<dyn StorageBackend> {
        let s3 = Arc::new(MeteredS3(S3StorageBackend::new(&self.bucket).unwrap()));
        Arc::new(
            ScopedStorage::new(s3, arm, lane)
                .unwrap()
                .with_storage_prefix(&self.prefix)
                .unwrap(),
        )
    }
}

struct MeteredS3(S3StorageBackend);

fn count_body(bytes: &Bytes) {
    TARGET.get().unwrap().wire.lock().unwrap().body_bytes_read += bytes.len();
}

#[async_trait::async_trait]
impl StorageBackend for MeteredS3 {
    async fn get(&self, path: &str) -> arco_core::Result<Bytes> {
        let bytes = self.0.get(path).await?;
        count_body(&bytes);
        Ok(bytes)
    }

    async fn get_bounded_with_meta(
        &self,
        path: &str,
        limit: usize,
    ) -> arco_core::Result<(Bytes, ObjectMeta)> {
        let (bytes, meta) = self.0.get_bounded_with_meta(path, limit).await?;
        count_body(&bytes);
        Ok((bytes, meta))
    }

    async fn get_range(&self, path: &str, range: Range<u64>) -> arco_core::Result<Bytes> {
        let bytes = self.0.get_range(path, range).await?;
        count_body(&bytes);
        Ok(bytes)
    }

    async fn put(
        &self,
        path: &str,
        bytes: Bytes,
        condition: WritePrecondition,
    ) -> arco_core::Result<WriteResult> {
        TARGET
            .get()
            .unwrap()
            .wire
            .lock()
            .unwrap()
            .body_bytes_submitted += bytes.len();
        self.0.put(path, bytes, condition).await
    }

    async fn head(&self, path: &str) -> arco_core::Result<Option<ObjectMeta>> {
        self.0.head(path).await
    }

    async fn delete(&self, _: &str) -> arco_core::Result<()> {
        Err(arco_core::Error::UnsupportedOperation {
            operation: "delete",
        })
    }

    async fn list(&self, _: &str) -> arco_core::Result<Vec<ObjectMeta>> {
        Err(arco_core::Error::UnsupportedOperation { operation: "list" })
    }

    async fn signed_url(&self, _: &str, _: Duration) -> arco_core::Result<String> {
        Err(arco_core::Error::UnsupportedOperation {
            operation: "signed_url",
        })
    }
}

fn before(method: &str, host: &str, path: &str, list: Option<&str>, matched: bool, absent: bool) {
    let target = TARGET.get().unwrap();
    assert_eq!(host, target.host);
    let key = path
        .strip_prefix(&format!("/{}/{}/", target.bucket, target.prefix))
        .unwrap();
    assert!(
        !key.split('/')
            .any(|segment| segment == "." || segment == "..")
    );
    assert!(list.is_none());
    assert!(matches!(method, "GET" | "HEAD" | "PUT"));
    assert_eq!(matched || absent, method == "PUT");
    assert!(!(matched && absent));
    let mut wire = target.wire.lock().unwrap();
    *wire.methods.entry(method.into()).or_default() += 1;
    wire.conditional_puts += usize::from(matched);
    wire.registry_reads += usize::from(method == "GET" && key.ends_with(ALLOCATION_RECORD));
}

fn after(_: &str, retry: usize, status: Option<u16>, delete_marker: bool) {
    assert!(!delete_marker);
    let mut wire = TARGET.get().unwrap().wire.lock().unwrap();
    wire.retries += usize::from(retry > 0);
    *wire.statuses.entry(status.unwrap_or(0)).or_default() += 1;
}

struct Arm {
    registry: Arc<dyn StorageBackend>,
    catalog: Arc<dyn StorageBackend>,
    raw: ScopedStorage,
    operation: Uuid,
    pinned: bool,
}

impl Arm {
    fn allocation(&self) -> Allocation {
        Allocation::new(self.operation, arco_indexed_state::FIRST_INCARNATION)
    }

    fn owner(&self) -> CatalogStorageProvisioner {
        CatalogStorageProvisioner::new_indexed_metastore(
            self.registry.clone(),
            self.catalog.clone(),
            &scope(),
            &TARGET.get().unwrap().bucket,
            self.operation,
        )
        .unwrap()
    }

    async fn seed(target: &Target, name: &str, pinned: bool, schemas: usize) -> Self {
        let registry = target.backend(name, "registry");
        let catalog = target.backend(name, "catalog");
        let raw = ScopedStorage::new_metastore_scoped(catalog.clone(), &scope()).unwrap();
        let arm = Self {
            registry,
            catalog,
            raw,
            operation: Uuid::new_v4(),
            pinned,
        };
        arm.owner().provision().await.unwrap();
        activate(&arm.raw).await;
        let authority = Authority::new(arm.raw.clone(), arm.allocation());
        publish_position(&authority, position()).await;
        let rows: Vec<_> = indexed_rows(schemas).into_iter().collect();
        for batch in rows.chunks(112) {
            for chunk in batch.chunks(16) {
                let mut txn = authority.begin_points().await.unwrap();
                for (name, bytes) in chunk {
                    txn.put(name, bytes.clone()).await.unwrap();
                }
                txn.publish().await.unwrap();
            }
            authority.pack_with_checkpoint().await.unwrap();
        }
        arm
    }

    async fn open(&self) -> IndexedSchemaWriter {
        let mut writer = self.owner().open_indexed_schema_writer().await.unwrap();
        if !self.pinned {
            // Compare page reads through the checked backend. Keep the same
            // allocation checks on the two command paths.
            writer.immutable_reads.as_mut().unwrap().pages =
                arco_core::ScopedAuthorityStore::new(writer.storage.clone().into());
        }
        writer
    }
}

async fn write(writer: &IndexedSchemaWriter, name: &str) -> (IndexedSchemaCommit, u128, Wire) {
    let target = TARGET.get().unwrap();
    target.take_wire();
    let started = Instant::now();
    let created = writer
        .create_schema("parent", name, None, options("alice", name), permitted())
        .await
        .unwrap();
    let ack_ns = started.elapsed().as_nanos();
    let write = target.take_wire();
    assert_eq!(created.work.put_attempts, 1);
    assert_eq!(write.methods.get("PUT"), Some(&1));
    assert_eq!(write.conditional_puts, 1);
    assert!(write.statuses.contains_key(&200));
    assert_eq!(
        u64::try_from(write.body_bytes_submitted).unwrap(),
        created.work.put_bytes
    );
    (created, ack_ns, write)
}

async fn readback(arm: &Arm, created: &IndexedSchemaCommit) -> (u128, Wire) {
    let target = TARGET.get().unwrap();
    target.take_wire();
    let fresh = Authority::new(arm.raw.clone(), arm.allocation());
    let id = schema(created).id;
    let schema_key = key(&object_key(SCHEMA_KIND, &id));
    let started = Instant::now();
    let (value, _) = fresh.get_at(&created.revision, &schema_key).await.unwrap();
    let fresh_read_ns = started.elapsed().as_nanos();
    let stored: serde_json::Value = serde_json::from_slice(&value.unwrap()).unwrap();
    assert_eq!(
        stored.get("id").and_then(serde_json::Value::as_str),
        Some(id.as_str())
    );
    let read = target.take_wire();
    assert_eq!(read.methods.get("PUT"), None);
    (fresh_read_ns, read)
}

async fn sample(
    arm: &Arm,
    writer: &IndexedSchemaWriter,
    name: &str,
    state: &str,
) -> serde_json::Value {
    let target = TARGET.get().unwrap();
    let (created, ack_ns, write) = write(writer, name).await;
    let (fresh_read_ns, read) = readback(arm, &created).await;
    let retry = writer
        .create_schema("parent", name, None, options("alice", name), permitted())
        .await
        .unwrap();
    assert_eq!(retry.revision, created.revision);
    assert_eq!(retry.work.put_attempts, 0);
    let replay_wire = target.take_wire();
    assert_eq!(replay_wire.methods.get("PUT"), None);
    json!({"state":state,"pinned_ranges":arm.pinned,"ack_ns":ack_ns,
        "fresh_read_ns":fresh_read_ns,"engine":created.work,"write_wire":write,
        "read_wire":read,"replay_wire":replay_wire})
}

async fn pack(arm: &Arm) -> serde_json::Value {
    let target = TARGET.get().unwrap();
    target.take_wire();
    let started = Instant::now();
    let work = Authority::new(arm.raw.clone(), arm.allocation())
        .pack_with_checkpoint()
        .await
        .unwrap();
    json!({"pinned_ranges":arm.pinned,"elapsed_ns":started.elapsed().as_nanos(),
        "engine":work,"wire":target.take_wire()})
}

async fn put_floor(arm: &Arm, bytes: usize) -> serde_json::Value {
    let target = TARGET.get().unwrap();
    let first = arm
        .raw
        .put_raw(
            "put-floor",
            Bytes::from(vec![0; bytes]),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    let WriteResult::Success { version } = first else {
        panic!("unexpected floor object")
    };
    let payload = Bytes::from(vec![1; bytes]);
    target.take_wire();
    let started = Instant::now();
    let outcome = arm
        .raw
        .put_raw(
            "put-floor",
            payload,
            WritePrecondition::MatchesVersion(version),
        )
        .await
        .unwrap();
    let elapsed_ns = started.elapsed().as_nanos();
    assert!(matches!(outcome, WriteResult::Success { .. }));
    let wire = target.take_wire();
    assert_eq!(wire.methods.get("PUT"), Some(&1));
    assert_eq!(wire.conditional_puts, 1);
    json!({"bytes":bytes,"elapsed_ns":elapsed_ns,"wire":wire})
}

#[tokio::test]
#[ignore = "requires an isolated S3 qualification prefix and fixture authorizations"]
async fn checked_schema_s3() {
    let target = Target::admit();
    let arms = [
        Arm::seed(target, "checked", false, 100).await,
        Arm::seed(target, "pinned", true, 100).await,
    ];
    let mut samples = Vec::new();
    let mut packing = Vec::new();
    for arm in &arms {
        let writer = arm.open().await;
        writer
            .create_schema(
                "parent",
                "prime",
                None,
                options("alice", "prime"),
                permitted(),
            )
            .await
            .unwrap();
        samples.push(sample(arm, &writer, "warm", "warm").await);
        packing.push(pack(arm).await);
    }
    for arm in arms.iter().rev() {
        let started = Instant::now();
        let writer = arm.open().await;
        let open_ns = started.elapsed().as_nanos();
        let open_wire = target.take_wire();
        let mut cold = sample(arm, &writer, "cold", "first_after_pack").await;
        cold.as_object_mut().unwrap().extend([
            ("open_ns".into(), json!(open_ns)),
            ("open_wire".into(), json!(open_wire)),
        ]);
        samples.push(cold);
        packing.push(pack(arm).await);
    }
    let mut cold_registry_reads = samples
        .iter()
        .filter(|sample| {
            sample.get("state").and_then(serde_json::Value::as_str) == Some("first_after_pack")
        })
        .map(|sample| {
            sample
                .pointer("/write_wire/registry_reads")
                .and_then(serde_json::Value::as_u64)
                .unwrap()
        });
    let pinned = cold_registry_reads.next().unwrap();
    let checked = cold_registry_reads.next().unwrap();
    assert!(
        pinned < checked,
        "pinned reads issued {pinned} registry GETs, checked reads issued {checked}"
    );
    let bytes = samples
        .last()
        .unwrap()
        .pointer("/engine/put_bytes")
        .and_then(serde_json::Value::as_u64)
        .unwrap();
    let floor = put_floor(arms.first().unwrap(), usize::try_from(bytes).unwrap()).await;
    let report = json!({"transport":if target.host == "127.0.0.1" {"minio"} else {"regional_s3"},
        "unrelated_schemas":100, "samples":samples,"packing":packing,"conditional_put_floor":floor,
        "body_accounting":"adapter-returned and logically submitted object payload bytes",
        "attempt_accounting":"HTTP attempts and retries"});
    save_report("checked-indexed-schema-s3.json", &report);
    println!("{report}");
}

#[tokio::test]
#[ignore = "requires an isolated S3 qualification prefix and fixture authorizations"]
async fn checked_schema_s3_serial() {
    // Match the seed and request names of the retained Moraine serial schema actor.
    let target = Target::admit();
    let arm = Arm::seed(target, "serial", true, 0).await;
    let writer = arm.open().await;
    write(&writer, "seed").await;
    let mut committed = Vec::new();
    let mut packing = Vec::new();
    for index in 0..20 {
        let name = format!("n{index:02}");
        committed.push(write(&writer, &name).await);
        if (index + 1) % 4 == 0 {
            packing.push(pack(&arm).await);
        }
    }
    let mut samples = Vec::new();
    for (created, ack_ns, write) in committed {
        let (fresh_read_ns, read) = readback(&arm, &created).await;
        samples.push(
            json!({"name":schema(&created).name,"revision":created.revision.revision(),
            "ack_ns":ack_ns,"fresh_read_ns":fresh_read_ns,"write_wire":write,
            "read_wire":read,"engine":created.work}),
        );
    }
    let report = json!({"timed_operation":"create_schema","seed":["seed"],
        "samples":samples,"packing":packing});
    save_report("checked-indexed-schema-s3-serial.json", &report);
    println!("{report}");
}
