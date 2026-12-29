//! Isolated, explicitly selected qualification through the mounted JWT routes.
//! Run alone. The wire observer is process-wide and fails closed before dispatch.

use super::*;
use arco_catalog::identity::commands::{IdentityCommand, IdentityRequest, execute};
use arco_storage_s3::S3StorageBackend;
use object_store::{QUALIFICATION_HTTP_OBSERVER, QualificationHttpObserver};
use std::env;
use std::sync::OnceLock;
use std::time::Instant;

#[path = "tenant_s3/sustained.rs"]
mod sustained;

const SUBJECT: &str = "external-login";
const WIDTH: usize = 8;
static TARGET: OnceLock<Target> = OnceLock::new();

#[derive(Default, serde::Serialize)]
struct Wire {
    methods: BTreeMap<String, usize>,
    statuses: BTreeMap<u16, usize>,
    retries: usize,
    cas_puts: usize,
    indexed_head_gets: usize,
    lists: usize,
}

struct Target {
    host: String,
    data: String,
    registry: String,
    prefix: String,
    wire: Mutex<Wire>,
}

fn bucket(name: &str) -> String {
    let value = env::var(name).unwrap();
    assert!((3..=63).contains(&value.len()));
    assert!(
        value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    );
    assert!(!value.starts_with('-') && !value.ends_with('-'));
    assert!(
        !["--x-s3", "--table-s3", "-s3alias", "--ol-s3"]
            .iter()
            .any(|s| value.ends_with(s))
    );
    value
}

fn fixture_setting(name: &str, loopback: bool) -> bool {
    match name {
        "AWS_REGION"
        | "AWS_ACCESS_KEY_ID"
        | "AWS_SECRET_ACCESS_KEY"
        | "AWS_EC2_METADATA_DISABLED"
        | "AWS_CONFIG_FILE"
        | "AWS_SHARED_CREDENTIALS_FILE" => true,
        "AWS_ENDPOINT" | "AWS_ALLOW_HTTP" => loopback,
        "AWS_SESSION_TOKEN" => !loopback,
        _ => !name.starts_with("AWS_") && !name.ends_with("PROXY"),
    }
}

impl Target {
    fn admit() -> &'static Self {
        let mode = env::var("ARCO_INDEXED_TENANT_BENCH").unwrap();
        let region = env::var("AWS_REGION").unwrap();
        assert!(env::vars_os().all(|(key, _)| {
            let name = key.to_string_lossy();
            // Do not permit case-folded overrides of the checked AWS inputs.
            let upper = name.to_ascii_uppercase();
            (!upper.starts_with("AWS_") || name == upper)
                && fixture_setting(&upper, mode == "loopback")
        }));
        let (host, data, registry) = if mode == "loopback" {
            assert_eq!(env::var("AWS_ENDPOINT").unwrap(), "http://127.0.0.1:9000");
            assert_eq!(region, "us-east-1");
            assert_eq!(env::var("AWS_ALLOW_HTTP").unwrap(), "true");
            assert!(env::var("AWS_ACCESS_KEY_ID").is_ok_and(|v| v == "arco-emulator"));
            assert!(env::var("AWS_SECRET_ACCESS_KEY").is_ok_and(|v| v == "arco-emulator-password"));
            assert!(env::var_os("AWS_SESSION_TOKEN").is_none());
            (
                "127.0.0.1".into(),
                "arco-conformance".into(),
                "arco-conformance-registry".into(),
            )
        } else {
            assert_eq!(mode, "regional");
            assert!(
                region.contains('-')
                    && region
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            );
            let host = format!("s3.{region}.amazonaws.com");
            // Even an explicit override to the regional host changes the
            // adapter's PUT verification policy and adds readback requests.
            assert!(env::var_os("AWS_ENDPOINT").is_none());
            for key in [
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_SESSION_TOKEN",
            ] {
                assert!(env::var(key).is_ok_and(|v| !v.is_empty()));
            }
            (
                host,
                bucket("ARCO_INDEXED_TENANT_DATA_BUCKET"),
                bucket("ARCO_INDEXED_TENANT_REGISTRY_BUCKET"),
            )
        };
        assert_ne!(data, registry);
        let prefix = format!("conformance/s3/arco-indexed-tenant/{}/", Uuid::new_v4());
        assert!(
            TARGET
                .set(Self {
                    host,
                    data,
                    registry,
                    prefix,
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

    fn backend(&self, name: &str) -> Arc<dyn StorageBackend> {
        let s3 = Arc::new(S3StorageBackend::new(name).unwrap());
        Arc::new(
            ScopedStorage::new(s3, "bench", "http")
                .unwrap()
                .with_storage_prefix(self.prefix.trim_end_matches('/'))
                .unwrap(),
        )
    }

    fn take(&self) -> Wire {
        std::mem::take(&mut *self.wire.lock().unwrap())
    }
}

fn before(method: &str, host: &str, path: &str, list: Option<&str>, matched: bool, absent: bool) {
    let target = TARGET.get().unwrap();
    assert!(host == target.host);
    let mut parts = path.strip_prefix('/').unwrap().splitn(2, '/');
    let name = parts.next().unwrap();
    assert!(name == target.data || name == target.registry);
    let key = parts.next().unwrap_or_default();
    if let Some(prefix) = list {
        assert!(key.is_empty() && method == "GET" && prefix.starts_with(&target.prefix));
    } else {
        assert!(key.starts_with(&target.prefix));
    }
    assert!(matches!(method, "GET" | "HEAD" | "PUT"));
    assert_eq!(matched || absent, method == "PUT");
    assert!(!(matched && absent));
    let mut wire = target.wire.lock().unwrap();
    *wire.methods.entry(method.to_owned()).or_default() += 1;
    wire.cas_puts += usize::from(matched);
    wire.indexed_head_gets +=
        usize::from(method == "GET" && key.ends_with(arco_indexed_state::HEAD));
    wire.lists += usize::from(list.is_some());
}

fn after(_: &str, retry: usize, status: Option<u16>, delete_marker: bool) {
    assert!(!delete_marker);
    let mut wire = TARGET.get().unwrap().wire.lock().unwrap();
    wire.retries += usize::from(retry > 0);
    *wire.statuses.entry(status.unwrap_or(0)).or_default() += 1;
}

impl Target {
    async fn setup(&self) -> Config {
        let data = self.backend(&self.data);
        let registry = self.backend(&self.registry);
        let operation_id = Uuid::new_v4();
        let bucket = format!("s3://{}", self.data);
        CatalogStorageProvisioner::new_indexed_metastore(
            registry.clone(),
            data.clone(),
            &scope(),
            &bucket,
            operation_id,
        )
        .unwrap()
        .provision()
        .await
        .unwrap();
        mark(&ScopedStorage::new_metastore_scoped(data.clone(), &scope()).unwrap()).await;
        let workspace = ScopedStorage::new(data.clone(), TENANT, WORKSPACE).unwrap();
        activate_ledger_protocol(
            &workspace,
            LedgerDrainAttestation {
                attested_by: "operator".into(),
                deployment_id: "indexed-tenant-bench".into(),
                statement: "new root without writers".into(),
                attested_at_ms: Utc::now().timestamp_millis(),
            },
        )
        .await
        .unwrap();
        mark(&workspace).await;
        let request = IdentityRequest {
            tenant: TENANT.into(),
            operator: "operator".into(),
            issuer: ISSUER.into(),
            claim: "sub".into(),
            key: Uuid::now_v7(),
            command: IdentityCommand::Setup {
                id: ADMIN.into(),
                kind: PrincipalKind::User,
                subject: SUBJECT.into(),
            },
        };
        Box::pin(execute(registry.clone(), data.clone(), &bucket, &request))
            .await
            .unwrap();
        let spec = BootstrapSpec {
            principal: ADMIN.into(),
            break_glass: vec![],
            probe_principals: vec![],
            starter_grants: vec![],
            identity_cut: None,
            binding: Some(IdentityBinding::new(ISSUER, "sub")),
        };
        let ledger = MetastoreLedger::new(workspace)
            .unwrap()
            .published_by_caller();
        Box::pin(ledger.bootstrap_indexed_metastore(
            &spec,
            "operator",
            false,
            registry.clone(),
            &bucket,
            operation_id,
        ))
        .await
        .unwrap();
        let binding = IndexedCatalogConfig {
            tenant_id: TENANT.into(),
            workspace_id: WORKSPACE.into(),
            metastore_id: WORKSPACE.into(),
            registry_bucket: format!("s3://{}", self.registry),
            operation_id,
        };
        Box::pin(PermissionPublisher::open(&binding, &bucket, registry, data))
            .await
            .unwrap()
            .publish()
            .await
            .unwrap();
        let mut config = Config {
            debug: false,
            posture: Posture::Private,
            indexed_catalog: Some(binding),
            indexed_tenant_identity: true,
            ..Config::default()
        };
        config.storage.bucket = Some(bucket);
        config.jwt.hs256_secret = Some(KEY.into());
        config.jwt.issuer = Some(ISSUER.into());
        config.jwt.audience = Some(AUDIENCE.into());
        config
    }

    async fn open(&self, config: Config) -> Router {
        Box::pin(
            Server::with_storage_backend(config, self.backend(&self.data))
                .open_indexed_catalog(self.backend(&self.registry)),
        )
        .await
        .unwrap()
        .test_router()
    }
}

fn outcome(answer: &Answer, expected: StatusCode) -> &'static str {
    if answer.status == expected {
        return "success";
    }
    match answer.body.get("code").and_then(Value::as_str) {
        Some("CATALOG_WRITE_BUSY") => "contention",
        Some("CATALOG_AUTHORITY_MAINTENANCE_BACKPRESSURE") => "maintenance",
        Some("CATALOG_AUTHORITY_UNKNOWN_OUTCOME") => "unknown",
        _ if answer.status == StatusCode::CONFLICT => "conflict",
        _ => "error",
    }
}

// Eight requests start together. Report the elapsed time for the entire burst
// separately from each request's duration, including failed attempts.
async fn burst(server: &Router, names: &[String], write: bool) -> (Vec<Answer>, Value) {
    let expected = if write {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let started = Instant::now();
    let calls = futures::future::join_all(names.iter().map(|name| async move {
        let start = Instant::now();
        let answer = if write {
            create(server, SUBJECT, name, name).await
        } else {
            get(server, SUBJECT, name).await
        };
        (answer, start.elapsed().as_micros())
    }))
    .await;
    let wall_us = started.elapsed().as_micros();
    let wire = TARGET.get().unwrap().take();
    let (answers, mut times): (Vec<_>, Vec<_>) = calls.into_iter().unzip();
    let mut outcomes = BTreeMap::<_, usize>::new();
    for answer in &answers {
        *outcomes.entry(outcome(answer, expected)).or_default() += 1;
    }
    times.sort_unstable();
    let percentile = |rank: usize| times.get((rank * times.len()).div_ceil(100) - 1).unwrap();
    let report = json!({
        "wall_us":wall_us, "p50_us":percentile(50), "p95_us":percentile(95),
        "p99_us":percentile(99), "sorted_us":times, "outcomes":outcomes, "wire":wire,
    });
    (answers, report)
}

#[tokio::test]
#[ignore = "requires two isolated S3 qualification buckets and explicit target selection"]
async fn indexed_tenant_s3() {
    let target = Target::admit();
    let config = Box::pin(target.setup()).await;
    let server = Box::pin(target.open(config.clone())).await;
    let seed = create(&server, SUBJECT, "seed", "seed").await;
    assert_eq!(seed.status, StatusCode::CREATED);
    assert_eq!(get(&server, SUBJECT, "seed").await.raw, seed.raw);
    let setup = target.take();

    let repeated = vec!["seed".to_owned(); WIDTH];
    let names: Vec<_> = (0..WIDTH).map(|i| format!("new{i}")).collect();
    let (reads, warm_get) = burst(&server, &repeated, false).await;
    let (replays, warm_replay) = burst(&server, &repeated, true).await;
    let (writes, unique_create) = burst(&server, &names, true).await;
    drop(server);

    // Reopen both S3 clients and all serving state. A fresh GET must reproduce
    // every acknowledged response, even when other writes raced that commit.
    let start = Instant::now();
    let fresh = Box::pin(target.open(config)).await;
    let open_us = start.elapsed().as_micros();
    let open = target.take();
    let (recovered, cold_get) = burst(&fresh, &names, false).await;
    let verified = writes
        .iter()
        .zip(&recovered)
        .filter(|(written, read)| {
            written.status == StatusCode::CREATED
                && read.status == StatusCode::OK
                && written.raw == read.raw
        })
        .count();
    let report = json!({
        "transport":env::var("ARCO_INDEXED_TENANT_BENCH").unwrap(),
        "region":env::var("AWS_REGION").unwrap(), "prefix":target.prefix, "callers":WIDTH,
        "setup_wire":setup, "warm_get":warm_get, "warm_replay":warm_replay,
        "unique_create":unique_create, "restart_open_us":open_us, "restart_open_wire":open,
        "restart_get":cold_get, "verified_unique_creates":verified,
    });
    println!("{report}");

    for phase in [&warm_get, &warm_replay, &cold_get] {
        assert!(phase.pointer("/wire/methods/PUT").is_none());
        assert_eq!(phase.pointer("/wire/lists").unwrap(), 0);
        assert!(phase.pointer("/wire/methods/GET").is_some());
    }
    for answer in reads {
        assert_eq!(answer.status, StatusCode::OK);
        assert_eq!(answer.raw, seed.raw);
    }
    for answer in replays {
        assert_eq!(answer.status, StatusCode::CREATED);
        assert_eq!(answer.raw, seed.raw);
    }
    assert_eq!(
        verified, WIDTH,
        "one or more creates were refused or could not be verified"
    );
    let ids = writes
        .iter()
        .zip(&names)
        .map(|(answer, name)| {
            assert_eq!(answer.body.get("name").unwrap(), name);
            answer.body.get("id").and_then(Value::as_str).unwrap()
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(ids.len(), WIDTH);
    assert!(
        unique_create
            .pointer("/wire/cas_puts")
            .and_then(Value::as_u64)
            .unwrap()
            >= u64::try_from(WIDTH).unwrap()
    );
}

fn publication_case() -> (publication::Mode, usize) {
    use crate::publication::Mode;
    let width = env::var("ARCO_PUBLICATION_WIDTH").unwrap().parse().unwrap();
    assert!(matches!(width, 1 | 2 | 4 | 8 | 16));
    let mode = match env::var("ARCO_PUBLICATION_MODE").unwrap().as_str() {
        "serial" => Mode::Serial,
        "direct" => Mode::Direct,
        "grouped" => Mode::Grouped,
        "split" if width > 1 => Mode::Split,
        _ => panic!("invalid publication mode or width"),
    };
    (mode, width)
}

#[tokio::test]
#[ignore = "requires two isolated S3 qualification buckets and explicit mode and width"]
async fn indexed_publication_s3() {
    let (mode, width) = publication_case();
    let names: Vec<_> = (0..width).map(|i| format!("new{i}")).collect();
    let target = Target::admit();
    let config = Box::pin(target.setup()).await;
    let (catalog, source) = Box::pin(publication::open(
        target.backend(&target.registry),
        target.backend(&target.data),
        config.storage.bucket.as_deref().unwrap(),
        config.indexed_catalog.as_ref().unwrap().operation_id,
    ))
    .await;
    let seed = publication::execute(
        &catalog,
        &source,
        publication::Mode::Direct,
        &["seed".into()],
    )
    .await;
    assert!(seed.responses.first().unwrap().is_some());
    let setup = target.take();
    let sample = publication::execute(&catalog, &source, mode, &names).await;
    let wire = target.take();
    drop((catalog, source));
    assert_eq!(sample.responses.len(), width);
    assert_eq!(wire.lists, 0);
    assert!(wire.cas_puts > 0);

    let start = Instant::now();
    let fresh = Box::pin(target.open(config)).await;
    let open_us = start.elapsed().as_micros();
    let open = target.take();
    let (reads, cold) = burst(&fresh, &names, false).await;
    let mut accepted = vec![];
    let mut ids = std::collections::BTreeSet::new();
    for ((name, created), read) in names.iter().zip(&sample.responses).zip(&reads) {
        if let Some(raw) = created {
            assert_eq!(read.status, StatusCode::OK, "{}", read.body);
            assert_eq!(&read.raw, raw);
            assert_eq!(read.body["name"], name.as_str());
            assert!(ids.insert(read.body["id"].as_str().unwrap()));
            accepted.push(name.clone());
        } else {
            assert_eq!(read.status, StatusCode::NOT_FOUND, "{}", read.body);
        }
    }
    assert!(!accepted.is_empty());
    let (replies, replay) = burst(&fresh, &accepted, true).await;
    assert_eq!(replies.len(), accepted.len());
    for (reply, raw) in replies.iter().zip(sample.responses.iter().flatten()) {
        assert_eq!(reply.status, StatusCode::CREATED, "{}", reply.body);
        assert_eq!(&reply.raw, raw);
    }
    for phase in [&cold, &replay] {
        assert!(phase.pointer("/wire/methods/PUT").is_none());
        assert_eq!(phase.pointer("/wire/lists").unwrap(), 0);
    }
    let report = json!({
        "transport":env::var("ARCO_INDEXED_TENANT_BENCH").unwrap(),
        "region":env::var("AWS_REGION").unwrap(), "prefix":target.prefix,
        "mode":mode,"width":width,"setup_wire":setup,
        "publication":{"wall_us":sample.wall_us,"completion_us":sample.completion_us,
            "accepted":sample.responses.iter().map(Option::is_some).collect::<Vec<_>>(),
            "verified":accepted.len(),"contention":width-accepted.len(),"wire":wire},
        "restart_open_us":open_us,"restart_open_wire":open,"restart_get":cold,"replay":replay,
    });
    println!("{report}");
    assert_eq!(accepted.len(), width, "contention budget exhausted");
}
