//! Admission for the two staged transport controls. The private launcher is the trust boundary.

use std::collections::BTreeMap;
use std::path::PathBuf;

use reqwest::Url;
use serde::Deserialize;

use super::*;

pub(super) const ADMISSION: &str = "ARCO_RECOVERY_TRANSPORT_ADMISSION";
const CREDENTIALS: [&str; 3] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
];

#[derive(Deserialize)]
struct Launch {
    owner: String,
    region: String,
    bucket: String,
    namespace: String,
    prefix: String,
    trace: PathBuf,
    expires: i64,
    session_sha256: String,
}

type Environment = BTreeMap<std::ffi::OsString, std::ffi::OsString>;

fn validate(
    scope: &Launch,
    proof: &Value,
    inventory: &Value,
    tls: &Value,
    env: &Environment,
    now: i64,
) -> Result<Url, &'static str> {
    let get = |name: &str| {
        env.get(std::ffi::OsStr::new(name))
            .and_then(|value| value.to_str())
    };
    if env.keys().any(|key| {
        !matches!(
            key.to_str(),
            Some(
                ADMISSION
                    | TRACE_DIR
                    | ACTOR_DIR
                    | ACTOR_PHASE
                    | "AWS_ENDPOINT"
                    | "AWS_REGION"
                    | "AWS_EC2_METADATA_DISABLED"
                    | "AWS_VIRTUAL_HOSTED_STYLE_REQUEST"
                    | "ARCO_RECOVERY_S3_BUCKET"
                    | "ARCO_RECOVERY_S3_PREFIX"
                    | "ARCO_RECOVERY_S3_HOST"
            )
        ) && !CREDENTIALS
            .iter()
            .any(|name| key.as_os_str() == std::ffi::OsStr::new(name))
    }) || get("AWS_EC2_METADATA_DISABLED") != Some("true")
        || get("AWS_VIRTUAL_HOSTED_STYLE_REQUEST") != Some("false")
    {
        return Err("staging requires the isolated signed path-style client environment");
    }
    let host = format!("s3.{}.amazonaws.com", scope.region);
    let endpoint = format!("https://{host}");
    if !scope
        .region
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
        || scope.region.is_empty()
        || get("AWS_ENDPOINT") != Some(&endpoint)
        || get("ARCO_RECOVERY_S3_HOST") != Some(&host)
        || get("AWS_REGION") != Some(&scope.region)
        || tls["host"] != host
        || !matches!(tls["version"].as_str(), Some("TLSv1.2" | "TLSv1.3"))
    {
        return Err("staging requires the admitted regional AWS HTTPS endpoint and verified TLS");
    }
    let segment = |part: &str| {
        !part.is_empty()
            && part
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    };
    let namespace_ok = scope
        .namespace
        .strip_suffix('/')
        .is_some_and(|base| base.split('/').all(segment));
    let prefix_ok = scope
        .prefix
        .strip_prefix(&scope.namespace)
        .and_then(|part| part.strip_prefix("moraine-one-put-recovery-"))
        .is_some_and(|id| id.len() == 32 && id.bytes().all(|byte| byte.is_ascii_hexdigit()));
    if !(namespace_ok && prefix_ok)
        || scope.owner.len() != 12
        || !scope.owner.bytes().all(|byte| byte.is_ascii_digit())
        || get("ARCO_RECOVERY_S3_BUCKET") != Some(&scope.bucket)
        || get("ARCO_RECOVERY_S3_PREFIX") != Some(&scope.prefix)
        || get(TRACE_DIR).map(Path::new) != Some(scope.trace.as_path())
        || inventory["Prefix"] != format!("{}/", scope.prefix)
    {
        return Err("staging launch and inventory must share the admitted scope");
    }
    if proof
        != &json!({
            "passed": true,
            "version_history_empty": true,
            "versioning_enabled": true,
            "separate_inventory_identity": true,
            "actor_probe_codes": {
                "head-object": "404", "get-object": "NoSuchKey",
                "list-objects-v2-sibling": "AccessDenied", "head-object-sibling": "403",
                "list-object-versions": "AccessDenied",
            },
        })
        || inventory["IsTruncated"] != false
        || ["Versions", "DeleteMarkers"].iter().any(|key| {
            inventory
                .get(*key)
                .is_some_and(|rows| rows.as_array().is_none_or(|rows| !rows.is_empty()))
        })
    {
        return Err(
            "staging requires fresh empty version history and the approved sibling controls",
        );
    }
    let session = CREDENTIALS.map(|key| get(key).filter(|value| !value.is_empty()));
    let [Some(key), Some(secret), Some(token)] = session else {
        return Err("staging requires the admitted temporary STS session");
    };
    if scope.expires <= now
        || sha256(format!("{key}\0{secret}\0{token}").as_bytes()) != scope.session_sha256
    {
        return Err("staging STS session differs or expired");
    }
    Url::parse(&endpoint).map_err(|_| "invalid regional AWS endpoint")
}

pub(super) fn admit(child: Option<(&Path, &str)>) -> (PathBuf, Url) {
    let launch = std::env::var_os(ADMISSION).expect("private staging launch required");
    let launch = Path::new(&launch);
    let receipts = launch.parent().expect("private staging receipts required");
    let read = |path: &Path| fs::read(path).expect("private staging prerequisite unavailable");
    let scope: Launch = serde_json::from_slice(&read(launch))
        .unwrap_or_else(|_| panic!("invalid staging launch schema"));
    let receipt = |name| {
        serde_json::from_slice(&read(&receipts.join(name)))
            .unwrap_or_else(|_| panic!("invalid staging prerequisite"))
    };
    let endpoint = validate(
        &scope,
        &receipt("admission.json"),
        &receipt("versions-before-launch.json"),
        &receipt("regional-tls.json"),
        &std::env::vars_os().collect(),
        chrono::Utc::now().timestamp(),
    )
    .unwrap_or_else(|reason| panic!("{reason}"));
    let started = receipts.join("actor-started");
    if let Some((dir, phase)) = child {
        assert!(
            started.is_file()
                && dir.canonicalize().is_ok_and(|canonical| canonical == dir)
                && dir.parent().and_then(Path::parent) == Some(scope.trace.as_path())
                && dir
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|case| {
                        s3::is_transport_phase(case)
                            && (case == phase || matches!(phase, "reconcile" | "reconcile-replay"))
                    }),
            "invalid staged child case or phase"
        );
    } else {
        assert!(std::env::var_os(ACTOR_DIR).is_none() && std::env::var_os(ACTOR_PHASE).is_none());
        File::create_new(started).expect("staging admission already consumed or unavailable");
    }
    (scope.trace, endpoint)
}

#[test]
fn staging_offline_admission() {
    let scope = Launch {
        owner: "000000000000".into(),
        region: "us-east-1".into(),
        bucket: "offline-fixture".into(),
        namespace: "fixture/".into(),
        prefix: "fixture/moraine-one-put-recovery-00000000000000000000000000000000".into(),
        trace: "/synthetic".into(),
        expires: 2,
        session_sha256: sha256(b"synthetic-key\0synthetic-secret\0synthetic-token"),
    };
    let host = "s3.us-east-1.amazonaws.com";
    let endpoint = "https://s3.us-east-1.amazonaws.com";
    let env: Environment = [
        ("AWS_ENDPOINT", endpoint),
        ("AWS_REGION", "us-east-1"),
        ("ARCO_RECOVERY_S3_HOST", host),
        ("ARCO_RECOVERY_S3_BUCKET", &scope.bucket),
        ("ARCO_RECOVERY_S3_PREFIX", &scope.prefix),
        (TRACE_DIR, "/synthetic"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false"),
        ("AWS_ACCESS_KEY_ID", "synthetic-key"),
        ("AWS_SECRET_ACCESS_KEY", "synthetic-secret"),
        ("AWS_SESSION_TOKEN", "synthetic-token"),
    ]
    .map(|(key, value)| (key.into(), value.into()))
    .into();
    let proof = json!({"passed": true, "separate_inventory_identity": true,
    "version_history_empty": true, "versioning_enabled": true, "actor_probe_codes": {
        "head-object": "404", "get-object": "NoSuchKey", "list-objects-v2-sibling": "AccessDenied",
        "head-object-sibling": "403", "list-object-versions": "AccessDenied",
    }});
    let inventory = json!({"Prefix": format!("{}/", scope.prefix), "IsTruncated": false});
    let tls = json!({"host": host, "version": "TLSv1.3"});
    assert_eq!(
        validate(&scope, &proof, &inventory, &tls, &env, 1)
            .unwrap()
            .as_str(),
        format!("{endpoint}/")
    );
    for (key, value) in [
        ("AWS_ENDPOINT", "https://s3.us-west-2.amazonaws.com"),
        ("AWS_ENDPOINT", "http://s3.us-east-1.amazonaws.com"),
        ("AWS_ENDPOINT", "https://s3.us-east-1.amazonaws.com:8443"),
        ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
        ("AWS_ALLOW_HTTP", "true"),
        ("https_proxy", "http://127.0.0.1:1"),
        ("SSL_CERT_FILE", "/synthetic"),
        ("AWS_SKIP_SIGNATURE", "true"),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
        ("ARCO_RECOVERY_S3_BUCKET", "other-bucket"),
        ("ARCO_RECOVERY_S3_PREFIX", "fixture/sibling"),
        ("AWS_SESSION_TOKEN", "different-session"),
        (s3::WIRE_ENDPOINT, "http://127.0.0.1:1"),
    ] {
        let mut rejected = env.clone();
        rejected.insert(key.into(), value.into());
        assert!(
            validate(&scope, &proof, &inventory, &tls, &rejected, 1).is_err(),
            "{key}"
        );
    }
    let mut no_session = env.clone();
    no_session.remove(std::ffi::OsStr::new("AWS_SESSION_TOKEN"));
    assert!(validate(&scope, &proof, &inventory, &tls, &no_session, 1).is_err());
    assert!(validate(&scope, &proof, &inventory, &tls, &env, 2).is_err());
    let mut no_denial = proof.clone();
    no_denial["actor_probe_codes"]["head-object-sibling"] = Value::Null;
    assert!(validate(&scope, &no_denial, &inventory, &tls, &env, 1).is_err());
    let mut occupied = inventory.clone();
    occupied["DeleteMarkers"] = json!([{}]);
    assert!(validate(&scope, &proof, &occupied, &tls, &env, 1).is_err());
}

#[test]
fn staging_offline_entry_points() {
    let module = module_path!().split_once("::").unwrap().1;
    let parent = module.strip_suffix("::staging").unwrap();
    let run = |test: &str, env: &[(&str, &str)]| {
        process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", test])
            .env_clear()
            .envs(env.iter().copied())
            .output()
            .unwrap()
    };
    let missing = run(&format!("{parent}::recovery_transport_staging"), &[]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stdout).contains("private staging launch required"));
    let missing = run(
        &format!("{parent}::recovery_actor"),
        &[
            (ADMISSION, "/synthetic/missing"),
            (ACTOR_DIR, "/synthetic/transport-unforwarded"),
            (ACTOR_PHASE, "reconcile"),
        ],
    );
    assert!(!missing.status.success());
    assert!(
        String::from_utf8_lossy(&missing.stdout)
            .contains("private staging prerequisite unavailable")
    );
    let loopback = run(
        &format!("{module}::emulator_admission"),
        &[
            ("AWS_ENDPOINT", "http://127.0.0.1:9000"),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ALLOW_HTTP", "true"),
            ("ARCO_RECOVERY_S3_BUCKET", "arco-conformance"),
            ("ARCO_RECOVERY_S3_HOST", "127.0.0.1"),
            ("ARCO_RECOVERY_S3_PREFIX", "recovery-123-1"),
        ],
    );
    assert!(
        loopback.status.success(),
        "hosted loopback admission must still accept the CI profile"
    );
}

#[test]
#[ignore = "offline child of staging_offline_entry_points"]
fn emulator_admission() {
    s3::Target::from_env()
        .unwrap()
        .loopback_transport_endpoint();
}
