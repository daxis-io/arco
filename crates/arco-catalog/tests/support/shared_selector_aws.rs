//! Admission checks and pre-send PUT limits for the staged selector actor.

use std::ffi::OsStr;

use super::*;

const CREDENTIALS: [&str; 3] = [
    "AWS_ACCESS_KEY_ID",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
];
const MUTATION: [&str; 4] = ["transaction", "segment", "index", "manifest"];

fn launch_record() -> Value {
    let path = std::env::var_os(ADMISSION)
        .unwrap_or_else(|| panic!("use the independently approved staging launcher"));
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

pub(super) fn verify_binary(path: &Path) {
    use std::io::Read as _;

    use sha2::{Digest, Sha256};

    let mut file = fs::File::open(path).unwrap();
    let mut hash = Sha256::new();
    let mut buffer = [0; 8192];
    loop {
        let read = file.read(&mut buffer).unwrap();
        if read == 0 {
            break;
        }
        hash.update(&buffer[..read]);
    }
    assert_eq!(
        launch_record()["binary_sha256"],
        hex::encode(hash.finalize())
    );
}

pub(super) fn admit() -> (String, String, String) {
    let record = launch_record();
    let field = |name: &str| record[name].as_str().unwrap();
    let (region, bucket, namespace, prefix) = (
        field("region"),
        field("bucket"),
        field("namespace"),
        field("prefix"),
    );
    assert!(identifier(region) && !bucket.is_empty() && bucket.split('.').all(identifier));
    assert!(
        namespace
            .strip_suffix('/')
            .is_some_and(|part| part.split('/').all(identifier))
    );
    let run = prefix
        .strip_prefix(namespace)
        .unwrap()
        .strip_prefix("catalog-shared-selector-")
        .unwrap();
    assert!(
        run.len() == 32
            && run
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    let host = format!("s3.{region}.amazonaws.com");
    let endpoint = format!("https://{host}");
    assert_eq!(field("endpoint"), endpoint);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(record["expires"].as_u64().unwrap() > now);

    let settings = [
        ("AWS_ENDPOINT", endpoint.as_str()),
        ("AWS_REGION", region),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false"),
        ("AWS_EC2_METADATA_DISABLED", "true"),
    ];
    for (key, value) in settings {
        assert_eq!(std::env::var(key).as_deref(), Ok(value));
    }
    assert!(
        CREDENTIALS
            .iter()
            .all(|name| std::env::var(name).is_ok_and(|value| !value.is_empty()))
    );
    assert!(
        std::env::vars_os().all(|(key, _)| allowed_environment_key(&key, &settings)),
        "staging requires an isolated signed client environment"
    );
    (host, bucket.into(), prefix.into())
}

fn allowed_environment_key(key: &OsStr, settings: &[(&str, &str)]) -> bool {
    key.to_str().is_some_and(|key| {
        matches!(key, ADMISSION | DIRECTORY | PHASE)
            || CREDENTIALS.contains(&key)
            || settings.iter().any(|(name, _)| *name == key)
            // Foundation can add this variable after the macOS launcher clears its environment.
            || (cfg!(target_os = "macos") && key == "__CF_USER_TEXT_ENCODING")
    })
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

pub(super) fn scoped_key(key: &str, child: Option<&str>) -> bool {
    let Some((workspace, object)) = key
        .strip_prefix("tenant=synthetic-tenant/workspace=")
        .and_then(|key| key.split_once('/'))
    else {
        return false;
    };
    WORKSPACES.contains(&workspace)
        && (child.is_none() || workspace == "process-gap")
        && object.split('/').all(|segment| !segment.is_empty())
        && ScopedStorage::validate_path(object).is_ok()
}

pub(super) fn write_class(key: &str, matched: bool, create_only: bool) -> Option<&'static str> {
    if matched {
        return (!create_only && key == shared_selector::HEAD).then_some("cas");
    }
    if !create_only {
        return None;
    }
    if key == FORMAT_MARKER_PATH {
        return Some("marker");
    }
    let object = key.strip_prefix("control/v1/domains/catalog/")?;
    if object == "head/current.json" {
        return Some("head");
    }
    for (dir, suffix, class) in [
        ("transactions/", ".json", "transaction"),
        ("segments/l0/", ".arrow", "segment"),
        ("indexes/", ".idx", "index"),
        ("manifests/", ".json", "manifest"),
    ] {
        if object
            .strip_prefix(dir)
            .and_then(|key| key.strip_suffix(suffix))
            .is_some_and(identifier)
        {
            return Some(class);
        }
    }
    let uuid = |key: &str| uuid::Uuid::parse_str(key).is_ok_and(|id| id.to_string() == key);
    if object
        .strip_prefix("synthetic-attachment/attempts/")
        .and_then(|key| key.strip_suffix(".json"))
        .is_some_and(uuid)
    {
        return Some("claim");
    }
    if object
        .strip_prefix("synthetic-attachment/wal/1-")
        .and_then(|key| key.strip_suffix("/00000000000000000001"))
        .is_some_and(uuid)
    {
        return Some("slot");
    }
    None
}

pub(super) fn budget(selector: &str, phase: &str, child: Option<&str>) -> Vec<&'static str> {
    let workspace = selector
        .strip_prefix("tenant=synthetic-tenant/workspace=")
        .and_then(|key| key.split_once('/'))
        .unwrap()
        .0;
    match (workspace, phase, child) {
        (_, "seed-start", None) => [MUTATION.as_slice(), &["marker", "head"]].concat(),
        ("process-gap", "seeded", None) => vec!["claim", "claim"],
        (_, "seeded", None) => [MUTATION.as_slice(), &["claim"]].concat(),
        (_, "prepared" | "winner-complete" | "revalidated", None)
        | ("process-gap", "attach-start", Some("attach")) => vec!["cas"],
        ("direct-wins", "stale-complete", None) => vec!["claim"],
        ("attachment-wins", "owner-start", None)
        | ("process-gap", "route-start", Some("verified")) => {
            [MUTATION.as_slice(), &["slot"]].concat()
        }
        _ => vec![],
    }
}

#[test]
fn staging_environment_is_strict() {
    let allowed = |key| allowed_environment_key(key, &[("AWS_REGION", "us-west-2")]);
    assert!(allowed(OsStr::new(ADMISSION)));
    assert!(allowed(OsStr::new("AWS_ACCESS_KEY_ID")));
    assert!(allowed(OsStr::new("AWS_REGION")));
    assert_eq!(
        allowed(OsStr::new("__CF_USER_TEXT_ENCODING")),
        cfg!(target_os = "macos")
    );
    for key in [
        "__CF_USER_TEXT_ENCODING_",
        "__CF_USER_TEXT_encoding",
        "AWS_ENDPOINT_URL_S3",
        "HTTPS_PROXY",
        "",
        "AWS_REGION=",
    ] {
        assert!(!allowed(OsStr::new(key)), "accepted {key:?}");
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt as _;

        assert!(!allowed(OsStr::from_bytes(b"__CF_USER_TEXT_ENCODING\xff")));
    }
}

#[test]
fn staging_scope_and_write_budget() {
    let fixture = Fixture::new("process-gap");
    let head = fixture.key.as_str();
    assert!(scoped_key(head, Some("attach")));
    assert!(!scoped_key(
        &head.replace("process-gap", "direct-wins"),
        Some("attach")
    ));
    assert!(!scoped_key(&head.replace("head/", "../"), None));
    assert!(!scoped_key(&head.replace("head/", "%2e%2e/"), None));
    assert_eq!(write_class(shared_selector::HEAD, true, false), Some("cas"));
    assert_eq!(write_class(shared_selector::HEAD, true, true), None);
    assert_eq!(write_class(shared_selector::HEAD, false, false), None);
    assert_eq!(
        write_class(
            "control/v1/domains/catalog/manifests/../unknown.json",
            false,
            true
        ),
        None
    );
    assert!(budget(head, "route-start", Some("absent")).is_empty());
    assert!(budget(head, "route-start", Some("stale")).is_empty());
    assert!(budget(head, "route-start", Some("wrong")).is_empty());
    assert_eq!(budget(head, "attach-start", Some("attach")), ["cas"]);
    assert_eq!(budget(head, "route-start", Some("verified")).len(), 5);
}
