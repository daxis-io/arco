//! Isolated lost-ack, successor and collection actors.
use super::{Result, SCOPE, TENANT, emit, inline, keyed_create, moraine};
use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::{ControlCatalogAuthority, StateScope};
use arco_core::ScopedStorage;
use arco_core::storage::{WritePrecondition, WriteResult};
use serde_json::{Value, json};
use std::sync::{Arc, OnceLock};

pub static COMMAND: OnceLock<String> = OnceLock::new();
const WORKSPACE: &str = "inline-proof-retention-combined";
const CATALOG: &str = "control/v1/domains/catalog/";
const HEAD: &str = "control/v1/domains/catalog/head/current.json";
const ORPHAN: &str = "control/v1/domains/catalog/indexes/qualification-orphan.idx";

pub fn admit(
    command: &str,
    method: &str,
    host: &str,
    path: &str,
    prefix: Option<&str>,
    if_match: bool,
) -> Result<()> {
    let (expected, root) = SCOPE.get().ok_or("missing scope")?;
    let (bucket, workspace) = root
        .trim_start_matches('/')
        .split_once('/')
        .ok_or("scope")?;
    if host != expected {
        return Err("host".into());
    }
    let object = if matches!(command, "snapshot" | "collect")
        && method == "GET"
        && path.trim_end_matches('/') == format!("/{bucket}")
        && prefix == Some(&format!("{}{CATALOG}", workspace.replace("%3D", "=")))
    {
        "LIST"
    } else {
        let object = path
            .strip_prefix(root)
            .filter(|p| {
                p.starts_with(CATALOG)
                    || (matches!(command, "seed" | "first" | "successor")
                        && matches!(method, "HEAD" | "GET")
                        && *p == "manifests/format-capability-marker.json")
            })
            .ok_or("catalog path")?;
        let allowed = match (method, command) {
            ("HEAD", "orphan-absent") | ("PUT", "orphan") | ("DELETE", "collect") => {
                object == ORPHAN
            }
            (_, "orphan-absent") => false,
            ("GET" | "HEAD", _) | ("PUT", "seed") => true,
            ("PUT", "first") => object == HEAD && if_match,
            ("PUT", "successor") => object != HEAD || if_match,
            _ => false,
        };
        if !allowed {
            return Err("method or object".into());
        }
        object
    };
    Ok(emit(
        &json!({"dispatch":method,"object":object,"if_match":if_match}),
    )?)
}

pub async fn run(
    store: ScopedStorage,
    workspace: &str,
    command: &str,
    args: &[String],
) -> Result<Value> {
    if workspace != WORKSPACE {
        return Err("dedicated combined workspace required".into());
    }
    let command = command.strip_prefix("combined-").ok_or("command")?;
    COMMAND
        .set(command.into())
        .map_err(|_| "duplicate command")?;
    match (command, args) {
        ("seed", [key, name, description]) => {
            let authority =
                ControlCatalogAuthority::new(store, StateScope::new(TENANT, workspace, "catalog"))?
                    .with_projection_notifier(Arc::new(moraine::NoDelivery));
            Ok(
                json!({"status":"returned","value":keyed_create(&authority,key,name,description).await?}),
            )
        }
        ("orphan", []) => {
            if !matches!(
                store
                    .put_raw(
                        ORPHAN,
                        "disposable qualification orphan".into(),
                        WritePrecondition::DoesNotExist
                    )
                    .await?,
                WriteResult::Success { .. }
            ) {
                return Err("orphan already exists".into());
            }
            Ok(json!({"status":"created"}))
        }
        ("orphan-absent", []) => {
            if store.head_raw(ORPHAN).await?.is_some() {
                return Err("orphan is still visible".into());
            }
            Ok(json!({"status":"not-found"}))
        }
        ("snapshot", []) => {
            let page = store.list_page_meta(CATALOG, None, 64).await?;
            if page.next_start_after.is_some() {
                return Err("incomplete inventory".into());
            }
            let mut objects = serde_json::Map::new();
            for o in page.objects {
                objects.insert(o.path.to_string(), json!({"etag":o.etag,"size":o.size,"modified":o.last_modified,"version":o.version}));
            }
            let image = serde_json::from_slice::<Value>(&store.get_raw(HEAD).await?)?;
            Ok(json!({"status":"snapshot","objects":objects,"head":image}))
        }
        _ => {
            let operation = match command {
                "first" => "inline-retention-first",
                "successor" => "inline-successor",
                "exact" => "inline-exact",
                "replay" => "inline-replay",
                "collect" => "inline-collect",
                _ => return Err("unknown operation".into()),
            };
            // Like the warm benchmark, the private renderer requires a pre-marker scope.
            if matches!(command, "first" | "successor")
                && load_format_gate(&store, FormatAccess::Write)
                    .await?
                    .is_active()
            {
                return Err("combined inline qualification requires a pre-marker scope".into());
            }
            Box::pin(inline::operation(store, workspace, operation, args, false)).await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn successor_requires_if_match_for_head_put() -> Result<()> {
        let root = "/test/tenant%3Dmoraine/workspace%3Dinline-proof-retention-combined/";
        SCOPE
            .set(("example.test".into(), root.into()))
            .map_err(|_| "duplicate scope")?;
        let path = format!("{root}{HEAD}");
        assert!(admit("successor", "PUT", "example.test", &path, None, false).is_err());
        admit("successor", "PUT", "example.test", &path, None, true)?;
        Ok(())
    }
}
