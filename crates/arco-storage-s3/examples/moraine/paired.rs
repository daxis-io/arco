//! Matched format-9 keyed creates through the reviewed warm actor's bound route.
use super::{Result, TENANT, emit, keyed::catalog_value, moraine::NoDelivery};
use arco_catalog::{
    CatalogAuthority, CatalogAuthorityBinding, CatalogAuthorityBindings, ControlCatalogAuthority,
    StateScope, WriteOptions,
};
use arco_core::ScopedStorage;
use serde_json::{Value, json};
use std::sync::Arc;

fn bind(
    store: ScopedStorage,
    workspace: &str,
    bindings: &CatalogAuthorityBindings,
) -> Result<ControlCatalogAuthority> {
    let CatalogAuthority::ControlV1(authority) = CatalogAuthority::control_v1_bound(
        store,
        StateScope::new(TENANT, workspace, "catalog"),
        bindings,
    )?
    else {
        return Err("expected the bound control authority".into());
    };
    Ok(authority.with_projection_notifier(Arc::new(NoDelivery)))
}

async fn create(authority: &ControlCatalogAuthority, name: &str) -> Result<Value> {
    let options = WriteOptions::with_idempotency(format!("paired-{name}"))
        .with_actor(format!("api:{TENANT}"))
        .with_request_id(format!("paired-{name}"));
    let value = authority
        .create_catalog(name, Some(&format!("description of {name}")), options)
        .await?;
    Ok(catalog_value(&value))
}

pub async fn run(
    store: ScopedStorage,
    workspace: &str,
    command: &str,
    args: &[String],
) -> Result<Value> {
    let bindings = CatalogAuthorityBindings::new_with_continuation_key(
        [CatalogAuthorityBinding::control_v1(TENANT, workspace)],
        &[42; 32],
    )?;
    let authority = bind(store.clone(), workspace, &bindings)?;
    match (command, args) {
        ("paired-seed", []) => {
            emit(&json!({"phase":"seed"}))?;
            create(&authority, "seed").await
        }
        ("paired-measure", [residency]) => {
            emit(&json!({"phase":"prime-directory"}))?;
            let seed = authority.get_catalog("seed").await?.ok_or("missing seed")?;
            match residency.as_str() {
                "certificate-cold" => (),
                "fully-resident" => {
                    emit(&json!({"phase":"prime-certificate"}))?;
                    if authority.test_prime_format9_replay().await? != 1 {
                        return Err("expected one seeded projection intent".into());
                    }
                }
                _ => return Err("unknown residency case".into()),
            }
            // Resolve the measured command through the same exact-root registry again.
            let measured = bind(store, workspace, &bindings)?;
            let entries = measured.test_format9_replay_residency();
            let statistics = bindings.test_read_cache_statistics();
            emit(
                &json!({"cache_before":entries,"statistics":statistics,"seed":catalog_value(&seed)}),
            )?;
            let certificates = usize::from(residency == "fully-resident");
            if !matches!(entries, Some([1, actual, blocks]) if actual == certificates && blocks > 0)
                || statistics.len() != 1
            {
                return Err("unexpected directory, certificate or block residency".into());
            }
            emit(&json!({"phase":"create"}))?;
            let created = create(&measured, "measured").await?;
            Ok(
                json!({"created":created,"cache_after":measured.test_format9_replay_residency(),
                "statistics":bindings.test_read_cache_statistics()}),
            )
        }
        ("paired-verify", []) => {
            emit(&json!({"phase":"readback"}))?;
            let seed = authority.get_catalog("seed").await?.ok_or("missing seed")?;
            let read = authority
                .get_catalog("measured")
                .await?
                .ok_or("missing create")?;
            emit(&json!({"phase":"replay"}))?;
            let replayed = create(&authority, "measured").await?;
            Ok(
                json!({"seed":catalog_value(&seed),"readback":catalog_value(&read),"replayed":replayed}),
            )
        }
        _ => Err("invalid paired measurement command".into()),
    }
}
