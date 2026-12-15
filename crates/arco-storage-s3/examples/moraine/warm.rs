//! One backend owns both S3 clients for the seed and both measured publications.
use super::{Result, TENANT, emit, inline, keyed_create, moraine};
use arco_catalog::authz::formats::{FormatAccess, load_format_gate};
use arco_catalog::{
    CatalogAuthority, CatalogAuthorityBinding, CatalogAuthorityBindings, StateScope,
};
use arco_core::ScopedStorage;
use serde_json::{Value, json};
use std::{sync::Arc, time::Instant};

async fn stock_create(
    store: ScopedStorage,
    workspace: &str,
    bindings: &CatalogAuthorityBindings,
    args: &[String; 3],
) -> Result<Value> {
    let CatalogAuthority::ControlV1(authority) = CatalogAuthority::control_v1_bound(
        store,
        StateScope::new(TENANT, workspace, "catalog"),
        bindings,
    )?
    else {
        return Err("expected bound control authority".into());
    };
    let authority = authority.with_projection_notifier(Arc::new(moraine::NoDelivery));
    let [key, name, description] = args;
    Ok(json!({"status":"returned","value":keyed_create(&authority,key,name,description).await?}))
}

pub async fn replay(store: ScopedStorage, workspace: &str, args: &[String]) -> Result<Value> {
    let [arm, args @ ..] = args else {
        return Err("expected replay arm and request".into());
    };
    let args: &[String; 3] = args.try_into()?;
    match arm.as_str() {
        "stock" => {
            let bindings = CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1(
                TENANT, workspace,
            )])?;
            stock_create(store, workspace, &bindings, args).await
        }
        "inline" => Box::pin(inline::replay_warm(&store, workspace, args, 4)).await,
        "canonical" => Box::pin(inline::replay_warm(&store, workspace, args, 0)).await,
        _ => Err("unknown replay arm".into()),
    }
}

pub async fn pair(store: ScopedStorage, workspace: &str, args: &[String]) -> Result<Value> {
    let [arm, seed, first, second] = args else {
        return Err("expected arm and three keys".into());
    };
    let successor = match arm.as_str() {
        "stock" => "stock",
        "inline" => "inline-successor",
        "canonical" => "inline-canonical",
        _ => return Err("unknown pair".into()),
    };
    let bindings =
        CatalogAuthorityBindings::new([CatalogAuthorityBinding::control_v1(TENANT, workspace)])?;
    let mut acks = Vec::new();
    for (phase, key, command) in [
        ("seed", seed, "stock"),
        (
            "first",
            first,
            if arm == "stock" {
                "stock"
            } else {
                "inline-retention-first"
            },
        ),
        ("second", second, successor),
    ] {
        let args = [
            key.clone(),
            phase.to_owned(),
            format!("description of {phase}"),
        ];
        emit(&json!({"phase":phase}))?;
        let start = Instant::now();
        let ack = if command == "stock" {
            stock_create(store.clone(), workspace, &bindings, &args).await?
        } else {
            // The private renderer has no copy of the scope's provider marker.
            if load_format_gate(&store, FormatAccess::Write)
                .await?
                .is_active()
            {
                return Err("warm inline comparison requires a pre-marker scope".into());
            }
            Box::pin(inline::operation(
                store.clone(),
                workspace,
                command,
                &args,
                true,
            ))
            .await?
        };
        acks.push(json!({"ack":ack,"elapsed_ns":start.elapsed().as_nanos()}));
    }
    Ok(json!({"status":"paired","value":acks}))
}
