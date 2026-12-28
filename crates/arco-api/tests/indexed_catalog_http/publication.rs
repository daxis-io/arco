//! One fresh caller record per command and one marker per submission.
use super::*;
use arco_catalog::CatalogError;
use arco_catalog::authz::enforce::CatalogCaller;
use arco_catalog::catalog_authority::IndexedCatalog;
use arco_catalog::storage_allocation::TenantIdentityProvisioner;
use arco_uc::MetastorePermissionSource;
use arco_uc::permissions::{CompiledPermissionSource, RequestMarker};
use std::time::Instant;

pub(super) async fn open(
    registry: Arc<dyn StorageBackend>,
    data: Arc<dyn StorageBackend>,
    bucket: &str,
    operation_id: Uuid,
) -> (IndexedCatalog, MetastorePermissionSource) {
    let root =
        TenantIdentityProvisioner::open_ready(registry.clone(), data.clone(), TENANT, bucket)
            .await
            .unwrap();
    let source = MetastorePermissionSource::for_tenant_identity(data.clone(), root.operation_id());
    let provisioner = CatalogStorageProvisioner::new_indexed_metastore(
        registry,
        data,
        &scope(),
        bucket,
        operation_id,
    )
    .unwrap();
    provisioner
        .observe_indexed_permissions(source.position_recorder(&scope()).unwrap())
        .unwrap();
    let catalog = provisioner.open_indexed_catalog().await.unwrap();
    let permissions = &source;
    let catalog = Box::pin(catalog.with_tenant_identity(
        root,
        IdentityBinding::new(ISSUER, "sub"),
        |scope, pin| async move {
            permissions
                .enforcing_for_request(&scope, &pin, &RequestMarker::default())
                .await
        },
    ))
    .await
    .unwrap();
    (catalog, source)
}

#[derive(Clone, Copy, Debug, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Mode {
    Direct,
    Serial,
    Grouped,
    Split,
}

pub(super) struct Sample {
    // In input order. None means definite contention. Any other error,
    // particularly Unknown, invalidates the trial.
    pub responses: Vec<Option<String>>,
    pub completion_us: Vec<u128>,
    pub wall_us: u128,
}

pub(super) async fn execute(
    catalog: &IndexedCatalog,
    source: &MetastorePermissionSource,
    mode: Mode,
    names: &[String],
) -> Sample {
    let started = Instant::now();
    let caller = || {
        CatalogCaller::new(
            "external-login",
            scope(),
            Some(IdentityBinding::new(ISSUER, "sub")),
        )
    };
    let single = |name| async move {
        let marker = &RequestMarker::default();
        let outcome = catalog
            .create_catalog_pinned(name, caller(), &key(name), |scope, pin| async move {
                source.enforcing_for_request(&scope, &pin, marker).await
            })
            .await;
        (outcome, started.elapsed().as_micros())
    };
    let mut results = Vec::with_capacity(names.len());
    match mode {
        Mode::Direct => {
            results =
                futures::future::join_all(names.iter().map(|name| single(name.as_str()))).await;
        }
        Mode::Serial => {
            for name in names {
                results.push(single(name).await);
            }
        }
        Mode::Grouped | Mode::Split => {
            let width = if matches!(mode, Mode::Split) {
                names.len() / 2
            } else {
                names.len()
            };
            let groups = names.chunks(width).map(|members| async move {
                let keys: Vec<_> = members.iter().map(|name| key(name)).collect();
                let inputs = members
                    .iter()
                    .zip(&keys)
                    .map(|(name, id)| (name.as_str(), caller(), id.as_str()))
                    .collect();
                let marker = &RequestMarker::default();
                let answers = Box::pin(
                    catalog.benchmark_catalog_group(inputs, |scope, pin| async move {
                        source.enforcing_for_request(&scope, &pin, marker).await
                    }),
                )
                .await
                .unwrap();
                assert_eq!(answers.len(), members.len());
                let elapsed = started.elapsed().as_micros();
                answers.into_iter().map(move |answer| (answer, elapsed))
            });
            for group in futures::future::join_all(groups).await {
                results.extend(group);
            }
        }
    }
    let wall_us = started.elapsed().as_micros();
    let (responses, completion_us) = results
        .into_iter()
        .map(|(outcome, us)| {
            let response = match outcome {
                Ok(raw) => Some(raw.get().to_owned()),
                Err(CatalogError::ConflictBudgetExhausted { .. }) => None,
                Err(other) => panic!("unclassified or uncertain publication: {other:?}"),
            };
            (response, us)
        })
        .unzip();
    Sample {
        responses,
        completion_us,
        wall_us,
    }
}
