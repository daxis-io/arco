//! Kernel reads metadata from the same coordinator-pinned objects as the governed route.

use std::error::Error;
use std::sync::Arc;

use arco_core::storage::{MemoryBackend, WritePrecondition};
use arco_core::{DeltaPaths, ScopedStorage};
use arco_delta::coordinator::finalized_log::PinnedReadError;
use arco_delta::{DeltaCommitCoordinator, DeltaError};
use bytes::Bytes;
use chrono::Utc;
use delta_kernel::Snapshot;
use delta_kernel::schema::DataType;
use delta_kernel_default_engine::DefaultEngineBuilder;
use object_store::{ObjectStoreExt as _, memory::InMemory, path::Path};
use uuid::Uuid;

#[path = "../../../crates/arco-api/tests/support/delta_log_fixture.rs"]
mod fixture;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn scoped_store() -> ScopedStorage {
    ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap()
}

async fn append(coordinator: &DeltaCommitCoordinator, bytes: Bytes) -> TestResult {
    coordinator
        .commit_owner_append(&Uuid::now_v7().to_string(), bytes, Utc::now())
        .await?;
    Ok(())
}

const VIEW_BUDGET: u64 = 1024 * 1024;

async fn kernel_view(
    coordinator: &DeltaCommitCoordinator,
    version: i64,
    mut remaining: u64,
) -> TestResult<InMemory> {
    let view = InMemory::new();
    for entry in coordinator.finalized_log_objects(version).await? {
        let bytes = entry.read(remaining).await?;
        remaining -= u64::try_from(bytes.len())?;
        view.put(&Path::parse(entry.relative_path())?, bytes.into())
            .await?;
    }
    Ok(view)
}

#[tokio::test]
async fn kernel_replays_only_the_finalized_prefix() -> TestResult {
    let paths = DeltaPaths::legacy(Uuid::now_v7());
    let data = scoped_store();
    let coord = DeltaCommitCoordinator::with_paths(scoped_store(), paths.clone())
        .with_log_storage(data.clone());
    for v in 0..=1 {
        let log = fixture::delta_fixture_commit(
            &data,
            &paths,
            v,
            fixture::orders_parquet(if v == 0 { &[1_000, -200] } else { &[300] }),
            &[
                ("day", "date"),
                ("amount_cents", "long"),
                ("status", "string"),
            ],
            None,
        )
        .await;
        append(&coord, log.into()).await?;
    }
    // delta-rs 1.2.1 emitted these commits by deleting "amount_cents != 300", then all rows.
    append(
        &coord,
        Bytes::from_static(include_bytes!("fixtures/delete-v2.json")),
    )
    .await?;
    data.put_raw(
        &paths.delta_log_json(3)?,
        Bytes::from_static(include_bytes!("fixtures/delete-v3.json")),
        WritePrecondition::DoesNotExist,
    )
    .await?;

    for (version, expected_files) in [
        (0, vec!["orders-0.parquet"]),
        (1, vec!["orders-0.parquet", "orders-1.parquet"]),
        (2, vec!["orders-1.parquet"]),
    ] {
        let engine =
            DefaultEngineBuilder::new(Arc::new(kernel_view(&coord, version, VIEW_BUDGET).await?))
                .build();
        // Even unpinned discovery in the private store can see only this verified prefix.
        let latest = Snapshot::builder_for("memory:///").build(&engine)?;
        let pin = u64::try_from(version)?;
        assert_eq!(latest.version(), pin);
        let snapshot = Snapshot::builder_for("memory:///")
            .at_version(pin)
            .build(&engine)?;
        assert_eq!(snapshot.version(), pin);
        let protocol = snapshot.get_protocol_derived_properties();
        assert_eq!(protocol["delta.minReaderVersion"], "1");
        assert_eq!(protocol["delta.minWriterVersion"], "2");
        let schema = snapshot.schema();
        let fields: Vec<_> = schema
            .fields()
            .map(|f| (f.name().as_str(), f.data_type(), f.is_nullable()))
            .collect();
        assert_eq!(
            fields,
            [
                ("day", &DataType::DATE, false),
                ("amount_cents", &DataType::LONG, false),
                ("status", &DataType::STRING, false)
            ]
        );
        let mut files = Vec::new();
        for batch in snapshot.scan_builder().build()?.scan_metadata(&engine)? {
            files = batch?.visit_scan_files(files, |files, file| files.push(file.path))?;
        }
        files.sort();
        assert_eq!(files, expected_files);
    }
    assert!(matches!(
        coord.finalized_log_objects(3).await,
        Err(DeltaError::NotFound { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn verified_view_rejects_changed_missing_and_oversized_objects() -> TestResult {
    let paths = DeltaPaths::legacy(Uuid::now_v7());
    let store = scoped_store();
    let coord = DeltaCommitCoordinator::with_paths(store.clone(), paths.clone());
    let log = Bytes::from_static(b"{\"commitInfo\":{}}\n");
    append(&coord, log.clone()).await?;
    append(&coord, log.clone()).await?;
    let prefix_size = 2 * u64::try_from(log.len())?;
    kernel_view(&coord, 1, prefix_size).await?;
    assert!(matches!(
        kernel_view(&coord, 1, prefix_size - 1)
            .await
            .unwrap_err()
            .downcast_ref(),
        Some(PinnedReadError::Limit)
    ));
    let entries = coord.finalized_log_objects(0).await?;
    assert!(matches!(
        entries[0].read(1).await,
        Err(PinnedReadError::Limit)
    ));
    let path = paths.delta_log_json(0)?;
    store
        .put_raw(&path, vec![0; log.len()].into(), WritePrecondition::None)
        .await?;
    assert!(matches!(
        kernel_view(&coord, 0, VIEW_BUDGET)
            .await
            .unwrap_err()
            .downcast_ref(),
        Some(PinnedReadError::Changed)
    ));
    store.delete(&path).await?;
    assert!(matches!(
        kernel_view(&coord, 0, VIEW_BUDGET)
            .await
            .unwrap_err()
            .downcast_ref(),
        Some(PinnedReadError::Missing)
    ));
    let other_root = DeltaPaths::new(paths.table_id(), "warehouse/other")?;
    let other = DeltaCommitCoordinator::with_paths(store, other_root);
    assert!(matches!(
        other.finalized_log_objects(0).await,
        Err(DeltaError::BadRequest { .. })
    ));
    Ok(())
}

#[tokio::test]
async fn kernel_rejects_a_finalized_history_without_table_metadata() -> TestResult {
    let coord = DeltaCommitCoordinator::new(scoped_store(), Uuid::now_v7());
    append(&coord, Bytes::from_static(b"{\"commitInfo\":{}}\n")).await?;
    let engine =
        DefaultEngineBuilder::new(Arc::new(kernel_view(&coord, 0, VIEW_BUDGET).await?)).build();
    assert!(
        Snapshot::builder_for("memory:///")
            .at_version(0)
            .build(&engine)
            .is_err()
    );
    Ok(())
}
