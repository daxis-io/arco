//! Version and body binding through the scoped Iceberg CAS pointer store.

#![allow(clippy::expect_used)]

use std::ops::Range;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arco_core::storage::{ObjectMeta, StorageBackend, WritePrecondition, WriteResult};
use arco_core::{Error, Result, ScopedStorage};
use arco_iceberg::error::IcebergError;
use arco_iceberg::pointer::{CasResult, IcebergTablePointer, PointerStore, PointerStoreImpl};
use async_trait::async_trait;
use bytes::Bytes;
use uuid::Uuid;

struct ScheduledStorage {
    path: String,
    a: Bytes,
    b: Bytes,
    state: Mutex<Schedule>,
}

struct Schedule {
    version: &'static str,
    calls: Vec<&'static str>,
    read_error: Option<Error>,
}

impl ScheduledStorage {
    fn metadata(&self, version: &str, bytes: &Bytes) -> ObjectMeta {
        ObjectMeta {
            path: self.path.clone(),
            size: bytes.len() as u64,
            version: version.to_string(),
            etag: Some(version.to_string()),
            last_modified: None,
        }
    }

    fn assert_calls(&self, expected: &[&str]) {
        assert_eq!(self.state.lock().expect("schedule").calls, expected);
    }
}

#[async_trait]
impl StorageBackend for ScheduledStorage {
    async fn get_bounded_with_meta(
        &self,
        path: &str,
        max_bytes: usize,
    ) -> Result<(Bytes, ObjectMeta)> {
        assert_eq!(path, self.path);
        let mut state = self.state.lock().expect("schedule");
        state.calls.push("bounded GET");
        if let Some(error) = state.read_error.take() {
            return Err(error);
        }
        assert_eq!(state.version, "A");
        assert!(self.b.len() <= max_bytes);
        // B replaces A before the GET snapshot. The response is captured before A is restored.
        state.version = "B";
        let response = (self.b.clone(), self.metadata(state.version, &self.b));
        state.version = "A";
        drop(state);
        Ok(response)
    }

    async fn head(&self, path: &str) -> Result<Option<ObjectMeta>> {
        assert_eq!(path, self.path);
        let mut state = self.state.lock().expect("schedule");
        state.calls.push("HEAD");
        assert_eq!(state.version, "A");
        state.version = "B";
        drop(state);
        Ok(Some(self.metadata("A", &self.a)))
    }

    async fn get(&self, path: &str) -> Result<Bytes> {
        assert_eq!(path, self.path);
        let mut state = self.state.lock().expect("schedule");
        state.calls.push("GET");
        assert_eq!(state.version, "B");
        state.version = "A";
        drop(state);
        Ok(self.b.clone())
    }

    async fn put(
        &self,
        path: &str,
        _bytes: Bytes,
        precondition: WritePrecondition,
    ) -> Result<WriteResult> {
        assert_eq!(path, self.path);
        let mut state = self.state.lock().expect("schedule");
        state.calls.push("PUT");
        let WritePrecondition::MatchesVersion(expected) = precondition else {
            return Err(Error::storage("expected a conditional write"));
        };
        if expected == state.version {
            state.version = "C";
            Ok(WriteResult::Success {
                version: "C".into(),
            })
        } else {
            Ok(WriteResult::PreconditionFailed {
                current_version: state.version.into(),
            })
        }
    }

    async fn get_range(&self, _: &str, _: Range<u64>) -> Result<Bytes> {
        Err(Error::storage("unexpected range read"))
    }

    async fn delete(&self, _: &str) -> Result<()> {
        Err(Error::storage("unexpected delete"))
    }

    async fn list(&self, _: &str) -> Result<Vec<ObjectMeta>> {
        Err(Error::storage("unexpected list"))
    }

    async fn signed_url(&self, _: &str, _: Duration) -> Result<String> {
        Err(Error::storage("unexpected signed URL"))
    }
}

fn fixture(
    read_error: Option<Error>,
) -> (Arc<ScheduledStorage>, PointerStoreImpl<ScopedStorage>, Uuid) {
    let table_uuid = Uuid::from_u128(1);
    let encode = |location: &str| {
        Bytes::from(
            serde_json::to_vec(&IcebergTablePointer::new(table_uuid, location.into()))
                .expect("serialize pointer"),
        )
    };
    let backend = Arc::new(ScheduledStorage {
        path: format!(
            "tenant=acme/workspace=analytics/{}",
            IcebergTablePointer::storage_path(&table_uuid)
        ),
        a: encode("a.metadata.json"),
        b: encode("b.metadata.json"),
        state: Mutex::new(Schedule {
            version: "A",
            calls: Vec::new(),
            read_error,
        }),
    });
    let storage = ScopedStorage::new(backend.clone(), "acme", "analytics").expect("scope");
    (
        backend,
        PointerStoreImpl::new(Arc::new(storage)),
        table_uuid,
    )
}

#[tokio::test]
async fn one_response_binds_pointer_bytes_to_the_cas_token_across_restore() {
    let (backend, store, table_uuid) = fixture(None);
    let (pointer, version) = store
        .load(&table_uuid)
        .await
        .expect("read")
        .expect("pointer");
    assert_eq!(pointer.current_metadata_location, "b.metadata.json");
    assert_eq!(version.as_str(), "B");
    assert!(matches!(
        store.compare_and_swap(&table_uuid, &version, &pointer).await.expect("CAS"),
        CasResult::Conflict { current_version } if current_version.as_str() == "A"
    ));
    backend.assert_calls(&["bounded GET", "PUT"]);
}

#[tokio::test]
async fn only_explicit_unsupported_uses_the_split_read() {
    let (backend, store, table_uuid) = fixture(Some(Error::UnsupportedOperation {
        operation: "get_bounded_with_meta",
    }));
    let (pointer, version) = store
        .load(&table_uuid)
        .await
        .expect("read")
        .expect("pointer");
    assert_eq!(pointer.current_metadata_location, "b.metadata.json");
    assert_eq!(version.as_str(), "A");
    assert!(matches!(
        store
            .compare_and_swap(&table_uuid, &version, &pointer)
            .await
            .expect("CAS"),
        CasResult::Success { .. }
    ));
    backend.assert_calls(&["bounded GET", "HEAD", "GET", "PUT"]);
}

#[tokio::test]
async fn coherent_missing_is_terminal() {
    let (backend, store, table_uuid) = fixture(Some(Error::NotFound("missing pointer".into())));
    assert!(store.load(&table_uuid).await.expect("read").is_none());
    backend.assert_calls(&["bounded GET"]);
}

#[tokio::test]
async fn coherent_errors_are_terminal() {
    for error in [
        Error::storage("transient read failure"),
        Error::UnsupportedOperation {
            operation: "get_range",
        },
    ] {
        let detail = error.to_string();
        let (backend, store, table_uuid) = fixture(Some(error));
        assert!(matches!(
            store.load(&table_uuid).await,
            Err(IcebergError::Internal { message }) if message.contains(&detail)
        ));
        backend.assert_calls(&["bounded GET"]);
    }
}
