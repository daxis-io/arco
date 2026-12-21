//! Opt-in emulator lane for the GCS adapter against fake-gcs-server.
//!
//! fake-gcs-server implements generation preconditions and offset listing
//! only on its JSON API. The `object_store` GCS client writes and lists
//! through the XML API, where fake-gcs-server rejects object uploads and
//! ignores list offsets. The conditional-write and bounded-list assertions in
//! `live_conformance.rs` therefore cannot run against it; they remain a
//! real-bucket gate.
//!
//! This test covers what the emulator does serve faithfully through the
//! adapter: the endpoint override, unauthenticated emulator access, reads,
//! metadata, unbounded listing of seeded objects, and a compare-and-swap
//! whose token holds no generation, which the adapter answers from metadata
//! without sending a write. It also pins both known
//! gaps by their exact failure: the emulator's `400 invalid uploadType` for
//! uploads, and the adapter's non-exclusive-page validation error for
//! listing. Any other outcome fails the test.
//!
//! If either gap closes, re-probe fake-gcs-server (see the storage emulator
//! fidelity reference in the guide) instead of relaxing these assertions.
//! Switch the GCS lane to the full `live_conformance` suite only after both
//! gaps have closed, because that suite asserts conditional writes and
//! bounded listing together. While only one gap is closed, run the matching
//! shared assertion for it and keep pinning the other.
//!
//! Run it with `ARCO_GCS_USE_ENV_CONFIG=true` and an emulator
//! `GOOGLE_SERVICE_ACCOUNT_KEY`; see CONTRIBUTING.md.

#![allow(clippy::expect_used)]

use arco_core::storage::{StorageBackend, WritePrecondition, WriteResult};
use arco_storage_gcs::GcsStorageBackend;
use bytes::Bytes;
use ulid::Ulid;

/// Renders an error and every source below it, so assertions can match the
/// upstream cause rather than only the adapter's wrapper message.
fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    std::iter::successors(Some(error), |error| error.source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(" <- ")
}

/// Seeded by `scripts/storage-emulators/fake-gcs-data` in `docker-compose.yml`.
const SEED_PATH: &str = "emulator-smoke/seed.txt";
const SEED_BYTES: &[u8] = b"arco storage emulator seed object\n";

#[tokio::test]
#[ignore = "requires ARCO_TEST_GCS_BUCKET and a seeded fake-gcs-server (see CONTRIBUTING.md)"]
async fn gcs_backend_reads_fake_gcs_objects_and_pins_known_gaps() {
    let bucket = std::env::var("ARCO_TEST_GCS_BUCKET").expect("ARCO_TEST_GCS_BUCKET must be set");
    let backend = GcsStorageBackend::new(&bucket).expect("GCS backend");

    let meta = backend
        .head(SEED_PATH)
        .await
        .expect("head seed object")
        .expect("seed object is visible through the endpoint override");
    assert_eq!(meta.size, SEED_BYTES.len() as u64);
    assert!(!meta.version.is_empty(), "head must return a version token");
    assert_eq!(
        backend.get(SEED_PATH).await.expect("read seed object"),
        Bytes::from_static(SEED_BYTES)
    );
    assert_eq!(
        backend
            .get_range(SEED_PATH, 5..12)
            .await
            .expect("range read seed object"),
        Bytes::copy_from_slice(&SEED_BYTES[5..12])
    );
    assert!(
        backend
            .head("emulator-smoke/missing.txt")
            .await
            .expect("head missing object")
            .is_none()
    );
    let listed = backend
        .list("emulator-smoke/")
        .await
        .expect("unbounded list");
    assert_eq!(
        listed
            .iter()
            .map(|object| object.path.as_str())
            .collect::<Vec<_>>(),
        [SEED_PATH]
    );

    // A token whose generation GCS could not have issued loses to the
    // current version without a write. A write that reached the emulator
    // would fail with the upload gap below instead.
    let unmatchable = backend
        .put(
            SEED_PATH,
            Bytes::from_static(b"unmatchable"),
            WritePrecondition::MatchesVersion("not-a-backend-version-token".to_string()),
        )
        .await
        .expect("a token without a generation is a typed loser");
    assert!(
        matches!(
            &unmatchable,
            WriteResult::PreconditionFailed { current_version }
                if *current_version == meta.version
        ),
        "{unmatchable:?}"
    );

    // Known gap 1: fake-gcs-server routes XML API object uploads to its JSON
    // upload handler, which answers `400 invalid uploadType`. The conditional
    // create must fail with exactly that cause and must not create the object.
    let path = format!("conformance/gcs-emulator/{}/head.json", Ulid::new());
    let write = backend
        .put(
            &path,
            Bytes::from_static(b"v1"),
            WritePrecondition::DoesNotExist,
        )
        .await;
    let upload_failure = match &write {
        Err(error) => error_chain(error),
        Ok(result) => panic!(
            "fake-gcs-server accepted an XML API upload ({result:?}); re-probe its \
             x-goog-if-generation-match handling. Run live_conformance in the GCS emulator lane \
             only after the start-after gap below has closed too"
        ),
    };
    assert!(
        upload_failure.contains("status code: 400")
            && upload_failure.contains("invalid uploadType"),
        "conditional create failed for a reason other than the known XML upload gap; re-probe \
         fake-gcs-server before changing this lane: {upload_failure}"
    );
    assert!(
        backend
            .head(&path)
            .await
            .expect("head rejected write")
            .is_none()
    );

    // Known gap 2: fake-gcs-server ignores `start-after` on XML API listing
    // and returns the cursor object again. The adapter's ordered-page
    // validation must reject that page with its non-exclusive-path error.
    let page = backend
        .list_page("emulator-smoke/", Some(SEED_PATH), 10)
        .await;
    let list_failure = match &page {
        Err(error) => error_chain(error),
        Ok(page) => panic!(
            "fake-gcs-server returned an exclusive page after the cursor ({page:?}); re-probe its \
             start-after handling. Run live_conformance in the GCS emulator lane only after the \
             upload gap above has closed too"
        ),
    };
    let expected = format!("returned non-exclusive path '{SEED_PATH}' after '{SEED_PATH}'");
    assert!(
        list_failure.contains(&expected),
        "bounded list failed for a reason other than the known start-after gap; re-probe \
         fake-gcs-server before changing this lane: {list_failure}"
    );
}
