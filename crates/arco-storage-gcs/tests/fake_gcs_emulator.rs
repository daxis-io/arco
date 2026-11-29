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
//! metadata, and unbounded listing of seeded objects. It also pins both known
//! gaps, so an emulator upgrade that closes them fails here and prompts
//! running the full suite in the emulator lane. See the storage emulator
//! fidelity reference in the guide for the evidence.

#![allow(clippy::expect_used)]

use arco_core::storage::{StorageBackend, WritePrecondition};
use arco_storage_gcs::GcsStorageBackend;
use bytes::Bytes;
use ulid::Ulid;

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

    // Known gap 1: fake-gcs-server answers XML API object uploads with
    // `400 invalid uploadType`, so a conditional create must surface as an
    // error and must not create the object.
    let path = format!("conformance/gcs-emulator/{}/head.json", Ulid::new());
    let write = backend
        .put(
            &path,
            Bytes::from_static(b"v1"),
            WritePrecondition::DoesNotExist,
        )
        .await;
    assert!(
        write.is_err(),
        "fake-gcs-server accepted an XML API upload ({write:?}); check whether it now honours \
         x-goog-if-generation-match and, if so, run live_conformance in the GCS emulator lane"
    );
    assert!(
        backend
            .head(&path)
            .await
            .expect("head rejected write")
            .is_none()
    );

    // Known gap 2: fake-gcs-server ignores `start-after` on XML API listing.
    // The adapter's ordered-page validation must fail closed rather than
    // return a non-exclusive page.
    let page = backend
        .list_page("emulator-smoke/", Some(SEED_PATH), 10)
        .await;
    assert!(
        page.is_err(),
        "fake-gcs-server returned an exclusive page after the cursor ({page:?}); check whether it \
         now honours start-after and, if so, run the bounded-list suite in the GCS emulator lane"
    );
}
