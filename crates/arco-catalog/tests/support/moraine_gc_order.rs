//! Opt-in Moraine same-path GC ordering proof.
//!
//! A deliberately tiny model, exercised through the scheduled
//! [`Backend`](super::Backend) of this test target over `MemoryBackend`. One
//! authority object holds the current references, the retained (snapshot)
//! references and durable reservations. A reservation names an exact physical
//! path that is retired permanently: it is never removed and never published
//! again. Publication and reservation are both a `MatchesVersion` CAS on the
//! same observed authority version, so exactly one of them can win, and a lost
//! CAS re-reads and revalidates instead of assuming an outcome.
//!
//! `StorageBackend::delete(path)` is not provider version-conditional: it takes
//! no precondition, and a late DELETE removes whatever object sits at the path
//! when it applies. Safety therefore rests on the permanent retirement of the
//! exact path, never on the DELETE itself.
//!
//! Proof limits:
//! - This is a model and a proof of ordering. It is not the active `control/v1`
//!   or authority-8 GC behavior, and no production path calls it.
//! - It is not live provider evidence. Every call goes to `MemoryBackend`.
//! - Reads issue HEAD then GET. That is sound here only because
//!   `MemoryBackend` never reuses a version, so a CAS on the HEAD version
//!   succeeds only if the GET bytes belong to it. A provider needs one
//!   versioned read. HEAD is not recorded in the fixture trace.
//! - Retired entries grow without bound; compacting them is out of scope.

use super::{Backend, Fault, guard};
use arco_core::{StorageBackend as _, WritePrecondition, WriteResult};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const PREFIX: &str = "moraine-gc-order/";
const AUTHORITY: &str = "moraine-gc-order/authority";
const KEEP: &str = "moraine-gc-order/keep";
const SNAP: &str = "moraine-gc-order/snap";
const OUT_A: &str = "moraine-gc-order/out-a";
const OUT_B: &str = "moraine-gc-order/out-b";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Authority {
    current: BTreeSet<String>,
    retained: BTreeSet<String>,
    /// Exact retired physical path -> the collector token that reserved it.
    retired: BTreeMap<String, String>,
}

struct Observed {
    version: String,
    authority: Authority,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reach {
    Current,
    Retained,
}

#[derive(Debug, PartialEq, Eq)]
enum Decline {
    Reachable(Reach),
    Retired,
}

#[derive(Debug, PartialEq, Eq)]
enum Publication {
    Published,
    RefusedRetired,
}

#[derive(Debug, PartialEq, Eq)]
enum Collect {
    /// The revalidated authority still reaches the path. No DELETE was issued.
    Declined(Reach),
    /// The reservation outcome is unknown or unreadable. No DELETE was issued.
    Unknown,
    /// The exact durable reservation authorized a DELETE that returned success
    /// or whose path was then observed absent.
    Deleted,
}

async fn read(backend: &Backend) -> arco_core::Result<Observed> {
    let Some(meta) = backend.head(AUTHORITY).await? else {
        return Err(arco_core::Error::storage("authority is missing"));
    };
    let authority = serde_json::from_slice(&backend.get(AUTHORITY).await?)
        .map_err(|error| arco_core::Error::storage(format!("authority is corrupt: {error}")))?;
    Ok(Observed {
        version: meta.version,
        authority,
    })
}

/// One CAS-guarded authority change. `PreconditionFailed` proves only that the
/// write did not apply, so a lost CAS re-reads and re-runs `change` against the
/// fresh authority. A storage error is returned unresolved.
async fn transact(
    backend: &Backend,
    mut observed: Observed,
    change: impl Fn(&mut Authority) -> Result<(), Decline> + Send,
) -> arco_core::Result<Result<(), Decline>> {
    loop {
        let mut next = observed.authority.clone();
        if let Err(decline) = change(&mut next) {
            return Ok(Err(decline));
        }
        let bytes = Bytes::from(serde_json::to_vec(&next).unwrap());
        let precondition = WritePrecondition::MatchesVersion(observed.version);
        match backend.put(AUTHORITY, bytes, precondition).await? {
            WriteResult::Success { .. } => return Ok(Ok(())),
            WriteResult::PreconditionFailed { .. } => observed = read(backend).await?,
        }
    }
}

fn reachable(authority: &Authority, path: &str) -> Option<Reach> {
    if authority.current.contains(path) {
        Some(Reach::Current)
    } else if authority.retained.contains(path) {
        Some(Reach::Retained)
    } else {
        None
    }
}

/// Publishes a current reference to an already written object.
async fn publish(backend: &Backend, observed: Observed, path: &str) -> Publication {
    let changed = transact(backend, observed, |authority| {
        if authority.retired.contains_key(path) {
            return Err(Decline::Retired);
        }
        authority.current.insert(path.to_owned());
        Ok(())
    })
    .await
    .unwrap();
    match changed {
        Ok(()) => Publication::Published,
        Err(decline) => {
            assert_eq!(decline, Decline::Retired);
            Publication::RefusedRetired
        }
    }
}

/// Writes a new output and publishes it. A retired path is refused before any
/// PUT to it, including after its physical delete.
async fn publish_output(backend: &Backend, path: &str, bytes: &'static [u8]) -> Publication {
    let observed = read(backend).await.unwrap();
    if observed.authority.retired.contains_key(path) {
        return Publication::RefusedRetired;
    }
    let written = backend
        .put(
            path,
            Bytes::from_static(bytes),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(
        matches!(written, WriteResult::Success { .. }),
        "an output takes a fresh physical identity"
    );
    publish(backend, observed, path).await
}

/// Reserves `path` in the authority, then deletes it. An unknown reservation
/// outcome returns before any DELETE is issued.
async fn collect(backend: &Backend, path: &str, token: &str) -> Collect {
    let Ok(observed) = read(backend).await else {
        return Collect::Unknown;
    };
    let reserved = transact(backend, observed, |authority| {
        if let Some(reach) = reachable(authority, path) {
            return Err(Decline::Reachable(reach));
        }
        authority
            .retired
            .entry(path.to_owned())
            .or_insert_with(|| token.to_owned());
        Ok(())
    })
    .await;
    match reserved {
        Err(_unknown_ack) => Collect::Unknown,
        Ok(Err(Decline::Reachable(reach))) => Collect::Declined(reach),
        Ok(Err(Decline::Retired)) => unreachable!("reservation never declines a retired path"),
        Ok(Ok(())) => delete_retired(backend, path).await,
    }
}

/// Resumes after an unknown reservation ack. Only an exact durable readback of
/// this collector's own reservation authorizes the DELETE.
async fn resume(backend: &Backend, path: &str, token: &str) -> Collect {
    let Ok(observed) = read(backend).await else {
        return Collect::Unknown;
    };
    if observed.authority.retired.get(path).map(String::as_str) == Some(token) {
        return delete_retired(backend, path).await;
    }
    // A reachable path means the authority moved past the version that the
    // pending reservation CAS names, and versions never repeat, so that CAS can
    // no longer apply. Otherwise the reservation may still be in flight.
    reachable(&observed.authority, path).map_or(Collect::Unknown, Collect::Declined)
}

/// Deletes a durably retired path. The DELETE carries no version precondition,
/// so it is only ever issued for, and retried on, the exact retired path. An
/// observed absence after a lost response is done.
async fn delete_retired(backend: &Backend, path: &str) -> Collect {
    loop {
        if backend.delete(path).await.is_ok() {
            return Collect::Deleted;
        }
        if matches!(backend.get(path).await, Err(arco_core::Error::NotFound(_))) {
            return Collect::Deleted;
        }
    }
}

/// Authority version "1" holds current {keep} and retained {snap}; keep is
/// version "2" and snap is version "3". With `pending`, `out-a` is version "4":
/// an output written but not yet published, which a collector sees as garbage.
async fn fixture(pending: bool) -> Arc<Backend> {
    let backend = Backend::new();
    let authority = Authority {
        current: BTreeSet::from([KEEP.to_owned()]),
        retained: BTreeSet::from([SNAP.to_owned()]),
        retired: BTreeMap::new(),
    };
    let mut objects = vec![
        (AUTHORITY, serde_json::to_vec(&authority).unwrap()),
        (KEEP, b"keep".to_vec()),
        (SNAP, b"snap".to_vec()),
    ];
    if pending {
        objects.push((OUT_A, b"out-a".to_vec()));
    }
    for (path, bytes) in objects {
        let written = backend
            .put(path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        assert!(matches!(written, WriteResult::Success { .. }));
    }
    backend.trace.lock().unwrap().clear();
    backend
}

/// Asserts the exact storage calls and their order, with the test prefix
/// stripped. Each expected entry must prefix its recorded call, which elides
/// error payloads.
fn assert_calls(backend: &Backend, expected: &[&str]) {
    let actual = backend
        .trace
        .lock()
        .unwrap()
        .iter()
        .map(|event| event.replace(PREFIX, ""))
        .collect::<Vec<_>>();
    assert!(
        actual.len() == expected.len()
            && actual
                .iter()
                .zip(expected)
                .all(|(actual, expected)| actual.starts_with(expected)),
        "storage calls differ\nexpected:\n{}\nactual:\n{}",
        expected.join("\n"),
        actual.join("\n")
    );
}

async fn assert_bytes(backend: &Backend, path: &str, bytes: &[u8]) {
    assert_eq!(
        backend.get(path).await.unwrap(),
        Bytes::copy_from_slice(bytes)
    );
}

async fn assert_absent(backend: &Backend, path: &str) {
    assert!(matches!(
        backend.get(path).await,
        Err(arco_core::Error::NotFound(_))
    ));
}

/// Publication wins: both CASes name authority version "1", the collector's
/// lands second and loses, and its re-read finds `out-a` reachable, through
/// the current state or only through a retained snapshot. No DELETE is issued.
#[tokio::test]
async fn moraine_gc_authority_order_publication_wins_and_collector_declines_reachable_path() {
    for retained_only in [false, true] {
        let backend = fixture(true).await;
        let reservation = backend.arm(AUTHORITY.to_owned(), 0, Fault::PauseBefore);
        let collector = tokio::spawn({
            let backend = backend.clone();
            async move { collect(&backend, OUT_A, "gc-1").await }
        });
        reservation.issued().await;

        let observed = read(&backend).await.unwrap();
        assert_eq!(
            publish(&backend, observed, OUT_A).await,
            Publication::Published
        );
        if retained_only {
            // The next commit drops out-a from the current state, but a
            // retained snapshot still references it.
            let observed = read(&backend).await.unwrap();
            let moved = transact(&backend, observed, |authority| {
                authority.current.remove(OUT_A);
                authority.retained.insert(OUT_A.to_owned());
                Ok(())
            })
            .await
            .unwrap();
            assert_eq!(moved, Ok(()));
        }
        reservation.finish().await;
        let expected = if retained_only {
            Reach::Retained
        } else {
            Reach::Current
        };
        assert_eq!(guard(collector).await.unwrap(), Collect::Declined(expected));

        let mut calls = vec![
            "ARM authority skip=0 fault=PauseBefore",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
        ];
        if retained_only {
            calls.extend([
                "GET authority",
                r#"ISSUE PUT authority MatchesVersion("5")"#,
                r#"APPLY PUT authority Ok(Success { version: "6" })"#,
                r#"APPLY PUT authority Ok(PreconditionFailed { current_version: "6" })"#,
                r#"RESPONSE PUT authority Ok(PreconditionFailed { current_version: "6" })"#,
            ]);
        } else {
            calls.extend([
                r#"APPLY PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
                r#"RESPONSE PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
            ]);
        }
        calls.push("GET authority");
        assert_calls(&backend, &calls);

        let authority = read(&backend).await.unwrap().authority;
        assert!(authority.retired.is_empty());
        assert_eq!(
            reachable(&authority, OUT_A),
            Some(expected),
            "retained_only={retained_only}"
        );
        assert_bytes(&backend, OUT_A, b"out-a").await;
        assert_bytes(&backend, KEEP, b"keep").await;
        assert_bytes(&backend, SNAP, b"snap").await;
    }
}

/// Retirement wins: both CASes name authority version "1", the reservation
/// lands first, and the stale publication loses, re-reads and refuses
/// `out-a`. The output moves to the new identity `out-b`, which publishes while
/// the old DELETE is still in flight and survives it. After the physical
/// delete, a new publication still refuses `out-a` before any PUT to it.
#[tokio::test]
async fn moraine_gc_authority_order_retirement_wins_and_stale_publication_moves_to_new_identity() {
    let backend = fixture(false).await;
    let publication = backend.arm(AUTHORITY.to_owned(), 0, Fault::PauseBefore);
    let publisher = tokio::spawn({
        let backend = backend.clone();
        async move { publish_output(&backend, OUT_A, b"out-a").await }
    });
    publication.issued().await;

    let old_delete = backend.arm(OUT_A.to_owned(), 0, Fault::PauseBefore);
    let collector = tokio::spawn({
        let backend = backend.clone();
        async move { collect(&backend, OUT_A, "gc-1").await }
    });
    old_delete.issued().await;

    publication.finish().await;
    assert_eq!(guard(publisher).await.unwrap(), Publication::RefusedRetired);
    assert_eq!(
        publish_output(&backend, OUT_B, b"out-b").await,
        Publication::Published
    );
    old_delete.finish().await;
    assert_eq!(guard(collector).await.unwrap(), Collect::Deleted);
    assert_eq!(
        publish_output(&backend, OUT_A, b"out-a again").await,
        Publication::RefusedRetired,
        "the exact retired path stays refused after its physical delete"
    );

    assert_calls(
        &backend,
        &[
            "ARM authority skip=0 fault=PauseBefore",
            "GET authority",
            "ISSUE PUT out-a DoesNotExist",
            r#"APPLY PUT out-a Ok(Success { version: "4" })"#,
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            "ARM out-a skip=0 fault=PauseBefore",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"ISSUE DELETE out-a Some("4")"#,
            r#"APPLY PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
            r#"RESPONSE PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
            "GET authority",
            "GET authority",
            "ISSUE PUT out-b DoesNotExist",
            r#"APPLY PUT out-b Ok(Success { version: "6" })"#,
            r#"ISSUE PUT authority MatchesVersion("5")"#,
            r#"APPLY PUT authority Ok(Success { version: "7" })"#,
            "APPLY DELETE out-a Ok(())",
            "RESPONSE DELETE out-a Ok(())",
            "GET authority",
        ],
    );

    assert_eq!(
        read(&backend).await.unwrap().authority,
        Authority {
            current: BTreeSet::from([KEEP.to_owned(), OUT_B.to_owned()]),
            retained: BTreeSet::from([SNAP.to_owned()]),
            retired: BTreeMap::from([(OUT_A.to_owned(), "gc-1".to_owned())]),
        }
    );
    assert_absent(&backend, OUT_A).await;
    assert_bytes(&backend, OUT_B, b"out-b").await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;
}

/// An unknown reservation ack never issues a DELETE: not while the CAS may
/// still be in flight, and not while the authority is unreadable. Only an
/// exact durable readback of this collector's reservation resumes the delete;
/// a publication that overtakes the pending CAS turns the resume into a
/// decline.
#[tokio::test]
async fn moraine_gc_authority_order_unknown_reservation_ack_issues_no_delete_until_exact_readback()
{
    // The reservation CAS is still in flight when the error returns.
    let backend = fixture(true).await;
    let reservation = backend.arm(AUTHORITY.to_owned(), 0, Fault::DelayedError);
    assert_eq!(collect(&backend, OUT_A, "gc-1").await, Collect::Unknown);
    assert_eq!(resume(&backend, OUT_A, "gc-1").await, Collect::Unknown);
    reservation.finish().await;
    assert_eq!(resume(&backend, OUT_A, "gc-1").await, Collect::Deleted);
    assert_calls(
        &backend,
        &[
            "ARM authority skip=0 fault=DelayedError",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            "GET authority",
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            "GET authority",
            r#"ISSUE DELETE out-a Some("4")"#,
        ],
    );
    assert_absent(&backend, OUT_A).await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;

    // A publication overtakes the in-flight reservation, which then loses.
    let backend = fixture(true).await;
    let reservation = backend.arm(AUTHORITY.to_owned(), 0, Fault::DelayedError);
    assert_eq!(collect(&backend, OUT_A, "gc-1").await, Collect::Unknown);
    let observed = read(&backend).await.unwrap();
    assert_eq!(
        publish(&backend, observed, OUT_A).await,
        Publication::Published
    );
    reservation.finish().await;
    assert_eq!(
        resume(&backend, OUT_A, "gc-1").await,
        Collect::Declined(Reach::Current)
    );
    assert_calls(
        &backend,
        &[
            "ARM authority skip=0 fault=DelayedError",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"APPLY PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
            "GET authority",
        ],
    );
    assert_bytes(&backend, OUT_A, b"out-a").await;

    // The reservation applied, its response was lost, and the readback is
    // unavailable until the authority becomes readable again.
    let backend = fixture(true).await;
    backend.arm(AUTHORITY.to_owned(), 0, Fault::Unreadable);
    assert_eq!(collect(&backend, OUT_A, "gc-1").await, Collect::Unknown);
    assert_eq!(resume(&backend, OUT_A, "gc-1").await, Collect::Unknown);
    *backend.denied.lock().unwrap() = None;
    assert_eq!(resume(&backend, OUT_A, "gc-1").await, Collect::Deleted);
    assert_calls(
        &backend,
        &[
            "ARM authority skip=0 fault=Unreadable",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            "RESPONSE PUT authority Err(",
            "GET authority",
            "GET authority",
            r#"ISSUE DELETE out-a Some("4")"#,
        ],
    );
    assert_absent(&backend, OUT_A).await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;
}

/// A lost DELETE response is resolved on the same retired path: an observed
/// absence is done, and a still-present object is deleted again at that path.
/// A duplicate DELETE that lands late hits only the retired path, after a new
/// output has published at a new identity.
#[tokio::test]
async fn moraine_gc_authority_order_lost_delete_response_retries_only_the_retired_path() {
    // Applied, response lost: the absence readback completes the delete.
    let backend = fixture(true).await;
    backend.arm(OUT_A.to_owned(), 0, Fault::LostResponse);
    assert_eq!(collect(&backend, OUT_A, "gc-1").await, Collect::Deleted);
    assert_calls(
        &backend,
        &[
            "ARM out-a skip=0 fault=LostResponse",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"ISSUE DELETE out-a Some("4")"#,
            "APPLY DELETE out-a Ok(())",
            "RESPONSE DELETE out-a Err(",
            "GET out-a",
        ],
    );
    assert_absent(&backend, OUT_A).await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;

    // Error returned while the first DELETE is still pending: the object is
    // still present, so the retry targets the same retired path.
    let backend = fixture(true).await;
    let first_delete = backend.arm(OUT_A.to_owned(), 0, Fault::DelayedError);
    assert_eq!(collect(&backend, OUT_A, "gc-1").await, Collect::Deleted);
    assert_eq!(
        publish_output(&backend, OUT_B, b"out-b").await,
        Publication::Published
    );
    first_delete.finish().await;
    assert_calls(
        &backend,
        &[
            "ARM out-a skip=0 fault=DelayedError",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"ISSUE DELETE out-a Some("4")"#,
            "GET out-a",
            r#"ISSUE DELETE out-a Some("4")"#,
            "GET authority",
            "ISSUE PUT out-b DoesNotExist",
            r#"APPLY PUT out-b Ok(Success { version: "6" })"#,
            r#"ISSUE PUT authority MatchesVersion("5")"#,
            r#"APPLY PUT authority Ok(Success { version: "7" })"#,
            "APPLY DELETE out-a Ok(())",
        ],
    );
    assert_absent(&backend, OUT_A).await;
    assert_bytes(&backend, OUT_B, b"out-b").await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;
}

/// Control: `delete(path)` is not version-conditional. A DELETE issued while
/// the path held version "1" lands after the path was deleted and reused, and
/// removes version "2". The model's permanent retirement exists for this.
#[tokio::test]
async fn moraine_gc_authority_order_control_path_delete_is_not_version_conditional() {
    let backend = Backend::new();
    let first = backend
        .put(
            OUT_A,
            Bytes::from_static(b"first"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(matches!(first, WriteResult::Success { version } if version == "1"));
    backend.trace.lock().unwrap().clear();

    let late_delete = backend.arm(OUT_A.to_owned(), 0, Fault::DelayedError);
    assert!(backend.delete(OUT_A).await.is_err());
    backend.delete(OUT_A).await.unwrap();
    let reused = backend
        .put(
            OUT_A,
            Bytes::from_static(b"reused"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(matches!(reused, WriteResult::Success { version } if version == "2"));
    late_delete.finish().await;

    assert_absent(&backend, OUT_A).await;
    assert_calls(
        &backend,
        &[
            "ARM out-a skip=0 fault=DelayedError",
            r#"ISSUE DELETE out-a Some("1")"#,
            r#"ISSUE DELETE out-a Some("1")"#,
            "ISSUE PUT out-a DoesNotExist",
            r#"APPLY PUT out-a Ok(Success { version: "2" })"#,
            "APPLY DELETE out-a Ok(())",
            "GET out-a",
        ],
    );
}
