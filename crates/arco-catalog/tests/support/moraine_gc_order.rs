//! Opt-in Moraine same-path GC ordering proof.
//!
//! Every test here is `#[ignore]`d, so the default test target never runs this
//! experiment. Run it explicitly with:
//!
//! ```text
//! cargo shared test -p arco-catalog --features test-utils \
//!   --test state_store_reclamation_schedules -- --ignored moraine_gc_authority_order
//! ```
//!
//! A deliberately tiny model, exercised through the scheduled
//! [`Backend`](super::Backend) of this test target over `MemoryBackend`:
//! - One authority object holds the current references, the retained
//!   (snapshot) references and durable reservations. A reservation maps an
//!   exact physical path to the one collector token that owns it. It is never
//!   removed and never re-owned, and its path is never published again.
//! - Publication and reservation are both a `MatchesVersion` CAS on the same
//!   observed authority version, so exactly one of them wins. A lost CAS
//!   re-reads and revalidates instead of assuming an outcome.
//! - Only the exact owner deletes: after its own reservation CAS succeeds, or
//!   from a read that shows its own reservation (a resume or a duplicate
//!   collect). A foreign reservation never authorizes a DELETE or a takeover.
//!
//! Physical allocation invariant (pre-staging):
//! - [`Allocator::stage`] is the only physical create. Each identity it yields
//!   is new and gets exactly one create attempt. A retry stages again under a
//!   fresh identity and never re-creates a prior or retired path.
//! - Publication only adds a reference to an already staged object and never
//!   PUTs an object, so a stale publisher has no physical write to make.
//! - The collector only acts on objects that are already staged.
//! - A retirement entry cannot police arbitrary physical writes: a writer that
//!   checks retirement and then creates a known path can recreate it after
//!   its physical delete (see the check-then-PUT control). Only the allocator
//!   invariant rules that out, and the model assumes it rather than enforcing
//!   it against other writers.
//!
//! `StorageBackend::delete(path)` is not provider version-conditional: it takes
//! no precondition, and a late DELETE removes whatever object sits at the path
//! when it applies. Safety rests on the exact path never being created or
//! published again, never on the DELETE itself.
//!
//! Reads issue HEAD then GET, and HEAD is not recorded in the fixture trace.
//! Two separate arguments justify that:
//! - CAS: a change computed from a read is written only through a CAS on the
//!   HEAD version, which applies only if the authority did not change after
//!   that HEAD. `MemoryBackend` never reuses a version, so the GET bytes the
//!   change was computed from are that version's bytes.
//! - Receipts: a decision taken from a read with no CAS after it (an owner's
//!   resume or duplicate collect, `NotOwner`, a refusal or a decline) does not
//!   use the HEAD version at all. Reservations are never removed or re-owned,
//!   so a read that shows one stays true. Refusals and declines only withhold
//!   an action. Once the bytes show the path reserved or reachable, a pending
//!   reservation CAS can never apply, because the authority has left the
//!   version that CAS names and versions never repeat.
//!
//! Proof limits:
//! - This is a model and a proof of ordering. It is not the active `control/v1`
//!   or authority-8 GC behavior, and no production path calls it.
//! - It is not live provider evidence. Every call goes to `MemoryBackend`. A
//!   provider needs one versioned read and version tokens that never repeat
//!   for both arguments above.
//! - Retired entries grow without bound; compacting them is out of scope.

use super::{Backend, Fault, guard};
use arco_core::{StorageBackend as _, WritePrecondition, WriteResult};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

const PREFIX: &str = "moraine-gc-order/";
const AUTHORITY: &str = "moraine-gc-order/authority";
const KEEP: &str = "moraine-gc-order/keep";
const SNAP: &str = "moraine-gc-order/snap";
const OUT_1: &str = "moraine-gc-order/out-1";
const OUT_2: &str = "moraine-gc-order/out-2";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Authority {
    current: BTreeSet<String>,
    retained: BTreeSet<String>,
    /// Exact retired physical path -> the one collector token that owns it.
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

/// Why a collector does not reserve a path.
#[derive(Debug, PartialEq, Eq)]
enum Hold {
    Reachable(Reach),
    /// This token's own reservation is already durable.
    Owned,
    /// Another token owns the reservation.
    Foreign,
}

/// A publication refuses a retired path.
#[derive(Debug, PartialEq, Eq)]
struct RetiredPath;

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
    /// This token's exact durable reservation authorized a DELETE that returned
    /// success or whose path was then observed absent.
    Deleted,
    /// Another token durably owns the reservation. No DELETE was issued.
    NotOwner,
}

/// The only physical allocator.
#[derive(Debug, Default)]
struct Allocator(AtomicU32);

impl Allocator {
    /// Allocates an identity no earlier call yielded and makes exactly one
    /// create attempt at it. A retry calls `stage` again for a fresh identity.
    async fn stage(&self, backend: &Backend, bytes: &'static [u8]) -> String {
        let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        let path = format!("{PREFIX}out-{n}");
        let created = backend
            .put(
                &path,
                Bytes::from_static(bytes),
                WritePrecondition::DoesNotExist,
            )
            .await
            .unwrap();
        assert!(
            matches!(created, WriteResult::Success { .. }),
            "a fresh identity is created exactly once"
        );
        path
    }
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
async fn transact<D: Send>(
    backend: &Backend,
    change: impl Fn(&mut Authority) -> Result<(), D> + Send,
) -> arco_core::Result<Result<(), D>> {
    loop {
        let Observed {
            version,
            mut authority,
        } = read(backend).await?;
        if let Err(decline) = change(&mut authority) {
            return Ok(Err(decline));
        }
        let bytes = Bytes::from(serde_json::to_vec(&authority).unwrap());
        let precondition = WritePrecondition::MatchesVersion(version);
        match backend.put(AUTHORITY, bytes, precondition).await? {
            WriteResult::Success { .. } => return Ok(Ok(())),
            WriteResult::PreconditionFailed { .. } => {}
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

/// What stops `token` from reserving `path`, or `None` when the path is free
/// and unreachable. An existing reservation is classified by its exact owner.
fn hold(authority: &Authority, path: &str, token: &str) -> Option<Hold> {
    match authority.retired.get(path) {
        Some(owner) if owner == token => Some(Hold::Owned),
        Some(_) => Some(Hold::Foreign),
        None => reachable(authority, path).map(Hold::Reachable),
    }
}

/// Publishes a current reference to an already staged object. It never PUTs an
/// object, so a stale publisher has no physical write to make.
async fn publish(backend: &Backend, path: &str) -> Publication {
    let published = transact(backend, |authority| {
        if authority.retired.contains_key(path) {
            return Err(RetiredPath);
        }
        authority.current.insert(path.to_owned());
        Ok(())
    })
    .await
    .unwrap();
    match published {
        Ok(()) => Publication::Published,
        Err(RetiredPath) => Publication::RefusedRetired,
    }
}

/// Reserves `path` for `token`, then deletes it. A foreign reservation is never
/// rewritten and never authorizes a DELETE. A duplicate collect by the owning
/// token reads its own durable reservation and deletes without a second CAS.
/// An unknown reservation outcome returns before any DELETE is issued.
async fn collect(backend: &Backend, path: &str, token: &str) -> Collect {
    let reserved = transact(backend, |authority| {
        if let Some(hold) = hold(authority, path, token) {
            return Err(hold);
        }
        authority.retired.insert(path.to_owned(), token.to_owned());
        Ok(())
    })
    .await;
    match reserved {
        Ok(Ok(()) | Err(Hold::Owned)) => delete_retired(backend, path).await,
        Ok(Err(Hold::Foreign)) => Collect::NotOwner,
        Ok(Err(Hold::Reachable(reach))) => Collect::Declined(reach),
        Err(_unknown_ack) => Collect::Unknown,
    }
}

/// Resumes after an unknown reservation ack with a read and no CAS. Only this
/// token's own durable reservation authorizes the DELETE.
async fn resume(backend: &Backend, path: &str, token: &str) -> Collect {
    let Ok(observed) = read(backend).await else {
        return Collect::Unknown;
    };
    match hold(&observed.authority, path, token) {
        Some(Hold::Owned) => delete_retired(backend, path).await,
        Some(Hold::Foreign) => Collect::NotOwner,
        Some(Hold::Reachable(reach)) => Collect::Declined(reach),
        // The reservation CAS may still be in flight.
        None => Collect::Unknown,
    }
}

/// Deletes a path this token durably owns. The DELETE carries no version
/// precondition, so it is only ever issued for, and retried on, the exact
/// retired path. An observed absence after a lost response is done.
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

/// The fixture creates authority version "1" (current {keep}, retained {snap}),
/// keep as version "2" and snap as version "3", each once at its own path.
/// The allocator then stages `out-1` as version "4": an object written but not
/// yet published, which a collector sees as garbage.
async fn fixture() -> (Arc<Backend>, Allocator) {
    let backend = Backend::new();
    let authority = Authority {
        current: BTreeSet::from([KEEP.to_owned()]),
        retained: BTreeSet::from([SNAP.to_owned()]),
        retired: BTreeMap::new(),
    };
    for (path, bytes) in [
        (AUTHORITY, serde_json::to_vec(&authority).unwrap()),
        (KEEP, b"keep".to_vec()),
        (SNAP, b"snap".to_vec()),
    ] {
        let written = backend
            .put(path, Bytes::from(bytes), WritePrecondition::DoesNotExist)
            .await
            .unwrap();
        assert!(matches!(written, WriteResult::Success { .. }));
    }
    let allocator = Allocator::default();
    assert_eq!(allocator.stage(&backend, b"out-1").await, OUT_1);
    backend.trace.lock().unwrap().clear();
    (backend, allocator)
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
/// lands second and loses, and its re-read finds `out-1` reachable, through
/// the current state or only through a retained snapshot. No DELETE is issued.
#[tokio::test]
#[ignore = "opt-in Moraine GC ordering model: run with -- --ignored moraine_gc_authority_order"]
async fn moraine_gc_authority_order_publication_wins_and_collector_declines_reachable_path() {
    for retained_only in [false, true] {
        let (backend, _allocator) = fixture().await;
        let reservation = backend.arm(AUTHORITY.to_owned(), 0, Fault::PauseBefore);
        let collector = tokio::spawn({
            let backend = backend.clone();
            async move { collect(&backend, OUT_1, "gc-1").await }
        });
        reservation.issued().await;

        assert_eq!(publish(&backend, OUT_1).await, Publication::Published);
        if retained_only {
            // The next commit drops out-1 from the current state, but a
            // retained snapshot still references it.
            let moved = transact(&backend, |authority| {
                authority.current.remove(OUT_1);
                authority.retained.insert(OUT_1.to_owned());
                Ok::<(), ()>(())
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
            reachable(&authority, OUT_1),
            Some(expected),
            "retained_only={retained_only}"
        );
        assert_bytes(&backend, OUT_1, b"out-1").await;
        assert_bytes(&backend, KEEP, b"keep").await;
        assert_bytes(&backend, SNAP, b"snap").await;
    }
}

/// Retirement wins: both CASes name authority version "1", the reservation
/// lands first, and the stale publication of the staged `out-1` loses,
/// re-reads and refuses it. The retry stages its bytes under the fresh
/// identity `out-2` and publishes that while the old DELETE is still in flight,
/// and `out-2` survives the DELETE. After the physical delete, publishing
/// `out-1` is still refused. `out-1` never receives another PUT.
#[tokio::test]
#[ignore = "opt-in Moraine GC ordering model: run with -- --ignored moraine_gc_authority_order"]
async fn moraine_gc_authority_order_retirement_wins_and_stale_publication_moves_to_new_identity() {
    let (backend, allocator) = fixture().await;
    let publication = backend.arm(AUTHORITY.to_owned(), 0, Fault::PauseBefore);
    let publisher = tokio::spawn({
        let backend = backend.clone();
        async move { publish(&backend, OUT_1).await }
    });
    publication.issued().await;

    let old_delete = backend.arm(OUT_1.to_owned(), 0, Fault::PauseBefore);
    let collector = tokio::spawn({
        let backend = backend.clone();
        async move { collect(&backend, OUT_1, "gc-1").await }
    });
    old_delete.issued().await;

    publication.finish().await;
    assert_eq!(guard(publisher).await.unwrap(), Publication::RefusedRetired);
    let retry = allocator.stage(&backend, b"out-2").await;
    assert_eq!(retry, OUT_2);
    assert_eq!(publish(&backend, &retry).await, Publication::Published);
    old_delete.finish().await;
    assert_eq!(guard(collector).await.unwrap(), Collect::Deleted);
    assert_eq!(
        publish(&backend, OUT_1).await,
        Publication::RefusedRetired,
        "the exact retired path stays refused after its physical delete"
    );

    assert_calls(
        &backend,
        &[
            "ARM authority skip=0 fault=PauseBefore",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            "ARM out-1 skip=0 fault=PauseBefore",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"ISSUE DELETE out-1 Some("4")"#,
            r#"APPLY PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
            r#"RESPONSE PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
            "GET authority",
            "ISSUE PUT out-2 DoesNotExist",
            r#"APPLY PUT out-2 Ok(Success { version: "6" })"#,
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("5")"#,
            r#"APPLY PUT authority Ok(Success { version: "7" })"#,
            "APPLY DELETE out-1 Ok(())",
            "RESPONSE DELETE out-1 Ok(())",
            "GET authority",
        ],
    );
    assert!(
        !backend
            .trace
            .lock()
            .unwrap()
            .iter()
            .any(|event| event.starts_with(&format!("ISSUE PUT {OUT_1}"))),
        "the staged path received a second PUT"
    );

    assert_eq!(
        read(&backend).await.unwrap().authority,
        Authority {
            current: BTreeSet::from([KEEP.to_owned(), OUT_2.to_owned()]),
            retained: BTreeSet::from([SNAP.to_owned()]),
            retired: BTreeMap::from([(OUT_1.to_owned(), "gc-1".to_owned())]),
        }
    );
    assert_absent(&backend, OUT_1).await;
    assert_bytes(&backend, OUT_2, b"out-2").await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;
}

/// An unknown reservation ack never issues a DELETE: not while the CAS may
/// still be in flight, and not while the authority is unreadable. Only an
/// exact durable readback of this collector's reservation resumes the delete;
/// a publication that overtakes the pending CAS turns the resume into a
/// decline.
#[tokio::test]
#[ignore = "opt-in Moraine GC ordering model: run with -- --ignored moraine_gc_authority_order"]
async fn moraine_gc_authority_order_unknown_reservation_ack_issues_no_delete_until_exact_readback()
{
    // The reservation CAS is still in flight when the error returns.
    let (backend, _allocator) = fixture().await;
    let reservation = backend.arm(AUTHORITY.to_owned(), 0, Fault::DelayedError);
    assert_eq!(collect(&backend, OUT_1, "gc-1").await, Collect::Unknown);
    assert_eq!(resume(&backend, OUT_1, "gc-1").await, Collect::Unknown);
    reservation.finish().await;
    assert_eq!(resume(&backend, OUT_1, "gc-1").await, Collect::Deleted);
    assert_calls(
        &backend,
        &[
            "ARM authority skip=0 fault=DelayedError",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            "GET authority",
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            "GET authority",
            r#"ISSUE DELETE out-1 Some("4")"#,
        ],
    );
    assert_absent(&backend, OUT_1).await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;

    // A publication overtakes the in-flight reservation, which then loses.
    let (backend, _allocator) = fixture().await;
    let reservation = backend.arm(AUTHORITY.to_owned(), 0, Fault::DelayedError);
    assert_eq!(collect(&backend, OUT_1, "gc-1").await, Collect::Unknown);
    assert_eq!(publish(&backend, OUT_1).await, Publication::Published);
    reservation.finish().await;
    assert_eq!(
        resume(&backend, OUT_1, "gc-1").await,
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
    assert_bytes(&backend, OUT_1, b"out-1").await;

    // The reservation applied, its response was lost, and the readback is
    // unavailable until the authority becomes readable again.
    let (backend, _allocator) = fixture().await;
    backend.arm(AUTHORITY.to_owned(), 0, Fault::Unreadable);
    assert_eq!(collect(&backend, OUT_1, "gc-1").await, Collect::Unknown);
    assert_eq!(resume(&backend, OUT_1, "gc-1").await, Collect::Unknown);
    *backend.denied.lock().unwrap() = None;
    assert_eq!(resume(&backend, OUT_1, "gc-1").await, Collect::Deleted);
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
            r#"ISSUE DELETE out-1 Some("4")"#,
        ],
    );
    assert_absent(&backend, OUT_1).await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;
}

/// Exact reservation ownership gates every DELETE. gc-1's reservation CAS is
/// unresolved (in flight) when gc-2's CAS on the same version applies with a
/// lost response. Neither `resume(gc-1)` nor a fresh `collect(gc-1)` deletes or
/// takes over gc-2's reservation, before or after gc-1's CAS loses. The owner
/// gc-2 may resume, and its duplicate collect deletes again on the same path
/// without a second CAS.
#[tokio::test]
#[ignore = "opt-in Moraine GC ordering model: run with -- --ignored moraine_gc_authority_order"]
async fn moraine_gc_authority_order_foreign_reservation_never_authorizes_delete_or_takeover() {
    let (backend, _allocator) = fixture().await;
    let gc1_reservation = backend.arm(AUTHORITY.to_owned(), 0, Fault::DelayedError);
    let gc1_unresolved = collect(&backend, OUT_1, "gc-1").await;
    backend.arm(AUTHORITY.to_owned(), 0, Fault::LostResponse);
    let gc2_unresolved = collect(&backend, OUT_1, "gc-2").await;
    let gc1_resume_pending = resume(&backend, OUT_1, "gc-1").await;
    let gc1_fresh_pending = collect(&backend, OUT_1, "gc-1").await;
    gc1_reservation.finish().await;
    let gc1_resume_lost = resume(&backend, OUT_1, "gc-1").await;
    let gc1_fresh_lost = collect(&backend, OUT_1, "gc-1").await;
    let gc2_resume = resume(&backend, OUT_1, "gc-2").await;
    let gc2_duplicate = collect(&backend, OUT_1, "gc-2").await;
    assert_calls(
        &backend,
        &[
            "ARM authority skip=0 fault=DelayedError",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            "ARM authority skip=0 fault=LostResponse",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            "RESPONSE PUT authority Err(",
            "GET authority",
            "GET authority",
            r#"APPLY PUT authority Ok(PreconditionFailed { current_version: "5" })"#,
            "GET authority",
            "GET authority",
            "GET authority",
            r#"ISSUE DELETE out-1 Some("4")"#,
            "GET authority",
            "ISSUE DELETE out-1 None",
        ],
    );
    assert_eq!(
        [
            gc1_unresolved,
            gc2_unresolved,
            gc1_resume_pending,
            gc1_fresh_pending,
            gc1_resume_lost,
            gc1_fresh_lost,
            gc2_resume,
            gc2_duplicate,
        ],
        [
            Collect::Unknown,
            Collect::Unknown,
            Collect::NotOwner,
            Collect::NotOwner,
            Collect::NotOwner,
            Collect::NotOwner,
            Collect::Deleted,
            Collect::Deleted,
        ]
    );
    assert_eq!(
        read(&backend).await.unwrap().authority.retired,
        BTreeMap::from([(OUT_1.to_owned(), "gc-2".to_owned())])
    );
    assert_absent(&backend, OUT_1).await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;
}

/// A lost DELETE response is resolved on the same retired path: an observed
/// absence is done, and a still-present object is deleted again at that path.
/// A duplicate DELETE that lands late hits only the retired path, after a new
/// output has published at a fresh identity.
#[tokio::test]
#[ignore = "opt-in Moraine GC ordering model: run with -- --ignored moraine_gc_authority_order"]
async fn moraine_gc_authority_order_lost_delete_response_retries_only_the_retired_path() {
    // Applied, response lost: the absence readback completes the delete.
    let (backend, _allocator) = fixture().await;
    backend.arm(OUT_1.to_owned(), 0, Fault::LostResponse);
    assert_eq!(collect(&backend, OUT_1, "gc-1").await, Collect::Deleted);
    assert_calls(
        &backend,
        &[
            "ARM out-1 skip=0 fault=LostResponse",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"ISSUE DELETE out-1 Some("4")"#,
            "APPLY DELETE out-1 Ok(())",
            "RESPONSE DELETE out-1 Err(",
            "GET out-1",
        ],
    );
    assert_absent(&backend, OUT_1).await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;

    // Error returned while the first DELETE is still pending: the object is
    // still present, so the retry targets the same retired path.
    let (backend, allocator) = fixture().await;
    let first_delete = backend.arm(OUT_1.to_owned(), 0, Fault::DelayedError);
    assert_eq!(collect(&backend, OUT_1, "gc-1").await, Collect::Deleted);
    let fresh = allocator.stage(&backend, b"out-2").await;
    assert_eq!(publish(&backend, &fresh).await, Publication::Published);
    first_delete.finish().await;
    assert_calls(
        &backend,
        &[
            "ARM out-1 skip=0 fault=DelayedError",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"ISSUE DELETE out-1 Some("4")"#,
            "GET out-1",
            r#"ISSUE DELETE out-1 Some("4")"#,
            "ISSUE PUT out-2 DoesNotExist",
            r#"APPLY PUT out-2 Ok(Success { version: "6" })"#,
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("5")"#,
            r#"APPLY PUT authority Ok(Success { version: "7" })"#,
            "APPLY DELETE out-1 Ok(())",
        ],
    );
    assert_absent(&backend, OUT_1).await;
    assert_bytes(&backend, OUT_2, b"out-2").await;
    assert_bytes(&backend, KEEP, b"keep").await;
    assert_bytes(&backend, SNAP, b"snap").await;
}

/// Control: `delete(path)` is not version-conditional. A DELETE issued while
/// the path held version "1" lands after the path was deleted and reused, and
/// removes version "2". This is why a retired path must never be created again.
#[tokio::test]
#[ignore = "opt-in Moraine GC ordering model: run with -- --ignored moraine_gc_authority_order"]
async fn moraine_gc_authority_order_control_path_delete_is_not_version_conditional() {
    let backend = Backend::new();
    let first = backend
        .put(
            OUT_1,
            Bytes::from_static(b"first"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(matches!(first, WriteResult::Success { version } if version == "1"));
    backend.trace.lock().unwrap().clear();

    let late_delete = backend.arm(OUT_1.to_owned(), 0, Fault::DelayedError);
    assert!(backend.delete(OUT_1).await.is_err());
    backend.delete(OUT_1).await.unwrap();
    let reused = backend
        .put(
            OUT_1,
            Bytes::from_static(b"reused"),
            WritePrecondition::DoesNotExist,
        )
        .await
        .unwrap();
    assert!(matches!(reused, WriteResult::Success { version } if version == "2"));
    late_delete.finish().await;

    assert_absent(&backend, OUT_1).await;
    assert_calls(
        &backend,
        &[
            "ARM out-1 skip=0 fault=DelayedError",
            r#"ISSUE DELETE out-1 Some("1")"#,
            r#"ISSUE DELETE out-1 Some("1")"#,
            "ISSUE PUT out-1 DoesNotExist",
            r#"APPLY PUT out-1 Ok(Success { version: "2" })"#,
            "APPLY DELETE out-1 Ok(())",
            "GET out-1",
        ],
    );
}

/// Control: a retirement entry cannot police physical writes. A writer outside
/// the allocator invariant checks retirement and then creates the known path
/// `out-1` itself. It reads before the retirement, pauses before its PUT, and
/// recreates `out-1` after the collector retired and physically deleted it.
/// The authority still refuses its publication, but the retired path now holds
/// new bytes. The model rules this out only by never creating a known path
/// (publication never PUTs, and staging always takes a fresh identity).
#[tokio::test]
#[ignore = "opt-in Moraine GC ordering model: run with -- --ignored moraine_gc_authority_order"]
async fn moraine_gc_authority_order_control_check_then_put_recreates_retired_path() {
    let (backend, _allocator) = fixture().await;
    let create = backend.arm(OUT_1.to_owned(), 0, Fault::PauseBefore);
    let writer = tokio::spawn({
        let backend = backend.clone();
        async move {
            let stale = read(&backend).await.unwrap();
            assert!(!stale.authority.retired.contains_key(OUT_1));
            let created = backend
                .put(
                    OUT_1,
                    Bytes::from_static(b"recreated"),
                    WritePrecondition::DoesNotExist,
                )
                .await
                .unwrap();
            assert!(matches!(created, WriteResult::Success { .. }));
            publish(&backend, OUT_1).await
        }
    });
    create.issued().await;
    assert_eq!(collect(&backend, OUT_1, "gc-1").await, Collect::Deleted);
    create.finish().await;
    assert_eq!(guard(writer).await.unwrap(), Publication::RefusedRetired);

    assert_calls(
        &backend,
        &[
            "ARM out-1 skip=0 fault=PauseBefore",
            "GET authority",
            "ISSUE PUT out-1 DoesNotExist",
            "GET authority",
            r#"ISSUE PUT authority MatchesVersion("1")"#,
            r#"APPLY PUT authority Ok(Success { version: "5" })"#,
            r#"ISSUE DELETE out-1 Some("4")"#,
            r#"APPLY PUT out-1 Ok(Success { version: "6" })"#,
            r#"RESPONSE PUT out-1 Ok(Success { version: "6" })"#,
            "GET authority",
        ],
    );
    let authority = read(&backend).await.unwrap().authority;
    assert_eq!(
        authority.retired,
        BTreeMap::from([(OUT_1.to_owned(), "gc-1".to_owned())])
    );
    assert!(!authority.current.contains(OUT_1));
    assert_bytes(&backend, OUT_1, b"recreated").await;
}
