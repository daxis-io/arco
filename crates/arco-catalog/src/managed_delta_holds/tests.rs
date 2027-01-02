//! Shared fixtures. The writers here are the only ones, and exist only in tests.

mod budget;
mod history;
mod limits;
mod load;
mod negative;
mod protection;
mod time;
mod transitions;
mod vectors;
pub mod workspace;

use std::collections::BTreeSet;
use std::sync::Arc;

use arco_core::ScopedStorage;
use arco_core::managed_delta_snapshot::ManagedDeltaSnapshotObject;
use arco_core::storage::MemoryBackend;
use serde_json::{Value, json};
use ulid::Ulid;
use uuid::Uuid;

use super::barrier::{PlannedPublication, apply_receipt_rule};
use super::enrollment::Enrollment;
use super::root::{DescriptorEntry, HoldSet, Outcome, Owner, PublicationKind, Receipt, StoredHold};
use super::transition::{abandon_hold, check_transition};
use super::{KEY_WINDOW_MS, canonical, sha256_hex};
use crate::error::{CatalogError, Result};
use crate::managed_delta_snapshot::Descriptor;

/// Creation time of the fixture enrollment.
const START: u64 = 1_800_000_000_000;
const PLAN: &str = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
const FLOW: &str = "hold_01ARZ3NDEKTSV4RRFFQ69G5001";
const NAMED: &str = "hold_01ARZ3NDEKTSV4RRFFQ69G5002";

/// One edit of a valid record.
type Change<T> = fn(&mut T);

fn storage() -> ScopedStorage {
    ScopedStorage::new(Arc::new(MemoryBackend::new()), "tenant", "workspace").unwrap()
}

fn vector(name: &str) -> Vec<u8> {
    let root = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/managed_delta_holds/v1"
    );
    std::fs::read(format!("{root}/{name}")).unwrap()
}

fn enrollment() -> Enrollment {
    Enrollment::decode(&vector("enrollment-memory.json"), &storage()).unwrap()
}

fn stored(name: &str) -> HoldSet {
    HoldSet::decode(&vector(name), &enrollment(), &storage()).unwrap()
}

fn label(value: &str) -> String {
    sha256_hex(value.as_bytes())
}

fn ulid(number: u32) -> String {
    format!("01ARZ3NDEKTSV4RRFFQ69G50{number:02}")
}

fn hold_id(number: u128) -> String {
    format!("hold_{}", Ulid::from(number))
}

fn flow_owner() -> Owner {
    Owner::FlowReader {
        plan_id: PLAN.into(),
        reader_id: "reader-1".into(),
    }
}

fn named_owner() -> Owner {
    Owner::Named {
        owner_ref: "release/one".into(),
    }
}

#[track_caller]
fn assert_refused<T>(result: Result<T>, expected: &str) {
    match result {
        Ok(_) => panic!("accepted, expected: {expected}"),
        Err(error) => assert!(
            error.to_string().contains(expected),
            "refused with {error}, expected: {expected}"
        ),
    }
}

/// A complete descriptor of `table` at `version` with the given data files.
fn descriptor(
    scope: &ScopedStorage,
    table: Uuid,
    version: i64,
    files: Vec<ManagedDeltaSnapshotObject>,
) -> DescriptorEntry {
    let mut objects = (0..=version)
        .map(|log| {
            object(
                &format!("_delta_log/{log:020}.json"),
                100 + log.unsigned_abs(),
            )
        })
        .collect::<Vec<_>>();
    objects.extend(files);
    describe(scope, table, version, objects)
}

fn describe(
    scope: &ScopedStorage,
    table: Uuid,
    version: i64,
    objects: Vec<ManagedDeltaSnapshotObject>,
) -> DescriptorEntry {
    let mut identity = json!({
        "format": "delta", "bundle_version": 1, "tenant": scope.tenant_id(),
        "workspace": scope.workspace_id(), "table_id": table,
        "table_fingerprint": label("fingerprint"),
        "delta_table_id": "11111111-2222-4333-8444-555555555555",
        "delta_version": version,
        "byte_size": objects.iter().map(|object| object.byte_size).sum::<u64>(),
        "manifest_sha256": sha256_hex(&canonical(&objects).unwrap()),
    });
    identity["snapshot_id"] = json!(sha256_hex(&canonical(&identity).unwrap()));
    let descriptor = Descriptor {
        catalog_id: Uuid::from_u128(2),
        input_identity: identity,
        objects,
    };
    DescriptorEntry {
        sha256: sha256_hex(&canonical(&descriptor).unwrap()),
        descriptor,
    }
}

fn object(path: &str, byte_size: u64) -> ManagedDeltaSnapshotObject {
    ManagedDeltaSnapshotObject {
        path: path.into(),
        byte_size,
        sha256: label(path),
    }
}

/// One log and one data file: the smallest useful version of its own table.
fn small(number: u128) -> DescriptorEntry {
    descriptor(
        &storage(),
        Uuid::from_u128(number),
        0,
        vec![object("part-000.parquet", 1000)],
    )
}

fn snapshot_id(entry: &DescriptorEntry) -> String {
    entry.descriptor.input_identity["snapshot_id"]
        .as_str()
        .unwrap()
        .into()
}

/// A successor under construction. Each operation is one batch member.
struct Draft {
    predecessor: HoldSet,
    set: HoldSet,
    /// Receipts of the predecessor after the receipt rule and before compaction.
    carried: Vec<Receipt>,
    observed_ms: u64,
    members: Vec<String>,
}

impl Draft {
    /// `after_ms` counts from the enrollment.
    fn new(predecessor: &HoldSet, after_ms: u64, publication: u32, batch: u32) -> Self {
        Self::with_ids(predecessor, after_ms, &ulid(publication), &ulid(batch))
    }

    fn with_ids(predecessor: &HoldSet, after_ms: u64, publication: &str, batch: &str) -> Self {
        let floor = START + after_ms;
        let publication = PlannedPublication {
            publication_id: publication,
            batch_id: batch,
            time_floor_ms: floor,
            observed_ms: floor + 4000,
        };
        let mut set = HoldSet {
            generation: predecessor.generation + 1,
            publication_id: publication.publication_id.into(),
            publication_kind: PublicationKind::Commit,
            previous: Some(predecessor.as_previous().unwrap()),
            batch_id: publication.batch_id.into(),
            time_floor_ms: floor,
            ..predecessor.clone()
        };
        apply_receipt_rule(
            &mut set.receipts,
            predecessor.generation,
            publication.observed_ms,
        )
        .unwrap();
        let carried = set.receipts.clone();
        set.receipts
            .retain(|receipt| receipt.retain_until_ms > floor);
        set.holds.retain(|hold| hold.deadline_ms > floor);
        Self {
            predecessor: predecessor.clone(),
            set,
            carried,
            observed_ms: publication.observed_ms,
            members: Vec::new(),
        }
    }

    fn receipt(&self, name: &str, result: Outcome, hold: Option<&StoredHold>) -> Receipt {
        let expires_ms = self.set.time_floor_ms - 1000 + KEY_WINDOW_MS;
        Receipt {
            request_id: label(&format!("request:{name}")),
            request_sha256: label(&format!("body:{name}")),
            owner_kind: hold.map(|hold| hold.owner.kind()),
            result,
            hold_id: hold.map(|hold| hold.hold_id.clone()),
            revision: hold.map(|hold| hold.revision),
            deadline_ms: None,
            descriptor_sha256: None,
            snapshot_id: None,
            expires_ms,
            generation: self.set.generation,
            retain_until_ms: expires_ms,
        }
    }

    fn push(&mut self, receipt: Receipt) {
        self.members.push(receipt.request_id.clone());
        self.set.receipts.push(receipt);
    }

    fn take(&mut self, id: &str) -> StoredHold {
        let index = self.set.holds.iter().position(|hold| hold.hold_id == id);
        self.set.holds.remove(index.unwrap())
    }

    fn acquire(&mut self, id: &str, owner: Owner, name: &str, ms: u64, entry: &DescriptorEntry) {
        let now = self.set.time_floor_ms;
        let hold = StoredHold {
            hold_id: id.into(),
            owner,
            principal_sha256: label(&format!("principal:{name}")),
            request_id: label(&format!("request:{name}")),
            request_sha256: label(&format!("body:{name}")),
            descriptor_sha256: entry.sha256.clone(),
            revision: 1,
            created_ms: now,
            changed_ms: now,
            deadline_ms: now + ms,
        };
        self.push(Receipt {
            deadline_ms: Some(hold.deadline_ms),
            descriptor_sha256: Some(entry.sha256.clone()),
            snapshot_id: Some(snapshot_id(entry)),
            ..self.receipt(name, Outcome::Granted, Some(&hold))
        });
        self.set.holds.push(hold);
        if !self
            .set
            .descriptors
            .iter()
            .any(|stored| stored.sha256 == entry.sha256)
        {
            self.set.descriptors.push(entry.clone());
        }
    }

    fn renew(&mut self, id: &str, name: &str, ms: u64) {
        let mut hold = self.take(id);
        hold.revision += 1;
        hold.changed_ms = self.set.time_floor_ms;
        hold.deadline_ms = self.set.time_floor_ms + ms;
        self.push(Receipt {
            deadline_ms: Some(hold.deadline_ms),
            ..self.receipt(name, Outcome::Renewed, Some(&hold))
        });
        self.set.holds.push(hold);
    }

    fn release(&mut self, id: &str, name: &str) {
        let hold = self.take(id);
        self.push(self.receipt(name, Outcome::Released, Some(&hold)));
    }

    /// Abandons an existing hold with the digest that the caller submits.
    fn abandon(&mut self, id: &str, submitted: &str, expires_ms: u64) -> Result<()> {
        let hold = self.set.holds.iter().find(|hold| hold.hold_id == id);
        let hold = hold.unwrap().clone();
        let granted = self
            .carried
            .iter()
            .find(|receipt| receipt.request_id == hold.request_id);
        let receipt = abandon_hold(&hold, granted, submitted, expires_ms, self.set.generation)?;
        self.set
            .receipts
            .retain(|receipt| receipt.request_id != hold.request_id);
        self.take(id);
        self.push(receipt);
        Ok(())
    }

    fn abandon_key(&mut self, name: &str) {
        self.push(self.receipt(name, Outcome::Abandoned, None));
    }

    /// Orders the content and drops descriptors that no hold uses.
    fn arrange(&mut self) {
        let used = self
            .set
            .holds
            .iter()
            .map(|hold| hold.descriptor_sha256.clone())
            .collect::<BTreeSet<_>>();
        self.set
            .descriptors
            .retain(|entry| used.contains(&entry.sha256));
        self.set
            .descriptors
            .sort_by(|left, right| left.sha256.cmp(&right.sha256));
        self.set
            .holds
            .sort_by(|left, right| left.hold_id.cmp(&right.hold_id));
        self.set
            .receipts
            .sort_by(|left, right| left.request_id.cmp(&right.request_id));
        self.members.sort();
    }

    fn finish(mut self) -> Result<HoldSet> {
        self.arrange();
        self.set.accounting = self.set.measure(&storage())?;
        self.set.encode(&enrollment(), &storage())?;
        self.check()?;
        Ok(self.set)
    }

    fn check(&self) -> Result<()> {
        check_transition(
            &self.predecessor,
            &self.set,
            &self.members,
            self.observed_ms,
        )
    }
}

/// Re-encodes a changed vector canonically, so that only the change can be refused.
fn changed(name: &str, change: impl FnOnce(&mut Value)) -> Vec<u8> {
    let mut value = serde_json::from_slice(&vector(name)).unwrap();
    change(&mut value);
    canonical(&value).unwrap()
}
