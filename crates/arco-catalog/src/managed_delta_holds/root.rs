//! The one bounded object that selects every managed Delta hold of a workspace.

use std::collections::{BTreeMap, BTreeSet};

use arco_core::ScopedStorage;
use arco_core::managed_delta_snapshot::is_snapshot_digest;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::barrier::genesis;
#[cfg(test)]
use super::encode_canonical;
use super::enrollment::Enrollment;
use super::{
    ENCODER, FLOW_LIFETIME_MS, FLOW_SHARE, HOLD_SET_VERSION, KEY_WINDOW_MS, MAX_HOLD_SET_BYTES,
    MAX_NAMED_LIFETIME_MS, MAX_RENEWAL_RECEIPTS, MIN_NAMED_LIFETIME_MS, NAMED_SHARE,
    POLICY_VERSION, SPARE_SLOTS, Share, canonical, decode_canonical, is_ulid, require, sha256_hex,
};
use crate::error::Result;
use crate::managed_delta_snapshot::{Descriptor, MAX_DESCRIPTOR_BYTES};

pub const RECORD_TYPE: &str = "arco.managed_delta_hold_set";

/// Exactly the keys that the verified Delta reader writes.
const IDENTITY_KEYS: [&str; 11] = [
    "bundle_version",
    "byte_size",
    "delta_table_id",
    "delta_version",
    "format",
    "manifest_sha256",
    "snapshot_id",
    "table_fingerprint",
    "table_id",
    "tenant",
    "workspace",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationKind {
    Genesis,
    Commit,
    Barrier,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerKind {
    FlowReader,
    Named,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    Granted,
    Renewed,
    Released,
    Abandoned,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Previous {
    pub(crate) generation: u64,
    pub(crate) publication_id: String,
    pub(crate) sha256: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Accounting {
    pub(crate) named_holds: u64,
    pub(crate) flow_holds: u64,
    pub(crate) descriptor_bytes: u64,
    pub(crate) receipt_bytes: u64,
    pub(crate) dependency_paths: u64,
    pub(crate) reserved_receipts: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Owner {
    FlowReader { plan_id: String, reader_id: String },
    Named { owner_ref: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredHold {
    pub(crate) hold_id: String,
    pub(crate) owner: Owner,
    pub(crate) principal_sha256: String,
    pub(crate) request_id: String,
    pub(crate) request_sha256: String,
    pub(crate) descriptor_sha256: String,
    pub(crate) revision: u64,
    pub(crate) created_ms: u64,
    pub(crate) changed_ms: u64,
    pub(crate) deadline_ms: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DescriptorEntry {
    pub(crate) sha256: String,
    pub(crate) descriptor: Descriptor,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub(crate) request_id: String,
    pub(crate) request_sha256: String,
    pub(crate) owner_kind: Option<OwnerKind>,
    pub(crate) result: Outcome,
    pub(crate) hold_id: Option<String>,
    pub(crate) revision: Option<u64>,
    pub(crate) deadline_ms: Option<u64>,
    pub(crate) descriptor_sha256: Option<String>,
    pub(crate) snapshot_id: Option<String>,
    pub(crate) expires_ms: u64,
    pub(crate) generation: u64,
    pub(crate) retain_until_ms: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HoldSet {
    pub(crate) record_type: String,
    pub(crate) version: u32,
    pub(crate) encoder: String,
    pub(crate) policy_version: u32,
    pub(crate) allocation_id: Uuid,
    pub(crate) tenant: String,
    pub(crate) workspace: String,
    pub(crate) generation: u64,
    pub(crate) publication_id: String,
    pub(crate) publication_kind: PublicationKind,
    pub(crate) previous: Option<Previous>,
    pub(crate) batch_id: String,
    pub(crate) time_floor_ms: u64,
    pub(crate) accounting: Accounting,
    pub(crate) holds: Vec<StoredHold>,
    pub(crate) descriptors: Vec<DescriptorEntry>,
    pub(crate) receipts: Vec<Receipt>,
}

/// Receipts plus reservations, by pool.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Slots {
    pub(crate) flow: usize,
    pub(crate) named: usize,
    pub(crate) spare: usize,
    /// The part of `flow` and `named` that is reserved and not yet a receipt.
    pub(crate) reserved: usize,
}

impl Owner {
    pub(crate) const fn kind(&self) -> OwnerKind {
        match self {
            Self::FlowReader { .. } => OwnerKind::FlowReader,
            Self::Named { .. } => OwnerKind::Named,
        }
    }

    fn is_valid(&self) -> bool {
        match self {
            Self::FlowReader { plan_id, reader_id } => is_ulid(plan_id) && is_label(reader_id, 64),
            Self::Named { owner_ref } => is_label(owner_ref, 128),
        }
    }
}

fn is_label(value: &str, limit: usize) -> bool {
    (1..=limit).contains(&value.len())
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'/' | b'-')
        })
}

fn is_hold_id(value: &str) -> bool {
    value.strip_prefix("hold_").is_some_and(is_ulid)
}

fn strictly_ordered<'a>(mut keys: impl Iterator<Item = &'a str>) -> bool {
    let Some(mut previous) = keys.next() else {
        return true;
    };
    keys.all(|key| std::mem::replace(&mut previous, key) < key)
}

/// Counts every pool from the rows alone.
pub fn slots(holds: &[StoredHold], receipts: &[Receipt]) -> Slots {
    let mut slots = Slots::default();
    let mut renewals = BTreeMap::<&str, usize>::new();
    for receipt in receipts {
        match receipt.owner_kind {
            Some(OwnerKind::FlowReader) => slots.flow += 1,
            Some(OwnerKind::Named) => slots.named += 1,
            None => slots.spare += 1,
        }
        if receipt.result == Outcome::Renewed
            && let Some(hold) = &receipt.hold_id
        {
            *renewals.entry(hold).or_default() += 1;
        }
    }
    for hold in holds {
        match hold.owner.kind() {
            OwnerKind::FlowReader => {
                slots.flow += 1;
                slots.reserved += 1;
            }
            OwnerKind::Named => {
                let used = renewals
                    .get(hold.hold_id.as_str())
                    .copied()
                    .unwrap_or_default();
                let open = 1 + MAX_RENEWAL_RECEIPTS.saturating_sub(used);
                slots.named += open;
                slots.reserved += open;
            }
        }
    }
    slots
}

pub fn check_slots(slots: Slots) -> Result<()> {
    require(slots.flow <= FLOW_SHARE.slots, "Flow slots are full")?;
    require(slots.named <= NAMED_SHARE.slots, "named slots are full")?;
    require(
        slots.spare <= SPARE_SLOTS,
        "slots for abandoned keys are full",
    )
}

/// What the descriptors used by one owner kind cost.
#[derive(Default)]
struct DescriptorUse {
    count: usize,
    bytes: usize,
    paths: BTreeSet<String>,
}

impl DescriptorUse {
    fn add(&mut self, bytes: usize, paths: &[String]) {
        self.count += 1;
        self.bytes += bytes;
        self.paths.extend(paths.iter().cloned());
    }

    fn check(&self, share: &Share, kind: &str) -> Result<()> {
        require(
            self.count <= share.descriptors,
            &format!("{kind} descriptor count is full"),
        )?;
        require(
            self.bytes <= share.descriptor_bytes,
            &format!("{kind} descriptor bytes are full"),
        )?;
        require(
            self.paths.len() <= share.paths,
            &format!("{kind} dependency paths are full"),
        )
    }
}

impl StoredHold {
    fn validate(&self, floor: u64) -> Result<()> {
        require(
            is_hold_id(&self.hold_id) && self.owner.is_valid(),
            "invalid hold or owner identity",
        )?;
        require(
            [
                &self.principal_sha256,
                &self.request_id,
                &self.request_sha256,
                &self.descriptor_sha256,
            ]
            .into_iter()
            .all(|digest| is_snapshot_digest(digest)),
            "hold requires raw SHA-256 digests",
        )?;
        require(
            self.created_ms <= self.changed_ms
                && self.changed_ms <= floor
                && self.revision >= 1
                && (self.revision > 1 || self.created_ms == self.changed_ms),
            "invalid hold revision or change time",
        )?;
        let lifetime = self.deadline_ms.checked_sub(self.changed_ms);
        match self.owner.kind() {
            OwnerKind::FlowReader => require(
                self.revision == 1 && lifetime == Some(FLOW_LIFETIME_MS),
                "Flow holds have one revision and a fixed lifetime",
            ),
            OwnerKind::Named => require(
                lifetime.is_some_and(|lifetime| {
                    (MIN_NAMED_LIFETIME_MS..=MAX_NAMED_LIFETIME_MS).contains(&lifetime)
                }),
                "named hold lifetime is out of range",
            ),
        }
    }
}

impl DescriptorEntry {
    /// Checks the descriptor and returns its snapshot ID and protected paths.
    fn validate(&self, storage: &ScopedStorage) -> Result<(String, Vec<String>)> {
        let bytes = canonical(&self.descriptor)?;
        require(
            bytes.len() <= MAX_DESCRIPTOR_BYTES,
            "descriptor exceeds its byte limit",
        )?;
        require(
            sha256_hex(&bytes) == self.sha256,
            "descriptor differs from its digest",
        )?;
        let identity = self.descriptor.input_identity.as_object();
        require(
            identity.is_some_and(|identity| {
                identity.len() == IDENTITY_KEYS.len()
                    && IDENTITY_KEYS.iter().all(|key| identity.contains_key(*key))
            }),
            "descriptor identity keys differ",
        )?;
        let text = |key| {
            identity
                .and_then(|identity| identity.get(key))
                .and_then(Value::as_str)
        };
        require(
            text("table_fingerprint").is_some_and(is_snapshot_digest),
            "descriptor table fingerprint is not a raw SHA-256",
        )?;
        // The Delta reader parses the metadata ID as a UUID and writes this one spelling.
        require(
            text("delta_table_id")
                .is_some_and(|id| Uuid::parse_str(id).is_ok_and(|parsed| parsed.to_string() == id)),
            "descriptor Delta metadata ID is not a canonical UUID",
        )?;
        let reference = self.descriptor.reference(storage, self.sha256.clone())?;
        // The shared reference accepts other UUID spellings, which would give one table two digests.
        require(
            text("table_id") == Some(reference.table_id.to_string().as_str()),
            "descriptor table ID is not canonical",
        )?;
        let paths = self.descriptor.source_paths(&reference)?;
        Ok((reference.snapshot_id, paths))
    }
}

impl Receipt {
    fn validate(&self, generation: u64) -> Result<()> {
        require(
            is_snapshot_digest(&self.request_id)
                && is_snapshot_digest(&self.request_sha256)
                && self.hold_id.as_deref().is_none_or(is_hold_id)
                && self
                    .descriptor_sha256
                    .as_deref()
                    .is_none_or(is_snapshot_digest)
                && self.snapshot_id.as_deref().is_none_or(is_snapshot_digest),
            "invalid receipt identity",
        )?;
        require(
            self.expires_ms >= KEY_WINDOW_MS && self.retain_until_ms >= self.expires_ms,
            "receipt ends before its key",
        )?;
        require(
            (2..=generation).contains(&self.generation),
            "receipt generation is out of range",
        )?;
        let of_hold = self.owner_kind.is_some() && self.hold_id.is_some();
        let without_hold = self.owner_kind.is_none() && self.hold_id.is_none();
        let grants = self.descriptor_sha256.is_some() && self.snapshot_id.is_some();
        let grants_nothing = self.descriptor_sha256.is_none() && self.snapshot_id.is_none();
        let final_revision = self.revision.is_some_and(|revision| {
            revision == 1 || (revision > 1 && self.owner_kind == Some(OwnerKind::Named))
        });
        let valid = match self.result {
            Outcome::Granted => {
                of_hold && grants && self.revision == Some(1) && self.deadline_ms.is_some()
            }
            Outcome::Renewed => {
                of_hold
                    && grants_nothing
                    && self.revision.is_some_and(|revision| revision > 1)
                    && self.owner_kind == Some(OwnerKind::Named)
                    && self.deadline_ms.is_some()
            }
            Outcome::Released => {
                of_hold && grants_nothing && final_revision && self.deadline_ms.is_none()
            }
            Outcome::Abandoned => {
                grants_nothing
                    && self.deadline_ms.is_none()
                    && ((of_hold && final_revision) || (without_hold && self.revision.is_none()))
            }
        };
        require(valid, "receipt fields do not fit its result")
    }

    /// A stored hold is active, so its receipts must agree with the row.
    fn agrees_with(&self, hold: &StoredHold, snapshot_id: &str) -> bool {
        let current = self.revision == Some(hold.revision);
        self.owner_kind == Some(hold.owner.kind())
            && (!current || self.deadline_ms == Some(hold.deadline_ms))
            && match self.result {
                Outcome::Granted => {
                    self.request_id == hold.request_id
                        && self.request_sha256 == hold.request_sha256
                        && self.descriptor_sha256.as_ref() == Some(&hold.descriptor_sha256)
                        && self.snapshot_id.as_deref() == Some(snapshot_id)
                }
                Outcome::Renewed => {
                    self.request_id != hold.request_id
                        && self
                            .revision
                            .is_some_and(|revision| revision <= hold.revision)
                }
                Outcome::Released | Outcome::Abandoned => false,
            }
    }
}

impl HoldSet {
    /// Decodes exact canonical bytes and checks every rule that needs no predecessor.
    pub(crate) fn decode(
        bytes: &[u8],
        enrollment: &Enrollment,
        storage: &ScopedStorage,
    ) -> Result<Self> {
        let set: Self = decode_canonical(bytes, MAX_HOLD_SET_BYTES)?;
        set.validate(enrollment, storage)?;
        Ok(set)
    }

    #[cfg(test)]
    pub(crate) fn encode(
        &self,
        enrollment: &Enrollment,
        storage: &ScopedStorage,
    ) -> Result<Vec<u8>> {
        self.validate(enrollment, storage)?;
        encode_canonical(self, MAX_HOLD_SET_BYTES)
    }

    #[cfg(test)]
    /// Identity of these exact bytes, as the next generation names them.
    pub(crate) fn as_previous(&self) -> Result<Previous> {
        Ok(Previous {
            generation: self.generation,
            publication_id: self.publication_id.clone(),
            sha256: sha256_hex(&canonical(self)?),
        })
    }

    fn validate(&self, enrollment: &Enrollment, storage: &ScopedStorage) -> Result<()> {
        self.validate_envelope(enrollment)?;
        for hold in &self.holds {
            hold.validate(self.time_floor_ms)?;
        }
        for receipt in &self.receipts {
            receipt.validate(self.generation)?;
        }
        require(
            strictly_ordered(self.holds.iter().map(|hold| hold.hold_id.as_str())),
            "holds are duplicated or out of order",
        )?;
        require(
            strictly_ordered(self.receipts.iter().map(|row| row.request_id.as_str())),
            "receipts are duplicated or out of order",
        )?;
        require(
            self.accounting == self.measure(storage)?,
            "hold set accounting differs from its content",
        )
    }

    fn validate_envelope(&self, enrollment: &Enrollment) -> Result<()> {
        require(
            self.record_type == RECORD_TYPE
                && self.version == HOLD_SET_VERSION
                && self.encoder == ENCODER
                && self.policy_version == POLICY_VERSION,
            "unsupported hold set envelope",
        )?;
        require(
            self.allocation_id == enrollment.allocation_id
                && self.tenant == enrollment.tenant
                && self.workspace == enrollment.workspace,
            "hold set belongs to another allocation",
        )?;
        require(
            is_ulid(&self.publication_id)
                && is_ulid(&self.batch_id)
                && self.time_floor_ms >= enrollment.created_ms,
            "invalid hold set publication",
        )?;
        let Some(previous) = &self.previous else {
            return require(
                canonical(self)? == canonical(&genesis(enrollment))?,
                "only the exact first generation has no predecessor",
            );
        };
        require(
            self.publication_kind != PublicationKind::Genesis
                && previous.generation >= 1
                && previous.generation.checked_add(1) == Some(self.generation)
                && is_ulid(&previous.publication_id)
                && previous.publication_id != self.publication_id
                && is_snapshot_digest(&previous.sha256),
            "hold set does not follow its predecessor",
        )
    }

    /// Checks all shares and returns the accounting that fits the content.
    pub(crate) fn measure(&self, storage: &ScopedStorage) -> Result<Accounting> {
        let count = |kind| {
            self.holds
                .iter()
                .filter(|hold| hold.owner.kind() == kind)
                .count()
        };
        let (flow_holds, named_holds) = (count(OwnerKind::FlowReader), count(OwnerKind::Named));
        require(flow_holds <= FLOW_SHARE.holds, "Flow holds are full")?;
        require(named_holds <= NAMED_SHARE.holds, "named holds are full")?;
        let slots = slots(&self.holds, &self.receipts);
        check_slots(slots)?;

        let (total, snapshots) = self.measure_descriptors(storage)?;
        self.check_live_receipts(&snapshots)?;
        let mut receipt_bytes = 0;
        for receipt in &self.receipts {
            receipt_bytes += canonical(receipt)?.len();
        }
        Ok(Accounting {
            named_holds: named_holds as u64,
            flow_holds: flow_holds as u64,
            descriptor_bytes: total.bytes as u64,
            receipt_bytes: receipt_bytes as u64,
            dependency_paths: total.paths.len() as u64,
            reserved_receipts: slots.reserved as u64,
        })
    }

    fn measure_descriptors(
        &self,
        storage: &ScopedStorage,
    ) -> Result<(DescriptorUse, BTreeMap<&str, String>)> {
        require(
            strictly_ordered(self.descriptors.iter().map(|entry| entry.sha256.as_str())),
            "descriptors are duplicated or out of order",
        )?;
        let users = |kind| {
            self.holds
                .iter()
                .filter(|hold| hold.owner.kind() == kind)
                .map(|hold| hold.descriptor_sha256.as_str())
                .collect::<BTreeSet<_>>()
        };
        let (flow_users, named_users) = (users(OwnerKind::FlowReader), users(OwnerKind::Named));
        let mut flow = DescriptorUse::default();
        let mut named = DescriptorUse::default();
        let mut total = DescriptorUse::default();
        let mut snapshots = BTreeMap::new();
        for entry in &self.descriptors {
            let digest = entry.sha256.as_str();
            let in_flow = flow_users.contains(digest);
            let in_named = named_users.contains(digest);
            require(in_flow || in_named, "descriptor has no hold")?;
            let (snapshot_id, paths) = entry.validate(storage)?;
            let bytes = canonical(entry)?.len();
            if in_flow {
                flow.add(bytes, &paths);
            }
            if in_named {
                named.add(bytes, &paths);
            }
            total.add(bytes, &paths);
            snapshots.insert(digest, snapshot_id);
        }
        // A descriptor is charged to each kind that uses it, so these also bound the total.
        flow.check(&FLOW_SHARE, "Flow")?;
        named.check(&NAMED_SHARE, "named")?;
        Ok((total, snapshots))
    }

    fn check_live_receipts(&self, snapshots: &BTreeMap<&str, String>) -> Result<()> {
        let mut by_hold = BTreeMap::new();
        let mut by_request = BTreeMap::new();
        for hold in &self.holds {
            require(
                snapshots.contains_key(hold.descriptor_sha256.as_str()),
                "hold has no descriptor",
            )?;
            by_hold.insert(hold.hold_id.as_str(), hold);
            require(
                by_request
                    .insert(hold.request_id.as_str(), hold.hold_id.as_str())
                    .is_none(),
                "two holds share one acquisition request",
            )?;
        }
        let mut renewals = BTreeMap::<&str, BTreeSet<Option<u64>>>::new();
        for receipt in &self.receipts {
            let hold_id = receipt.hold_id.as_deref();
            require(
                by_request
                    .get(receipt.request_id.as_str())
                    .is_none_or(|owner| hold_id == Some(*owner)),
                "receipt uses the request of another hold",
            )?;
            let Some(hold) = hold_id.and_then(|id| by_hold.get(id)) else {
                continue;
            };
            let snapshot = snapshots
                .get(hold.descriptor_sha256.as_str())
                .map_or("", String::as_str);
            require(
                receipt.agrees_with(hold, snapshot),
                "receipt disagrees with its live hold",
            )?;
            if receipt.result == Outcome::Renewed {
                let stored = renewals.entry(hold.hold_id.as_str()).or_default();
                require(
                    stored.insert(receipt.revision),
                    "live hold repeats a renewal revision",
                )?;
                require(
                    stored.len() <= MAX_RENEWAL_RECEIPTS,
                    "live hold stores too many renewals",
                )?;
            }
        }
        Ok(())
    }
}
