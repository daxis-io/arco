//! Ledger-slot intents (ADR-045 section 5.2).
//!
//! Before a governance writer reserves ledger slot `N`, it records an
//! **intent**: the exact bytes of the event that slot must hold, and their
//! digest. An intent is evidence of what the slot's event must be. It is not
//! an owner token: the reservation stays the only owner token, and the event
//! file at the event ID's path is what publishes.
//!
//! Intents are separate objects that old binaries never read, so they are
//! one of the writes allowed before the format-capability marker
//! (ADR-045 section 14.3). This module is the reader: the slot-ownership
//! protocol that writes and adopts intents ships with the ledger protocol
//! activation (phase P3).

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use arco_core::{AuthorityScope, BoundScope};

use crate::error::{CatalogError, Result};

use super::events::MetastoreEvent;

/// Scope-relative prefix of ledger-slot intents.
pub const METASTORE_SLOT_INTENT_PREFIX: &str = "ledger/metastore-intents/";

/// The persisted version of [`MetastoreSlotIntentV1`].
pub const METASTORE_SLOT_INTENT_VERSION: u32 = 1;

/// The scope-relative path of the intent for ledger slot `sequence`.
#[must_use]
pub fn metastore_slot_intent_path(sequence: u64) -> String {
    format!("{METASTORE_SLOT_INTENT_PREFIX}{sequence:020}.json")
}

/// A ledger-slot intent (version 1).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MetastoreSlotIntentV1 {
    /// Always [`METASTORE_SLOT_INTENT_VERSION`].
    pub version: u32,
    /// The exact scope of the ledger.
    pub scope: BoundScope,
    /// The ledger slot.
    pub sequence: u64,
    /// The event ID the slot's reservation must name.
    pub event_id: String,
    /// Lowercase hex SHA-256 of [`Self::event_json`]'s UTF-8 bytes.
    pub event_sha256: String,
    /// The exact bytes of the event file, as UTF-8 JSON.
    pub event_json: String,
    /// When the writer recorded the intent (milliseconds since the epoch).
    pub recorded_at_ms: i64,
}

impl MetastoreSlotIntentV1 {
    /// Builds the intent for `event`, whose exact file bytes are `event_json`.
    ///
    /// # Errors
    ///
    /// Returns a validation error when the bytes do not decode as `event`.
    pub fn new(scope: &AuthorityScope, event: &MetastoreEvent, event_json: String) -> Result<Self> {
        let intent = Self {
            version: METASTORE_SLOT_INTENT_VERSION,
            scope: BoundScope::from_authority_scope(scope)?,
            sequence: event.sequence,
            event_id: event.event_id.clone(),
            event_sha256: hex::encode(Sha256::digest(event_json.as_bytes())),
            event_json,
            recorded_at_ms: chrono::Utc::now().timestamp_millis(),
        };
        intent.validate(scope, event.sequence)?;
        Ok(intent)
    }

    /// Decodes an intent read from slot `sequence` of the ledger in `scope`.
    ///
    /// # Errors
    ///
    /// Returns a validation error when the intent does not decode, names
    /// another scope or slot, or its event bytes do not match their digest
    /// or do not decode as the named event.
    pub fn decode(bytes: &[u8], scope: &AuthorityScope, sequence: u64) -> Result<Self> {
        let intent: Self =
            serde_json::from_slice(bytes).map_err(|error| CatalogError::Validation {
                message: format!("invalid ledger-slot intent: {error}"),
            })?;
        intent.validate(scope, sequence)?;
        Ok(intent)
    }

    /// The event the slot must hold.
    ///
    /// # Errors
    ///
    /// Returns a validation error when the event bytes do not decode.
    pub fn event(&self) -> Result<MetastoreEvent> {
        serde_json::from_str(&self.event_json).map_err(|error| CatalogError::Validation {
            message: format!("ledger-slot intent event does not decode: {error}"),
        })
    }

    fn validate(&self, scope: &AuthorityScope, sequence: u64) -> Result<()> {
        let invalid = |message: &str| {
            Err(CatalogError::Validation {
                message: format!("invalid ledger-slot intent: {message}"),
            })
        };
        if self.version != METASTORE_SLOT_INTENT_VERSION {
            return invalid("unsupported version");
        }
        if !self.scope.is(scope) {
            return invalid("scope mismatch");
        }
        if self.sequence != sequence {
            return invalid("slot mismatch");
        }
        if hex::encode(Sha256::digest(self.event_json.as_bytes())) != self.event_sha256 {
            return invalid("event digest mismatch");
        }
        let event = self.event()?;
        if event.event_id != self.event_id || event.sequence != self.sequence {
            return invalid("event identity mismatch");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::metastore::events::{
        LifecycleState, MetastoreMutation, PrincipalKind, PrincipalRecord,
    };

    fn scope() -> AuthorityScope {
        AuthorityScope::metastore("acme", "main").expect("scope")
    }

    fn event(sequence: u64) -> MetastoreEvent {
        MetastoreEvent {
            scope: None,
            event_id: format!("evt-{sequence}"),
            sequence,
            mutation: MetastoreMutation::PrincipalUpserted(PrincipalRecord {
                principal_id: "alice".into(),
                name: "alice".into(),
                principal_kind: PrincipalKind::User,
                owner: "admin".into(),
                lifecycle_state: LifecycleState::Active,
                updated_at_ms: 1,
                properties: BTreeMap::new(),
            }),
        }
    }

    #[test]
    fn intents_round_trip_and_bind_scope_slot_and_bytes() {
        let event = event(7);
        let json = serde_json::to_string_pretty(&event).expect("event bytes");
        let intent = MetastoreSlotIntentV1::new(&scope(), &event, json).expect("intent");
        assert_eq!(
            metastore_slot_intent_path(7),
            "ledger/metastore-intents/00000000000000000007.json"
        );
        let bytes = serde_json::to_vec(&intent).expect("encode");
        assert_eq!(
            MetastoreSlotIntentV1::decode(&bytes, &scope(), 7).expect("decode"),
            intent
        );
        assert_eq!(intent.event().expect("event"), event);

        let other_scope = AuthorityScope::metastore("acme", "other").expect("scope");
        assert!(MetastoreSlotIntentV1::decode(&bytes, &other_scope, 7).is_err());
        assert!(MetastoreSlotIntentV1::decode(&bytes, &scope(), 8).is_err());

        let mut tampered = intent.clone();
        tampered.event_json.push(' ');
        assert!(
            MetastoreSlotIntentV1::decode(
                &serde_json::to_vec(&tampered).expect("encode"),
                &scope(),
                7
            )
            .is_err()
        );
        let mut renamed = intent;
        renamed.event_id = "evt-other".into();
        assert!(
            MetastoreSlotIntentV1::decode(
                &serde_json::to_vec(&renamed).expect("encode"),
                &scope(),
                7
            )
            .is_err()
        );
    }

    #[test]
    fn intents_refuse_unknown_versions_and_fields() {
        let event = event(3);
        let json = serde_json::to_string(&event).expect("event bytes");
        let intent = MetastoreSlotIntentV1::new(&scope(), &event, json).expect("intent");
        let mut value = serde_json::to_value(&intent).expect("encode");
        value["version"] = 2.into();
        assert!(
            MetastoreSlotIntentV1::decode(&serde_json::to_vec(&value).expect("bytes"), &scope(), 3)
                .is_err()
        );
        let mut value = serde_json::to_value(&intent).expect("encode");
        value["extra"] = true.into();
        assert!(
            MetastoreSlotIntentV1::decode(&serde_json::to_vec(&value).expect("bytes"), &scope(), 3)
                .is_err()
        );
    }
}
