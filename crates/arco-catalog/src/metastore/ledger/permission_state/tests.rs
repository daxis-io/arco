use std::collections::BTreeMap;

use super::*;
use crate::authz::decision::IdentityBinding;
use crate::metastore::events::{
    CatalogObjectRecord, GrantIdentityCut, GrantRecord, MetastoreEvent, MetastoreMutation,
    PrincipalKind, PrincipalRecord, StorageCredentialRecord, TableSecurableRecord,
};

const ALLOCATION: Uuid = Uuid::from_u128(43);

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::new("tenant", "workspace", "store").unwrap()
}

fn position() -> MetastoreLedgerWatermark {
    MetastoreLedgerWatermark {
        sequence: 9,
        event_id: "event-9".into(),
    }
}

fn empty() -> MetastoreState {
    MetastoreState {
        ledger_watermark: Some(position().event_id),
        ..MetastoreState::empty()
    }
}

fn restore(bytes: &[u8]) -> Result<MetastoreState> {
    decode(&scope(), ALLOCATION, 1, &position(), bytes)
}

fn grant() -> GrantRecord {
    GrantRecord {
        grant_id: "g".into(),
        object_id: "t".into(),
        object_type: "TABLE".into(),
        principal_id: "p".into(),
        privilege: "SELECT".into(),
        owner: "admin".into(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 123,
        properties: BTreeMap::from([
            ("grant_option".into(), "TRUE".into()),
            ("unrelated".into(), "sensitive".into()),
        ]),
        identity_cut: Some(GrantIdentityCut {
            tenant_id: "tenant".into(),
            identity_manifest_id: "m".into(),
            identity_sequence: 2,
            membership_revision: 1,
        }),
    }
}

#[test]
fn version_one_has_stable_bytes() {
    let expected = concat!(
        r#"{"version":1,"scope":{"tenant_id":"tenant","workspace_id":"workspace","metastore_id":"store"},"#,
        r#""allocation":"00000000-0000-0000-0000-00000000002b","incarnation":1,"#,
        r#""position":{"event_id":"event-9","sequence":9},"#,
        r#""state":{"event_scopes":{},"catalog_objects":{},"catalog_object_names":{},"#,
        r#""principals":{},"principal_names":{},"grants":{},"storage_credentials":{},"#,
        r#""external_locations":{},"managed_roots":{},"workspace_bindings":{},"ledger_watermark":"event-9"}}"#,
    );
    let bytes = encode(&scope(), ALLOCATION, 1, &position(), &empty()).unwrap();
    assert_eq!(bytes.as_ref(), expected.as_bytes());
    assert_eq!(restore(expected.as_bytes()).unwrap(), empty());
}

#[test]
fn requires_exact_durable_binding_and_position() {
    let state = empty();
    let bytes = encode(&scope(), ALLOCATION, 1, &position(), &state).unwrap();
    assert_eq!(restore(&bytes).unwrap(), state);
    for other in [
        ControlPlaneScope::new("other", "workspace", "store"),
        ControlPlaneScope::new("tenant", "other", "store"),
        ControlPlaneScope::new("tenant", "workspace", "other"),
    ] {
        assert!(decode(&other.unwrap(), ALLOCATION, 1, &position(), &bytes).is_err());
    }
    assert!(decode(&scope(), Uuid::from_u128(44), 1, &position(), &bytes).is_err());
    assert!(decode(&scope(), ALLOCATION, 2, &position(), &bytes).is_err());
    let mut other = position();
    other.sequence += 1;
    assert!(decode(&scope(), ALLOCATION, 1, &other, &bytes).is_err());
    other = position();
    other.event_id = "different".into();
    assert!(decode(&scope(), ALLOCATION, 1, &other, &bytes).is_err());
    assert!(encode(&scope(), ALLOCATION, 1, &other, &state).is_err());
    other.sequence = 0;
    other.event_id = position().event_id;
    assert!(encode(&scope(), ALLOCATION, 1, &other, &state).is_err());
}

#[test]
fn rejects_noncanonical_encodings_and_inconsistent_row_keys() {
    let mut state = empty();
    state.grants.insert("g".into(), grant());
    assert!(encode(&scope(), ALLOCATION, 1, &position(), &state).is_err());
    compact(&mut state);
    let bytes = encode(&scope(), ALLOCATION, 1, &position(), &state).unwrap();
    let json = std::str::from_utf8(&bytes).unwrap();
    for bad in [
        format!("{json} "),
        json.replace("\"version\":1", "\"version\":2"),
        json.replace("\"version\":1", "\"version\":1,\"unknown\":42"),
        json.replace("\"grant_id\":", "\"unknown\":false,\"grant_id\":"),
        json.replace(
            "\"grant_option\":\"TRUE\"",
            "\"grant_option\":\"false\",\"grant_option\":\"TRUE\"",
        ),
        json.replace("\"grant_id\":\"g\"", "\"grant_id\":\"other\""),
        json.replace("\"properties\":{", "\"properties\":{\"extra\":\"data\","),
    ] {
        assert_ne!(bad, json);
        assert!(restore(bad.as_bytes()).is_err());
    }
    let row = state.grants.remove("g").unwrap();
    state.grants.insert("different".into(), row);
    assert!(check_size(&state).is_err());
}

#[test]
fn enforces_rows_and_whole_encoded_bytes_including_escaping_and_header() {
    let mut state = empty();
    for i in 0..MAX_CHECKPOINT_ROWS {
        state
            .principal_bindings
            .insert(format!("p{i}"), IdentityBinding::new("i", "c"));
    }
    check_size(&state).unwrap();
    state
        .principal_bindings
        .insert("extra".into(), IdentityBinding::new("i", "c"));
    assert!(check_size(&state).is_err());
    assert!(encode(&scope(), ALLOCATION, 1, &position(), &state).is_err());
    state = empty();
    state
        .principal_bindings
        .insert("p".into(), IdentityBinding::new("", "c"));
    let overhead = encode(&scope(), ALLOCATION, 1, &position(), &state)
        .unwrap()
        .len();
    let issuer = "a".repeat(MAX_CHECKPOINT_BYTES - overhead);
    state
        .principal_bindings
        .insert("p".into(), IdentityBinding::new(&issuer, "c"));
    let mut bytes = encode(&scope(), ALLOCATION, 1, &position(), &state)
        .unwrap()
        .to_vec();
    assert_eq!(bytes.len(), MAX_CHECKPOINT_BYTES);
    assert_eq!(restore(&bytes).unwrap(), state);
    bytes.push(b' ');
    assert!(restore(&bytes).is_err());
    state
        .principal_bindings
        .insert("p".into(), IdentityBinding::new(issuer, "cc"));
    check_size(&state).unwrap();
    assert!(encode(&scope(), ALLOCATION, 1, &position(), &state).is_err());
    state.principal_bindings.insert(
        "p".into(),
        IdentityBinding::new("\n".repeat(MAX_CHECKPOINT_BYTES / 2), "c"),
    );
    assert!(check_size(&state).is_err());
}

#[test]
fn repeated_renames_and_credential_payloads_are_absent_from_the_projection() {
    let mut state = MetastoreState::empty();
    let scope = scope();
    for sequence in 1..=10_000 {
        let principal = PrincipalRecord {
            principal_id: "p".into(),
            name: format!("name-{sequence}"),
            principal_kind: PrincipalKind::User,
            owner: "admin".into(),
            lifecycle_state: LifecycleState::Disabled,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        };
        state.apply_event(&MetastoreEvent::new_scoped(
            &scope,
            format!("event-{sequence}"),
            sequence,
            MetastoreMutation::PrincipalUpserted(principal),
        ));
        compact(&mut state);
        assert!(state.event_scopes.is_empty());
        assert!(state.principal_names.is_empty());
    }
    state.storage_credentials.insert(
        "credential".into(),
        StorageCredentialRecord {
            credential_id: "credential".into(),
            name: "credential".into(),
            cloud: "cloud".into(),
            owner: "admin".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
            secret_material_ref: Some("private".into()),
            encrypted_payload: Some("private".repeat(MAX_CHECKPOINT_BYTES)),
        },
    );
    let position = MetastoreLedgerWatermark {
        sequence: 10_000,
        event_id: "event-10000".into(),
    };
    assert!(encode(&scope, ALLOCATION, 1, &position, &state).is_err());
    compact(&mut state);
    let bytes = encode(&scope, ALLOCATION, 1, &position, &state).unwrap();
    assert!(bytes.len() < 1024);
    assert!(!std::str::from_utf8(&bytes).unwrap().contains("private"));
    assert_eq!(
        state.principals.get("p").unwrap().lifecycle_state,
        LifecycleState::Disabled
    );
}

#[test]
fn tail_after_restart_preserves_retirement_revocation_and_overlap_evidence() {
    let mut full = empty();
    let table = TableSecurableRecord {
        table_id: "t".into(),
        catalog_event_id: arco_core::EventId::generate(),
        catalog_snapshot_version: 42,
        retired: true,
    };
    let legacy = CatalogObjectRecord {
        object_id: "t".into(),
        object_type: "table".into(),
        qualified_name: "db.schema.t".into(),
        owner: "owner".into(),
        lifecycle_state: LifecycleState::Deleted,
        updated_at_ms: 1,
        properties: BTreeMap::new(),
    };
    full.catalog_objects.insert("t".into(), legacy);
    full.table_securables.insert("t".into(), table.clone());
    full.grants.insert("g".into(), grant());
    full.principal_bindings
        .insert("p".into(), IdentityBinding::new("issuer", "sub"));
    let mut prefix = full.clone();
    compact(&mut prefix);
    let bytes = encode(&scope(), ALLOCATION, 1, &position(), &prefix).unwrap();
    let mut restored = restore(&bytes).unwrap();
    assert_eq!(restored, prefix);
    let active = restored.grants.get("g").unwrap();
    assert_eq!(active.identity_cut, grant().identity_cut);
    assert_eq!(
        active.properties,
        BTreeMap::from([("grant_option".into(), "TRUE".into())])
    );
    assert!(restored.principal_bindings.contains_key("p"));
    let delayed_create = MetastoreMutation::TableSecurableChanged(TableSecurableRecord {
        retired: false,
        ..table
    });
    let revoke = MetastoreMutation::GrantUpserted(GrantRecord {
        lifecycle_state: LifecycleState::Deleted,
        ..grant()
    });
    for event in [
        MetastoreEvent::new_scoped(&scope(), "event-10", 10, delayed_create),
        MetastoreEvent::new_scoped(&scope(), "event-11", 11, revoke),
    ] {
        full.apply_event(&event);
        restored.apply_event(&event);
        compact(&mut restored);
    }
    compact(&mut full);
    assert_eq!(restored, full);
    assert!(restored.grants.is_empty());
    assert!(restored.table_securables.get("t").unwrap().retired);
    assert!(restored.catalog_objects.contains_key("t"));
}

#[test]
fn compilers_agree_before_and_after_checkpoint() {
    use crate::authz::compiler::{
        PermissionCompileInput, SecurableObject, TypedIndexInput, compile_permissions,
        compile_typed_index,
    };
    use crate::identity::memberships::IdentitySnapshot;
    use crate::metastore::events::{ExternalLocationRecord, ManagedRootRecord};

    let mut state = empty();
    state.principals.insert(
        "p".into(),
        PrincipalRecord {
            principal_id: "p".into(),
            name: "user".into(),
            principal_kind: PrincipalKind::User,
            owner: "admin".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 1,
            properties: BTreeMap::new(),
        },
    );
    state
        .principal_bindings
        .insert("p".into(), IdentityBinding::new("issuer", "sub"));
    state.grants.insert(
        "g".into(),
        GrantRecord {
            identity_cut: None,
            ..grant()
        },
    );
    state.external_locations.insert(
        "loc".into(),
        ExternalLocationRecord {
            location_id: "loc".into(),
            name: "private".into(),
            url: "s3://private".into(),
            credential_id: "private".into(),
            owner: "p".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 2,
            properties: BTreeMap::new(),
        },
    );
    state.managed_roots.insert(
        "root".into(),
        ManagedRootRecord {
            root_id: "root".into(),
            name: "private".into(),
            workspace_id: "workspace".into(),
            url: "s3://private".into(),
            owner: "p".into(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 3,
            properties: BTreeMap::new(),
        },
    );
    let compile = |input: &MetastoreState| {
        let watermark = input.ledger_watermark.as_deref().unwrap();
        let location = input.external_locations.get("loc").unwrap();
        let root = input.managed_roots.get("root").unwrap();
        let legacy = compile_permissions(PermissionCompileInput {
            metastore: input,
            identity: &IdentitySnapshot::new(watermark.to_owned(), Vec::new()),
            securables: &[
                SecurableObject::new("t", "TABLE", None, ""),
                SecurableObject::new(
                    &location.location_id,
                    "EXTERNAL_LOCATION",
                    None,
                    &location.owner,
                ),
                SecurableObject::new(&root.root_id, "MANAGED_ROOT", None, &root.owner),
            ],
            ledger_watermark: watermark,
        })
        .unwrap();
        let typed = compile_typed_index(
            TypedIndexInput::new(input, watermark)
                .with_identity_binding(&|p| input.principal_bindings.get(&p.principal_id).cloned()),
        );
        (legacy, typed)
    };
    let (legacy, typed) = compile(&state);
    compact(&mut state);
    let bytes = encode(&scope(), ALLOCATION, 1, &position(), &state).unwrap();
    assert!(!std::str::from_utf8(&bytes).unwrap().contains("private"));
    let (legacy_after, typed_after) = compile(&restore(&bytes).unwrap());
    assert_eq!(legacy.rows().len(), 3);
    assert_eq!(legacy.rows(), legacy_after.rows());
    assert_eq!(typed.principal("p"), typed_after.principal("p"));
    assert!(typed.grants().any(|g| g.grant_option));
    assert!(typed.grants().eq(typed_after.grants()));
}
