//! Task 3 coverage for compiled catalog permissions.
//!
//! The typed-matching cases port PR #481 (`audit-fix/authz-grant-object-type`),
//! adapted so parent references resolve over the typed authority chain.

// Advisory lint scope for test code (#331): the pedantic/nursery lints below
// conflict with test ergonomics here; production code keeps them active.
#![allow(clippy::cast_possible_wrap)]

use std::collections::BTreeMap;

use arco_catalog::authz::compiler::{
    CompiledPermissionRow, CompiledPermissionSet, GrantProvenance, PermissionCompileInput,
    SecurableObject, TypedIndexInput, compile_permissions, compile_typed_index,
};
use arco_catalog::authz::decision::{AuthzDecision, AuthzRequest, DecisionOutcome};
use arco_catalog::authz::privileges::Privilege;
use arco_catalog::authz::securable::{SecurableRef, SecurableType};
use arco_catalog::error::CatalogError;
use arco_catalog::identity::memberships::{GroupMembership, IdentitySnapshot};
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, MetastoreEvent, MetastoreMutation, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::replay::{MetastoreState, replay_events};

#[test]
fn permission_compiler_expands_transitive_groups_and_inherited_grants() {
    let state = replay_events(events().iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new(
        "groups-rev-7",
        vec![
            GroupMembership::new("user_alice", "group_analysts"),
            GroupMembership::new("group_analysts", "group_data"),
        ],
    );
    let hierarchy = vec![
        SecurableObject::new("catalog_sales", "CATALOG", None, "owner_sales"),
        SecurableObject::new(
            "schema_retail",
            "SCHEMA",
            Some("catalog_sales"),
            "owner_sales",
        ),
        SecurableObject::new(
            "table_orders",
            "TABLE",
            Some("schema_retail"),
            "owner_sales",
        ),
    ];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_004",
    })
    .expect("compile permissions");

    let alice_table_select = compiled
        .rows_for_principal_object_privilege(
            "user_alice",
            "table_orders",
            "TABLE",
            Privilege::Select,
        )
        .collect::<Vec<_>>();
    assert_eq!(alice_table_select.len(), 1);
    assert_eq!(alice_table_select[0].source_object_id, "catalog_sales");
    assert_eq!(alice_table_select[0].source_principal_id, "group_data");
    assert_eq!(
        alice_table_select[0].inheritance_path,
        "catalog_sales/schema_retail/table_orders"
    );
    assert_eq!(alice_table_select[0].group_snapshot_version, "groups-rev-7");
}

#[test]
fn permission_compiler_treats_owners_as_manage_grant_sources() {
    let state = replay_events(events().iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new("groups-rev-8", Vec::new());
    let hierarchy = vec![SecurableObject::new(
        "table_orders",
        "TABLE",
        None,
        "owner_sales",
    )];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_004",
    })
    .expect("compile permissions");

    let owner_manage = compiled
        .rows_for_principal_object_privilege(
            "owner_sales",
            "table_orders",
            "TABLE",
            Privilege::Manage,
        )
        .collect::<Vec<_>>();
    assert_eq!(owner_manage.len(), 1);
    assert_eq!(owner_manage[0].source, "owner");
    assert!(owner_manage[0].grant_option);
}

#[test]
fn permission_compiler_omits_deleted_grants_and_disabled_principals() {
    let state = replay_events(events().iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new("groups-rev-9", Vec::new());
    let hierarchy = vec![SecurableObject::new(
        "table_orders",
        "TABLE",
        None,
        "owner_sales",
    )];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_004",
    })
    .expect("compile permissions");

    assert_eq!(
        compiled
            .rows_for_principal_object_privilege(
                "user_disabled",
                "table_orders",
                "TABLE",
                Privilege::Select,
            )
            .count(),
        0
    );
    assert_eq!(
        compiled
            .rows_for_principal_object_privilege(
                "user_revoked",
                "table_orders",
                "TABLE",
                Privilege::Select,
            )
            .count(),
        0
    );
}

#[test]
fn permission_compiler_omits_inactive_effective_members_and_inactive_owners() {
    let state = replay_events(events().iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new(
        "groups-rev-10",
        vec![GroupMembership::new("user_disabled", "group_data")],
    );
    let hierarchy = vec![SecurableObject::new(
        "table_orders",
        "TABLE",
        None,
        "user_disabled",
    )];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_004",
    })
    .expect("compile permissions");

    assert_eq!(
        compiled
            .rows_for_principal_object_privilege(
                "user_disabled",
                "table_orders",
                "TABLE",
                Privilege::Select,
            )
            .count(),
        0
    );
    assert_eq!(
        compiled
            .rows_for_principal_object_privilege(
                "user_disabled",
                "table_orders",
                "TABLE",
                Privilege::Manage,
            )
            .count(),
        0
    );
}

#[test]
fn permission_compiler_ignores_grants_that_name_another_securable_type() {
    let events = events_with_bob([
        grant(
            "event_011",
            11,
            "grant_location_manage",
            "turntable.verification",
            "EXTERNAL_LOCATION",
            "user_alice",
            "MANAGE",
            LifecycleState::Active,
        ),
        grant(
            "event_012",
            12,
            "grant_connection_create",
            "turntable.verification",
            "CONNECTION",
            "user_alice",
            "CREATE_TABLE",
            LifecycleState::Active,
        ),
        grant(
            "event_013",
            13,
            "grant_schema_create",
            "turntable.verification",
            "schema",
            "user_bob",
            "CREATE_TABLE",
            LifecycleState::Active,
        ),
    ]);
    let state = replay_events(events.iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new("groups-rev-11", Vec::new());
    let hierarchy = vec![SecurableObject::new(
        "turntable.verification",
        "SCHEMA",
        None,
        "owner_sales",
    )];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_013",
    })
    .expect("compile permissions");

    // Both of Alice's grants carry the schema's ID under another type, so neither applies.
    let alice_rows = principal_rows(&compiled, "user_alice");
    assert!(alice_rows.is_empty(), "{alice_rows:?}");
    assert_eq!(
        decide(
            &compiled,
            "user_alice",
            "turntable.verification",
            "SCHEMA",
            Privilege::CreateTable,
        ),
        DecisionOutcome::Deny
    );

    // Object types compare ignoring ASCII case.
    let bob_create_table = compiled
        .rows_for_principal_object_privilege(
            "user_bob",
            "turntable.verification",
            "SCHEMA",
            Privilege::CreateTable,
        )
        .collect::<Vec<_>>();
    assert_eq!(bob_create_table.len(), 1);
    assert_eq!(
        bob_create_table[0].source_grant_id.as_deref(),
        Some("grant_schema_create")
    );
    assert_eq!(bob_create_table[0].object_type, "SCHEMA");
    assert_eq!(
        decide(
            &compiled,
            "user_bob",
            "turntable.verification",
            "SCHEMA",
            Privilege::CreateTable,
        ),
        DecisionOutcome::Allow
    );
}

#[test]
fn permission_compiler_keeps_colliding_ids_of_different_securable_types_apart() {
    let events = events_with_bob([
        grant(
            "event_011",
            11,
            "grant_location_read",
            "shared_id",
            "EXTERNAL_LOCATION",
            "user_alice",
            "READ_FILES",
            LifecycleState::Active,
        ),
        grant(
            "event_012",
            12,
            "grant_schema_manage",
            "shared_id",
            "SCHEMA",
            "user_bob",
            "MANAGE",
            LifecycleState::Active,
        ),
    ]);
    let state = replay_events(events.iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new("groups-rev-12", Vec::new());
    // A flat hierarchy, as the production permission source builds it: catalog objects
    // and external locations have separate ID namespaces, so their IDs can collide.
    let hierarchy = vec![
        SecurableObject::new("shared_id", "SCHEMA", None, "owner_sales"),
        SecurableObject::new("shared_id", "EXTERNAL_LOCATION", None, "owner_sales"),
    ];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_012",
    })
    .expect("compile permissions");

    let alice_rows = principal_rows(&compiled, "user_alice");
    assert_eq!(alice_rows.len(), 1, "{alice_rows:?}");
    assert_eq!(alice_rows[0].object_type, "EXTERNAL_LOCATION");
    assert_eq!(alice_rows[0].privilege, Privilege::ReadFiles);
    assert_eq!(
        alice_rows[0].source_grant_id.as_deref(),
        Some("grant_location_read")
    );

    let bob_rows = principal_rows(&compiled, "user_bob");
    assert_eq!(bob_rows.len(), 1, "{bob_rows:?}");
    assert_eq!(bob_rows[0].object_type, "SCHEMA");
    assert_eq!(
        decide(
            &compiled,
            "user_bob",
            "shared_id",
            "SCHEMA",
            Privilege::CreateTable,
        ),
        DecisionOutcome::Allow
    );
    // A grant on the schema does not reach the location's files.
    assert_eq!(
        decide(
            &compiled,
            "user_bob",
            "shared_id",
            "EXTERNAL_LOCATION",
            Privilege::ReadFiles,
        ),
        DecisionOutcome::Deny
    );
}

#[test]
fn permission_compiler_inherits_only_through_the_named_parent() {
    let events = events_with_bob([grant(
        "event_011",
        11,
        "grant_schema_use",
        "shared_id",
        "SCHEMA",
        "user_bob",
        "USE_SCHEMA",
        LifecycleState::Active,
    )]);
    let state = replay_events(events.iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new(
        "groups-rev-13",
        vec![
            GroupMembership::new("user_alice", "group_analysts"),
            GroupMembership::new("group_analysts", "group_data"),
        ],
    );
    // Only the schema has a parent. The location that shares its ID is a root.
    let hierarchy = vec![
        SecurableObject::new("catalog_sales", "CATALOG", None, "owner_sales"),
        SecurableObject::new("shared_id", "EXTERNAL_LOCATION", None, "owner_sales"),
        SecurableObject::new("shared_id", "SCHEMA", Some("catalog_sales"), "owner_sales"),
    ];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_011",
    })
    .expect("compile permissions");

    // The catalog grant reaches the schema through its parent, and not the location.
    let alice_schema_select = compiled
        .rows_for_principal_object_privilege("user_alice", "shared_id", "SCHEMA", Privilege::Select)
        .collect::<Vec<_>>();
    assert_eq!(alice_schema_select.len(), 1);
    assert_eq!(alice_schema_select[0].source_object_id, "catalog_sales");
    assert_eq!(
        alice_schema_select[0].inheritance_path,
        "catalog_sales/shared_id"
    );
    assert_eq!(
        compiled
            .rows_for_principal_object_privilege(
                "user_alice",
                "shared_id",
                "EXTERNAL_LOCATION",
                Privilege::Select,
            )
            .count(),
        0
    );

    // A direct grant's path is the securable's ancestry, root first, as on main.
    let bob_schema_use = compiled
        .rows_for_principal_object_privilege(
            "user_bob",
            "shared_id",
            "SCHEMA",
            Privilege::UseSchema,
        )
        .collect::<Vec<_>>();
    assert_eq!(bob_schema_use.len(), 1);
    assert_eq!(bob_schema_use[0].source_object_id, "shared_id");
    assert_eq!(
        bob_schema_use[0].inheritance_path,
        "catalog_sales/shared_id"
    );
    let bob_rows = principal_rows(&compiled, "user_bob");
    assert_eq!(bob_rows.len(), 1, "{bob_rows:?}");
}

#[test]
fn permission_compiler_resolves_parents_over_the_typed_authority_chain() {
    let events = events_with_bob([
        grant(
            "event_011",
            11,
            "grant_schema_select",
            "shared_id",
            "SCHEMA",
            "user_bob",
            "SELECT",
            LifecycleState::Active,
        ),
        grant(
            "event_012",
            12,
            "grant_location_select",
            "shared_id",
            "EXTERNAL_LOCATION",
            "user_alice",
            "SELECT",
            LifecycleState::Active,
        ),
    ]);
    let state = replay_events(events.iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new("groups-rev-14", Vec::new());
    // A bare parent ID shared by a schema and a location: a table's parent is
    // typed as a schema, so it resolves to the schema alone.
    let hierarchy = vec![
        SecurableObject::new("shared_id", "SCHEMA", None, "owner_sales"),
        SecurableObject::new("shared_id", "EXTERNAL_LOCATION", None, "owner_sales"),
        SecurableObject::new("table_orders", "TABLE", Some("shared_id"), "owner_sales"),
    ];

    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_012",
    })
    .expect("a typed parent is never ambiguous");

    let bob_table_select = compiled
        .rows_for_principal_object_privilege("user_bob", "table_orders", "TABLE", Privilege::Select)
        .collect::<Vec<_>>();
    assert_eq!(bob_table_select.len(), 1);
    assert_eq!(
        bob_table_select[0].inheritance_path,
        "shared_id/table_orders"
    );
    // The location that shares the schema's ID is not the table's parent.
    assert_eq!(
        compiled
            .rows_for_principal_object_privilege(
                "user_alice",
                "table_orders",
                "TABLE",
                Privilege::Select,
            )
            .count(),
        0
    );

    // A typed parent that exists only under another type is missing.
    let wrong_type_parent = vec![
        SecurableObject::new("shared_id", "EXTERNAL_LOCATION", None, "owner_sales"),
        SecurableObject::new("table_orders", "TABLE", Some("shared_id"), "owner_sales"),
    ];
    let error = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &wrong_type_parent,
        ledger_watermark: "",
    })
    .expect_err("a table's parent must be a schema");
    assert!(
        matches!(&error, CatalogError::Validation { message } if message.contains("references missing parent 'shared_id'")),
        "{error:?}"
    );
}

#[test]
fn permission_compiler_rejects_ambiguous_and_cyclic_parent_references() {
    let state = MetastoreState::empty();
    let identity = IdentitySnapshot::new("groups-rev-15", Vec::new());
    // Two schemas with one ID: the typed parent itself is ambiguous.
    let duplicate_typed_parent = vec![
        SecurableObject::new("shared_id", "SCHEMA", None, "owner_sales"),
        SecurableObject::new("shared_id", "SCHEMA", None, "owner_sales"),
        SecurableObject::new("table_orders", "TABLE", Some("shared_id"), "owner_sales"),
    ];
    // A type without a typed parent resolves its parent by ID alone.
    let ambiguous_untyped_parent = vec![
        SecurableObject::new("shared_id", "SCHEMA", None, "owner_sales"),
        SecurableObject::new("shared_id", "EXTERNAL_LOCATION", None, "owner_sales"),
        SecurableObject::new("root_a", "MANAGED_ROOT", Some("shared_id"), "owner_sales"),
    ];
    // A schema's parent must be a catalog, so typed chains cannot form a cycle.
    let schema_parented_by_schema = vec![
        SecurableObject::new("schema_a", "SCHEMA", Some("schema_b"), "owner_sales"),
        SecurableObject::new("schema_b", "SCHEMA", Some("schema_a"), "owner_sales"),
    ];
    let mutual_untyped_parents = vec![
        SecurableObject::new("root_a", "MANAGED_ROOT", Some("root_b"), "owner_sales"),
        SecurableObject::new("root_b", "MANAGED_ROOT", Some("root_a"), "owner_sales"),
    ];
    let own_untyped_parent = vec![SecurableObject::new(
        "conn_a",
        "CONNECTION",
        Some("conn_a"),
        "owner_sales",
    )];

    for (hierarchy, expected) in [
        (
            &duplicate_typed_parent,
            "references ambiguous parent 'shared_id'",
        ),
        (
            &ambiguous_untyped_parent,
            "references ambiguous parent 'shared_id'",
        ),
        (
            &schema_parented_by_schema,
            "references missing parent 'schema_b'",
        ),
        (&mutual_untyped_parents, "has a cyclic parent chain"),
        (&own_untyped_parent, "has a cyclic parent chain"),
    ] {
        let error = compile_permissions(PermissionCompileInput {
            metastore: &state,
            identity: &identity,
            securables: hierarchy,
            ledger_watermark: "",
        })
        .expect_err("hierarchy must be rejected");
        assert!(
            matches!(&error, CatalogError::Validation { message } if message.contains(expected)),
            "expected {expected:?}, got {error:?}"
        );
    }
}

#[test]
fn legacy_rows_keep_the_legacy_manage_implication() {
    let state = replay_events(events().iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new("groups-rev-16", Vec::new());
    let hierarchy = vec![SecurableObject::new(
        "table_orders",
        "TABLE",
        None,
        "owner_sales",
    )];
    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_004",
    })
    .expect("compile permissions");

    // The owner row is MANAGE, and on the legacy arm MANAGE implies every
    // privilege main knew, data and storage included.
    for privilege in Privilege::ALL
        .into_iter()
        .filter(|privilege| privilege.is_legacy())
    {
        assert_eq!(
            decide(&compiled, "owner_sales", "table_orders", "TABLE", privilege),
            DecisionOutcome::Allow,
            "{privilege}"
        );
    }
}

#[test]
fn legacy_compile_ignores_v2_only_creation_privileges_and_the_typed_index_keeps_them() {
    let events = events_with_bob([
        grant(
            "event_011",
            11,
            "grant_create_schema",
            "catalog_sales",
            "CATALOG",
            "user_bob",
            "CREATE_SCHEMA",
            LifecycleState::Active,
        ),
        grant(
            "event_012",
            12,
            "grant_create_catalog",
            "metastore_main",
            "METASTORE",
            "user_bob",
            "create catalog",
            LifecycleState::Active,
        ),
    ]);
    let state = replay_events(events.iter()).expect("metastore replay");
    let identity = IdentitySnapshot::new("groups-rev-17", Vec::new());
    let hierarchy = vec![
        SecurableObject::new("metastore_main", "METASTORE", None, ""),
        SecurableObject::new("catalog_sales", "CATALOG", None, "owner_sales"),
    ];
    let compiled = compile_permissions(PermissionCompileInput {
        metastore: &state,
        identity: &identity,
        securables: &hierarchy,
        ledger_watermark: "event_012",
    })
    .expect("compile permissions");

    // As on main, the legacy compile ignores the rows, so no listing or
    // decision changes.
    let bob_rows = principal_rows(&compiled, "user_bob");
    assert!(bob_rows.is_empty(), "{bob_rows:?}");
    for (object_id, object_type) in [
        ("catalog_sales", "CATALOG"),
        ("metastore_main", "METASTORE"),
    ] {
        for privilege in Privilege::ALL {
            assert_eq!(
                decide(&compiled, "user_bob", object_id, object_type, privilege),
                DecisionOutcome::Deny,
                "{privilege} on {object_type}"
            );
        }
    }

    // The typed index recognizes them.
    let index = compile_typed_index(TypedIndexInput::new(&state, "event_012"));
    let create_schema = index.grants_on("user_bob", &SecurableRef::catalog("catalog_sales"));
    assert_eq!(create_schema.len(), 1);
    assert_eq!(create_schema[0].privilege, Privilege::CreateSchema);
    let create_catalog = index.grants_on("user_bob", &SecurableRef::metastore("metastore_main"));
    assert_eq!(create_catalog.len(), 1);
    assert_eq!(create_catalog[0].privilege, Privilege::CreateCatalog);
}

#[test]
fn typed_index_keys_grants_by_type_and_id_and_records_provenance() {
    let events = events_with_bob([
        grant(
            "event_011",
            11,
            "grant_schema_select",
            "shared_id",
            "schema",
            "user_bob",
            "SELECT",
            LifecycleState::Active,
        ),
        grant(
            "event_012",
            12,
            "grant_location_read",
            "shared_id",
            "EXTERNAL_LOCATION",
            "user_bob",
            "READ_FILES",
            LifecycleState::Active,
        ),
        grant(
            "event_013",
            13,
            "grant_connection",
            "shared_id",
            "CONNECTION",
            "user_bob",
            "MANAGE",
            LifecycleState::Active,
        ),
        grant(
            "event_014",
            14,
            "grant_staged",
            "shared_id",
            "SCHEMA",
            "user_bob",
            "MODIFY",
            LifecycleState::Disabled,
        ),
        grant(
            "event_015",
            15,
            "grant_unparsed",
            "shared_id",
            "SCHEMA",
            "user_bob",
            "NOT_A_PRIVILEGE",
            LifecycleState::Active,
        ),
    ]);
    let state = replay_events(events.iter()).expect("metastore replay");
    let provenance = |record: &GrantRecord| {
        if record.grant_id == "grant_schema_select" {
            GrantProvenance::GrantService
        } else {
            GrantProvenance::Legacy
        }
    };
    let index =
        compile_typed_index(TypedIndexInput::new(&state, "event_015").with_provenance(&provenance));

    assert_eq!(index.ledger_watermark(), "event_015");
    assert!(index.fresh());
    let schema_rows = index.grants_on("user_bob", &SecurableRef::schema("shared_id"));
    assert_eq!(schema_rows.len(), 1, "{schema_rows:?}");
    assert_eq!(schema_rows[0].grant_id, "grant_schema_select");
    assert_eq!(schema_rows[0].provenance, GrantProvenance::GrantService);
    let location_rows = index.grants_on(
        "user_bob",
        &SecurableRef::new(SecurableType::ExternalLocation, "shared_id"),
    );
    assert_eq!(location_rows.len(), 1);
    assert_eq!(location_rows[0].provenance, GrantProvenance::Legacy);
    // Unknown securable types, staged (inactive) rows and unparsed privileges
    // are not indexed.
    assert_eq!(
        index
            .grants()
            .filter(|grant| grant.principal_id == "user_bob")
            .count(),
        2
    );
    assert!(
        index
            .grants_on("user_alice", &SecurableRef::schema("shared_id"))
            .is_empty()
    );
    let bob = index.principal("user_bob").expect("indexed principal");
    assert_eq!(bob.lifecycle_state, LifecycleState::Active);
    assert_eq!(bob.identity_binding, None);
}

fn events() -> Vec<MetastoreEvent> {
    vec![
        principal(
            "event_001",
            1,
            "user_alice",
            "alice@example.com",
            PrincipalKind::User,
            LifecycleState::Active,
        ),
        principal(
            "event_002",
            2,
            "group_analysts",
            "analysts",
            PrincipalKind::Group,
            LifecycleState::Active,
        ),
        principal(
            "event_003",
            3,
            "group_data",
            "data",
            PrincipalKind::Group,
            LifecycleState::Active,
        ),
        principal(
            "event_004",
            4,
            "owner_sales",
            "owner-sales",
            PrincipalKind::User,
            LifecycleState::Active,
        ),
        principal(
            "event_005",
            5,
            "user_disabled",
            "disabled@example.com",
            PrincipalKind::User,
            LifecycleState::Disabled,
        ),
        principal(
            "event_006",
            6,
            "user_revoked",
            "revoked@example.com",
            PrincipalKind::User,
            LifecycleState::Active,
        ),
        grant(
            "event_007",
            7,
            "grant_catalog_select",
            "catalog_sales",
            "CATALOG",
            "group_data",
            "SELECT",
            LifecycleState::Active,
        ),
        grant(
            "event_008",
            8,
            "grant_disabled",
            "table_orders",
            "TABLE",
            "user_disabled",
            "SELECT",
            LifecycleState::Active,
        ),
        grant(
            "event_009",
            9,
            "grant_deleted",
            "table_orders",
            "TABLE",
            "user_revoked",
            "SELECT",
            LifecycleState::Deleted,
        ),
    ]
}

fn principal(
    event_id: &str,
    sequence: u64,
    principal_id: &str,
    name: &str,
    principal_kind: PrincipalKind,
    lifecycle_state: LifecycleState,
) -> MetastoreEvent {
    MetastoreEvent::new(
        event_id,
        sequence,
        MetastoreMutation::PrincipalUpserted(PrincipalRecord {
            principal_id: principal_id.to_string(),
            name: name.to_string(),
            principal_kind,
            owner: "metastore-admin".to_string(),
            lifecycle_state,
            updated_at_ms: sequence as i64,
            properties: BTreeMap::new(),
        }),
    )
}

// Test-event builder: each argument mirrors one field of the grant event
// contract; bundling them into a struct would obscure the call sites (#331).
#[allow(clippy::too_many_arguments)]
fn grant(
    event_id: &str,
    sequence: u64,
    grant_id: &str,
    object_id: &str,
    object_type: &str,
    principal_id: &str,
    privilege: &str,
    lifecycle_state: LifecycleState,
) -> MetastoreEvent {
    MetastoreEvent::new(
        event_id,
        sequence,
        MetastoreMutation::GrantUpserted(GrantRecord {
            grant_id: grant_id.to_string(),
            object_id: object_id.to_string(),
            object_type: object_type.to_string(),
            principal_id: principal_id.to_string(),
            privilege: privilege.to_string(),
            owner: "metastore-admin".to_string(),
            lifecycle_state,
            updated_at_ms: sequence as i64,
            properties: BTreeMap::new(),
            identity_cut: None,
        }),
    )
}

// The shared fixture events, then an active `user_bob`, then `extra`.
fn events_with_bob(extra: impl IntoIterator<Item = MetastoreEvent>) -> Vec<MetastoreEvent> {
    let mut events = events();
    events.push(principal(
        "event_010",
        10,
        "user_bob",
        "bob@example.com",
        PrincipalKind::User,
        LifecycleState::Active,
    ));
    events.extend(extra);
    events
}

fn principal_rows<'a>(
    compiled: &'a CompiledPermissionSet,
    principal_id: &str,
) -> Vec<&'a CompiledPermissionRow> {
    compiled
        .rows()
        .iter()
        .filter(|row| row.principal_id == principal_id)
        .collect()
}

fn decide(
    compiled: &CompiledPermissionSet,
    principal_id: &str,
    object_id: &str,
    object_type: &str,
    privilege: Privilege,
) -> DecisionOutcome {
    AuthzDecision::evaluate(
        &AuthzRequest::new(principal_id, object_id, object_type, privilege),
        compiled,
    )
    .outcome
}

/// Legacy-arm parity with `main` (ADR-045 P1 acceptance item 7).
///
/// `main_rows` is a reference copy of the compiler on `origin/main` (54ebafe6,
/// `crates/arco-catalog/src/authz/compiler.rs:219-337`, with `grants.rs:28-44`
/// and `privileges.rs:73-92`), which matched grants by object ID only. On any
/// input without a type collision the legacy compiler must produce exactly the
/// same rows, inheritance paths included, and the same decision for every
/// privilege `main` knew.
#[cfg(feature = "test-utils")]
mod legacy_parity {
    use super::*;
    use std::collections::BTreeMap as Map;

    use proptest::prelude::*;

    /// Privilege spellings the generator uses: canonical names, `main`'s
    /// space-separated aliases, lowercase forms, the two V2-only privileges
    /// (which `main` ignored) and an unknown name.
    const PRIVILEGE_NAMES: [&str; 20] = [
        "SELECT",
        "modify",
        "MANAGE",
        "USE_CATALOG",
        "USE SCHEMA",
        "use_schema",
        "CREATE_TABLE",
        "create table",
        "CREATE VOLUME",
        "CREATE_FUNCTION",
        "CREATE MODEL",
        "CREDENTIAL_MINT",
        "READ FILES",
        "write_files",
        "BROWSE",
        "CREATE_CATALOG",
        "create schema",
        "CREATE SCHEMA",
        "OWN",
        "USE  CATALOG",
    ];
    const PRINCIPALS: [&str; 5] = ["alice", "bob", "carol", "ext", "grp"];
    const GHOST_TYPES: [&str; 4] = ["TABLE", "SCHEMA", "CONNECTION", "MANAGED_ROOT"];
    const MAIN_REQUESTS: [Privilege; 13] = [
        Privilege::Select,
        Privilege::Modify,
        Privilege::Manage,
        Privilege::UseCatalog,
        Privilege::UseSchema,
        Privilege::CreateTable,
        Privilege::CreateVolume,
        Privilege::CreateFunction,
        Privilege::CreateModel,
        Privilege::CredentialMint,
        Privilege::ReadFiles,
        Privilege::WriteFiles,
        Privilege::Browse,
    ];

    /// The fixed hierarchy: unique IDs, typed-consistent parents.
    fn hierarchy(owners: &[usize]) -> Vec<SecurableObject> {
        let shape: [(&str, &str, Option<&str>); 11] = [
            ("ms", "METASTORE", None),
            ("c0", "CATALOG", Some("ms")),
            ("c1", "CATALOG", Some("ms")),
            ("s0", "SCHEMA", Some("c0")),
            ("s1", "SCHEMA", Some("c0")),
            ("s2", "SCHEMA", Some("c1")),
            ("t0", "TABLE", Some("s0")),
            ("t1", "TABLE", Some("s0")),
            ("t2", "TABLE", Some("s2")),
            ("loc", "EXTERNAL_LOCATION", None),
            ("root", "MANAGED_ROOT", None),
        ];
        shape
            .iter()
            .enumerate()
            .map(|(index, (id, object_type, parent))| {
                let owner = owners
                    .get(index)
                    .and_then(|owner| PRINCIPALS.get(*owner))
                    .copied()
                    .unwrap_or("");
                SecurableObject::new(*id, *object_type, *parent, owner)
            })
            .collect()
    }

    #[derive(Debug, Clone)]
    struct GrantSpec {
        target: usize,
        ghost_type: usize,
        privilege: usize,
        grantee: usize,
        active: bool,
        lowercase_type: bool,
        grant_option: Option<&'static str>,
    }

    fn grant_spec() -> impl Strategy<Value = GrantSpec> {
        (
            0..12usize,
            0..GHOST_TYPES.len(),
            0..PRIVILEGE_NAMES.len(),
            0..PRINCIPALS.len(),
            any::<bool>(),
            any::<bool>(),
            proptest::option::of(proptest::sample::select(vec![
                "true", "TRUE", "false", "yes",
            ])),
        )
            .prop_map(
                |(target, ghost_type, privilege, grantee, active, lowercase_type, grant_option)| {
                    GrantSpec {
                        target,
                        ghost_type,
                        privilege,
                        grantee,
                        active,
                        lowercase_type,
                        grant_option,
                    }
                },
            )
    }

    fn state(
        securables: &[SecurableObject],
        grants: &[GrantSpec],
        lifecycles: &[bool],
    ) -> MetastoreState {
        let mut state = MetastoreState::empty();
        for (index, id) in PRINCIPALS.iter().enumerate() {
            let kind = match *id {
                "ext" => PrincipalKind::ExternalSubject,
                "grp" => PrincipalKind::Group,
                _ => PrincipalKind::User,
            };
            let active = lifecycles.get(index).copied().unwrap_or(true);
            state.principals.insert(
                (*id).to_string(),
                PrincipalRecord {
                    principal_id: (*id).to_string(),
                    name: (*id).to_string(),
                    principal_kind: kind,
                    owner: "admin".to_string(),
                    lifecycle_state: if active {
                        LifecycleState::Active
                    } else {
                        LifecycleState::Disabled
                    },
                    updated_at_ms: 0,
                    properties: BTreeMap::new(),
                },
            );
        }
        for (index, spec) in grants.iter().enumerate() {
            let (object_id, object_type) = securables.get(spec.target).map_or_else(
                || {
                    (
                        "ghost".to_string(),
                        GHOST_TYPES
                            .get(spec.ghost_type)
                            .copied()
                            .unwrap_or("TABLE")
                            .to_string(),
                    )
                },
                |object| (object.object_id.clone(), object.object_type.clone()),
            );
            let object_type = if spec.lowercase_type {
                object_type.to_ascii_lowercase()
            } else {
                object_type
            };
            let mut properties = BTreeMap::new();
            if let Some(value) = spec.grant_option {
                properties.insert("grant_option".to_string(), value.to_string());
            }
            let grant_id = format!("grant_{index:03}");
            state.grants.insert(
                grant_id.clone(),
                GrantRecord {
                    grant_id,
                    object_id,
                    object_type,
                    principal_id: PRINCIPALS
                        .get(spec.grantee)
                        .copied()
                        .unwrap_or("alice")
                        .to_string(),
                    privilege: PRIVILEGE_NAMES
                        .get(spec.privilege)
                        .copied()
                        .unwrap_or("SELECT")
                        .to_string(),
                    owner: "admin".to_string(),
                    lifecycle_state: if spec.active {
                        LifecycleState::Active
                    } else {
                        LifecycleState::Deleted
                    },
                    updated_at_ms: 0,
                    properties,
                    identity_cut: None,
                },
            );
        }
        state
    }

    /// Every field of a compiled row except the group snapshot version, which
    /// both sides take from the same snapshot.
    type Row = (
        String,
        String,
        String,
        Privilege,
        String,
        Option<String>,
        String,
        String,
        String,
        bool,
    );

    fn row(row: &CompiledPermissionRow) -> Row {
        (
            row.principal_id.clone(),
            row.object_id.clone(),
            row.object_type.clone(),
            row.privilege,
            row.source.clone(),
            row.source_grant_id.clone(),
            row.source_principal_id.clone(),
            row.source_object_id.clone(),
            row.inheritance_path.clone(),
            row.grant_option,
        )
    }

    /// `main`'s `Privilege::from_str`, aliases included.
    fn main_parse(value: &str) -> Option<Privilege> {
        match value.to_ascii_uppercase().as_str() {
            "SELECT" => Some(Privilege::Select),
            "MODIFY" => Some(Privilege::Modify),
            "MANAGE" => Some(Privilege::Manage),
            "USE_CATALOG" | "USE CATALOG" => Some(Privilege::UseCatalog),
            "USE_SCHEMA" | "USE SCHEMA" => Some(Privilege::UseSchema),
            "CREATE_TABLE" | "CREATE TABLE" => Some(Privilege::CreateTable),
            "CREATE_VOLUME" | "CREATE VOLUME" => Some(Privilege::CreateVolume),
            "CREATE_FUNCTION" | "CREATE FUNCTION" => Some(Privilege::CreateFunction),
            "CREATE_MODEL" | "CREATE MODEL" => Some(Privilege::CreateModel),
            "CREDENTIAL_MINT" | "CREDENTIAL MINT" => Some(Privilege::CredentialMint),
            "READ_FILES" | "READ FILES" => Some(Privilege::ReadFiles),
            "WRITE_FILES" | "WRITE FILES" => Some(Privilege::WriteFiles),
            "BROWSE" => Some(Privilege::Browse),
            _ => None,
        }
    }

    fn main_active(state: &MetastoreState, principal_id: &str) -> bool {
        state.principals.get(principal_id).is_some_and(|principal| {
            principal.lifecycle_state == LifecycleState::Active
                && !matches!(principal.principal_kind, PrincipalKind::ExternalSubject)
        })
    }

    fn main_ancestors(object_id: &str, objects: &Map<String, SecurableObject>) -> Vec<String> {
        let mut ancestors = Vec::new();
        let mut current = objects
            .get(object_id)
            .and_then(|object| object.parent_object_id.clone());
        while let Some(parent_id) = current {
            ancestors.push(parent_id.clone());
            current = objects
                .get(&parent_id)
                .and_then(|object| object.parent_object_id.clone());
        }
        ancestors
    }

    /// `main`'s rows.
    fn main_rows(
        state: &MetastoreState,
        identity: &IdentitySnapshot,
        securables: &[SecurableObject],
    ) -> Vec<Row> {
        let objects = securables
            .iter()
            .map(|object| (object.object_id.clone(), object.clone()))
            .collect::<Map<_, _>>();
        let mut rows = Vec::new();
        for object in securables {
            if main_active(state, &object.owner_principal_id) {
                rows.push((
                    object.owner_principal_id.clone(),
                    object.object_id.clone(),
                    object.object_type.clone(),
                    Privilege::Manage,
                    "owner".to_string(),
                    None,
                    object.owner_principal_id.clone(),
                    object.object_id.clone(),
                    object.object_id.clone(),
                    true,
                ));
            }
        }
        for record in state.grants.values() {
            if record.lifecycle_state != LifecycleState::Active {
                continue;
            }
            let Some(privilege) = main_parse(&record.privilege) else {
                continue;
            };
            let grant_option = record
                .properties
                .get("grant_option")
                .is_some_and(|value| value.eq_ignore_ascii_case("true"));
            if !main_active(state, &record.principal_id) {
                continue;
            }
            for object in securables {
                let ancestors = main_ancestors(&object.object_id, &objects);
                if record.object_id != object.object_id && !ancestors.contains(&record.object_id) {
                    continue;
                }
                let mut path = vec![object.object_id.clone()];
                for ancestor in &ancestors {
                    path.push(ancestor.clone());
                    if *ancestor == record.object_id {
                        break;
                    }
                }
                path.reverse();
                for member in identity.effective_members(&record.principal_id) {
                    if !main_active(state, &member) {
                        continue;
                    }
                    rows.push((
                        member,
                        object.object_id.clone(),
                        object.object_type.clone(),
                        privilege,
                        "grant".to_string(),
                        Some(record.grant_id.clone()),
                        record.principal_id.clone(),
                        record.object_id.clone(),
                        path.join("/"),
                        grant_option,
                    ));
                }
            }
        }
        rows
    }

    fn main_decide(
        rows: &[Row],
        principal_id: &str,
        object_id: &str,
        object_type: &str,
        requested: Privilege,
    ) -> DecisionOutcome {
        let allowed = rows.iter().any(|row| {
            row.0 == principal_id
                && row.1 == object_id
                && row.2.eq_ignore_ascii_case(object_type)
                && (row.3 == Privilege::Manage || row.3 == requested)
        });
        if allowed {
            DecisionOutcome::Allow
        } else {
            DecisionOutcome::Deny
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn legacy_compiler_matches_main_on_collision_free_inputs(
            owners in proptest::collection::vec(0..=PRINCIPALS.len(), 11),
            lifecycles in proptest::collection::vec(any::<bool>(), PRINCIPALS.len()),
            grants in proptest::collection::vec(grant_spec(), 0..24),
        ) {
            let securables = hierarchy(&owners);
            let state = state(&securables, &grants, &lifecycles);
            let identity = IdentitySnapshot::new(
                "groups-parity",
                vec![GroupMembership::new("alice", "grp")],
            );
            let compiled = compile_permissions(PermissionCompileInput {
                metastore: &state,
                identity: &identity,
                securables: &securables,
                ledger_watermark: "event_parity",
            })
            .expect("collision-free hierarchy compiles");
            let expected = main_rows(&state, &identity, &securables);

            let mut actual_rows = compiled.rows().iter().map(row).collect::<Vec<_>>();
            let mut expected_rows = expected.clone();
            actual_rows.sort();
            expected_rows.sort();
            prop_assert_eq!(&actual_rows, &expected_rows);
            prop_assert!(compiled.rows().iter().all(|row| row.group_snapshot_version == "groups-parity"));

            for principal in PRINCIPALS {
                for object in &securables {
                    for privilege in MAIN_REQUESTS {
                        prop_assert_eq!(
                            decide(&compiled, principal, &object.object_id, &object.object_type, privilege),
                            main_decide(&expected, principal, &object.object_id, &object.object_type, privilege),
                            "{} {} {}", principal, object.object_id, privilege
                        );
                    }
                }
            }
        }
    }
}
