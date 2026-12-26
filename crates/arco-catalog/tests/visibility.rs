//! ADR-045 P1 coverage for the V2 model library: principal admission, the
//! chain rule, applicability, visibility and its decision table,
//! classification, creation requirements, the stale-deny re-read and the
//! release 1 decision modes.

// Advisory lint scope for test code (#331): fixture helpers outside `#[test]`
// functions fail a test by panicking, as the tests themselves do.
#![allow(clippy::expect_used, clippy::indexing_slicing)]

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arco_catalog::authz::access::{
    AdmissionFailure, ApprovedRoot, CatalogOperation, CredentialAccess, ManageVerb,
    PlacementEvidence, SourceEvidence, TablePlacement, UpdateField, managed_placement,
};
use arco_catalog::authz::compiler::{
    CompiledPermissionSet, GrantProvenance, PermissionCompileInput, SecurableObject,
    TypedIndexInput, TypedPermissionIndex, compile_permissions, compile_typed_index,
};
use arco_catalog::authz::decision::{
    AdmissionArm, AuthzDecision, AuthzRequest, Basis, ChainRule, ChainRuleError, DecisionOutcome,
    HeldVia, IdentityBinding, PrincipalDenial, RereadOutcome, admit_principal,
};
use arco_catalog::authz::enforce::{
    AccessRequest, AdmissionEvidence, AdmissionInputs, AllowVia, AuthorizationDecision,
    CatalogAuthorizer, CatalogCaller, DecisionMode, PermissionView, RecordKind, Verdict,
};
use arco_catalog::authz::privileges::{
    GrantChange, GrantRejection, Privilege, validate_grant_change,
};
use arco_catalog::authz::securable::{ChainElement, SecurableChain, SecurableRef, SecurableType};
use arco_catalog::authz::visibility::{
    FieldSet, RefusalStatus, ResolvedPath, VerbClass, Visibility,
};
use arco_catalog::error::CatalogError;
use arco_catalog::identity::memberships::IdentitySnapshot;
use arco_catalog::metastore::events::{
    GrantRecord, LifecycleState, ManagedRootRecord, PrincipalKind, PrincipalRecord,
};
use arco_catalog::metastore::replay::MetastoreState;
use arco_core::ControlPlaneScope;

const METASTORE: &str = "ms";

fn binding() -> IdentityBinding {
    IdentityBinding::new("https://issuer.example", "sub")
}

/// Principals, grants and provenance for one view.
#[derive(Clone)]
struct World {
    state: MetastoreState,
    grant_service: BTreeSet<String>,
    unbound: BTreeSet<String>,
    watermark: String,
    next_grant: usize,
}

impl World {
    fn new() -> Self {
        let mut world = Self {
            state: MetastoreState::empty(),
            grant_service: BTreeSet::new(),
            unbound: BTreeSet::new(),
            watermark: "event_001".to_string(),
            next_grant: 0,
        };
        for id in ["alice", "bob", "owner", "admin"] {
            world.principal(id, PrincipalKind::User, LifecycleState::Active);
        }
        world.principal("disabled", PrincipalKind::User, LifecycleState::Disabled);
        world.principal(
            "ext",
            PrincipalKind::ExternalSubject,
            LifecycleState::Active,
        );
        world.principal("grp", PrincipalKind::Group, LifecycleState::Active);
        world.principal(
            "svc",
            PrincipalKind::ServicePrincipal,
            LifecycleState::Active,
        );
        world
    }

    fn principal(&mut self, id: &str, kind: PrincipalKind, lifecycle_state: LifecycleState) {
        self.state.principals.insert(
            id.to_string(),
            PrincipalRecord {
                principal_id: id.to_string(),
                name: id.to_string(),
                principal_kind: kind,
                owner: "admin".to_string(),
                lifecycle_state,
                updated_at_ms: 0,
                properties: BTreeMap::new(),
            },
        );
    }

    fn row(
        mut self,
        principal: &str,
        object_type: &str,
        object_id: &str,
        privilege: &str,
        lifecycle_state: LifecycleState,
        provenance: GrantProvenance,
    ) -> Self {
        let grant_id = format!("grant_{:03}", self.next_grant);
        self.next_grant += 1;
        if provenance == GrantProvenance::GrantService {
            self.grant_service.insert(grant_id.clone());
        }
        self.state.grants.insert(
            grant_id.clone(),
            GrantRecord {
                grant_id,
                object_id: object_id.to_string(),
                object_type: object_type.to_string(),
                principal_id: principal.to_string(),
                privilege: privilege.to_string(),
                owner: "admin".to_string(),
                lifecycle_state,
                updated_at_ms: 0,
                properties: BTreeMap::new(),
                identity_cut: None,
            },
        );
        self
    }

    /// A legacy row naming a typed securable.
    fn grant(self, principal: &str, on: &SecurableRef, privilege: &str) -> Self {
        self.row(
            principal,
            on.securable_type().as_str(),
            on.id(),
            privilege,
            LifecycleState::Active,
            GrantProvenance::Legacy,
        )
    }

    /// A typed row written through the grant service.
    fn typed_grant(self, principal: &str, on: &SecurableRef, privilege: &str) -> Self {
        self.row(
            principal,
            on.securable_type().as_str(),
            on.id(),
            privilege,
            LifecycleState::Active,
            GrantProvenance::GrantService,
        )
    }

    fn set_lifecycle(mut self, principal: &str, lifecycle_state: LifecycleState) -> Self {
        if let Some(record) = self.state.principals.get_mut(principal) {
            record.lifecycle_state = lifecycle_state;
        }
        self
    }

    fn unbind(mut self, principal: &str) -> Self {
        self.unbound.insert(principal.to_string());
        self
    }

    fn at(mut self, watermark: &str) -> Self {
        self.watermark = watermark.to_string();
        self
    }

    fn index(&self) -> TypedPermissionIndex {
        let provenance = |record: &GrantRecord| {
            if self.grant_service.contains(&record.grant_id) {
                GrantProvenance::GrantService
            } else {
                GrantProvenance::Legacy
            }
        };
        let identity_binding =
            |record: &PrincipalRecord| (!self.unbound.contains(&record.principal_id)).then(binding);
        compile_typed_index(
            TypedIndexInput::new(&self.state, &self.watermark)
                .with_provenance(&provenance)
                .with_identity_binding(&identity_binding),
        )
    }

    /// The legacy compile over the flat securables of `chains`, as the
    /// production source builds it.
    fn legacy(&self, chains: &[&SecurableChain]) -> CompiledPermissionSet {
        let mut seen = BTreeSet::new();
        let securables = chains
            .iter()
            .flat_map(|chain| chain.elements())
            .filter(|element| seen.insert(element.securable().clone()))
            .map(|element| {
                SecurableObject::new(
                    element.securable().id(),
                    element.securable().securable_type().as_str(),
                    None,
                    element.owner_principal_id().unwrap_or_default(),
                )
            })
            .collect::<Vec<_>>();
        let identity = IdentitySnapshot::new(self.watermark.clone(), Vec::new());
        compile_permissions(PermissionCompileInput {
            metastore: &self.state,
            identity: &identity,
            securables: &securables,
            ledger_watermark: &self.watermark,
        })
        .expect("legacy compile")
    }

    fn view(&self, chains: &[&SecurableChain]) -> PermissionView {
        PermissionView::new(
            scope(),
            Arc::new(self.legacy(chains)),
            Arc::new(self.index()),
        )
        .expect("one cut")
    }
}

fn metastore_ref() -> SecurableRef {
    SecurableRef::metastore(METASTORE)
}
fn catalog_ref() -> SecurableRef {
    SecurableRef::catalog("cat")
}
fn schema_ref() -> SecurableRef {
    SecurableRef::schema("sch")
}
fn table_ref() -> SecurableRef {
    SecurableRef::table("tbl")
}

/// `ms` → `cat` → `sch` → `tbl`, with one owner slot per element.
fn chain(owners: [Option<&str>; 4]) -> SecurableChain {
    SecurableChain::from_elements(
        [metastore_ref(), catalog_ref(), schema_ref(), table_ref()]
            .into_iter()
            .zip(owners)
            .map(|(securable, owner)| ChainElement::new(securable, owner)),
    )
    .expect("typed chain")
}

fn table() -> SecurableChain {
    chain([None; 4])
}

fn level(chain: &SecurableChain, securable_type: SecurableType) -> SecurableChain {
    chain.prefix_through(securable_type).expect("level")
}

fn with_visibility<R>(
    world: &World,
    principal: &str,
    check: impl FnOnce(&Visibility<'_>) -> R,
) -> R {
    let index = world.index();
    let admitted = admit_principal(&index, principal, AdmissionArm::New, Some(&binding()))
        .expect("admitted principal");
    let rule = ChainRule::new(&index, &admitted, Basis::Full).expect("rule on the admitting view");
    let visibility = Visibility::new(rule);
    check(&visibility)
}

fn holds(world: &World, principal: &str, chain: &SecurableChain, privilege: Privilege) -> bool {
    with_visibility(world, principal, |visibility| {
        visibility.rule().holds(chain, privilege).is_some()
    })
}

fn scope() -> ControlPlaneScope {
    ControlPlaneScope::workspace_alias("acme", METASTORE).expect("scope")
}

fn caller(principal: &str) -> CatalogCaller {
    CatalogCaller::new(principal, scope(), Some(binding()))
}

fn enforce(world: &World, chains: &[&SecurableChain]) -> CatalogAuthorizer {
    CatalogAuthorizer::new(world.view(chains), DecisionMode::Enforce, false)
        .with_identity_configuration(binding())
}

fn decide(
    world: &World,
    principal: &str,
    operation: CatalogOperation,
    subject: &SecurableChain,
) -> AuthorizationDecision {
    decide_with(
        world,
        principal,
        operation,
        subject,
        AdmissionInputs::default(),
    )
}

fn decide_with(
    world: &World,
    principal: &str,
    operation: CatalogOperation,
    subject: &SecurableChain,
    admissions: AdmissionInputs,
) -> AuthorizationDecision {
    enforce(world, &[subject]).authorize(
        &caller(principal),
        &AccessRequest::new(
            operation,
            ResolvedPath::found(subject.clone()),
            "snapshot_1",
        )
        .with_admissions(admissions),
    )
}

/// An approved managed root, as the governance projection records it for
/// `scope`, configured as the managed root of `bound_to`.
fn approved_root_in(
    scope: &ControlPlaneScope,
    root_id: &str,
    url: &str,
    bound_to: &SecurableRef,
) -> ApprovedRoot {
    let record = ManagedRootRecord {
        root_id: root_id.to_string(),
        name: root_id.to_string(),
        workspace_id: scope.workspace_id().to_string(),
        url: url.to_string(),
        owner: "admin".to_string(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 0,
        properties: BTreeMap::new(),
    };
    ApprovedRoot::from_managed_root(&record, scope, bound_to, url).expect("approved root")
}

/// An approved managed root of the request scope.
fn approved_root(root_id: &str, url: &str, bound_to: &SecurableRef) -> ApprovedRoot {
    approved_root_in(&scope(), root_id, url, bound_to)
}

fn schema_chain() -> SecurableChain {
    level(&table(), SecurableType::Schema)
}

/// The placement the server derives for the pre-minted table `table_id` in
/// `sch`, from the roots configured on `sch` and `cat`.
fn derived_placement_for(table_id: &str) -> AdmissionInputs {
    AdmissionInputs {
        managed_placement: Some(
            managed_placement(
                &schema_chain(),
                Some(&approved_root(
                    "root_sch",
                    "s3://bucket/managed/sch",
                    &schema_ref(),
                )),
                Some(&approved_root(
                    "root_cat",
                    "s3://bucket/managed",
                    &catalog_ref(),
                )),
                table_id,
            )
            .expect("derived placement"),
        ),
        ..AdmissionInputs::default()
    }
}

/// The placement the server derives for the pre-minted table `t_new` in `sch`.
fn derived_placement() -> AdmissionInputs {
    derived_placement_for("t_new")
}

/// A server-managed create of the pre-minted table `t_new`.
fn managed_create() -> CatalogOperation {
    CatalogOperation::CreateTable {
        placement: TablePlacement::ServerManaged,
        table_id: Some("t_new".to_string()),
    }
}

fn refusal_reason(decision: &AuthorizationDecision) -> Option<String> {
    match decision.verdict() {
        Verdict::Refuse(refusal) => Some(refusal.internal_reason().to_string()),
        _ => None,
    }
}

fn status(decision: &AuthorizationDecision) -> Option<RefusalStatus> {
    match decision.verdict() {
        Verdict::Refuse(refusal) => Some(refusal.status()),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Principal admission
// ---------------------------------------------------------------------------

#[test]
fn principal_admission_requires_an_active_eligible_bound_principal() {
    let world = World::new().unbind("bob");
    let index = world.index();
    let new = |principal: &str, configured: Option<&IdentityBinding>| {
        admit_principal(&index, principal, AdmissionArm::New, configured).map(|_| ())
    };
    assert_eq!(new("alice", Some(&binding())), Ok(()));
    assert_eq!(new("svc", Some(&binding())), Ok(()));
    assert_eq!(
        new("nobody", Some(&binding())),
        Err(PrincipalDenial::Unknown)
    );
    assert_eq!(
        new("disabled", Some(&binding())),
        Err(PrincipalDenial::NotActive)
    );
    assert_eq!(
        new("ext", Some(&binding())),
        Err(PrincipalDenial::KindNotEligible)
    );
    assert_eq!(
        new("grp", Some(&binding())),
        Err(PrincipalDenial::KindNotEligible)
    );
    assert_eq!(
        new("bob", Some(&binding())),
        Err(PrincipalDenial::IdentityUnbound)
    );
    let rotated = IdentityBinding::new("https://other.example", "sub");
    assert_eq!(
        new("alice", Some(&rotated)),
        Err(PrincipalDenial::IdentityBindingMismatch)
    );
    assert_eq!(
        new("alice", None),
        Err(PrincipalDenial::IdentityBindingMismatch)
    );
    assert_eq!(
        PrincipalDenial::IdentityBindingMismatch.code(),
        "principal_identity_binding_mismatch"
    );

    // The legacy arm admits as today: no binding, groups allowed, external
    // subjects excluded.
    let legacy = |principal: &str| {
        admit_principal(&index, principal, AdmissionArm::Legacy, None).map(|_| ())
    };
    assert_eq!(legacy("bob"), Ok(()));
    assert_eq!(legacy("grp"), Ok(()));
    assert_eq!(legacy("ext"), Err(PrincipalDenial::KindNotEligible));
    assert_eq!(legacy("disabled"), Err(PrincipalDenial::NotActive));
}

// ---------------------------------------------------------------------------
// Item 1: the typed-collision fix on the new arm
// ---------------------------------------------------------------------------

#[test]
fn grants_naming_another_securable_type_never_apply_on_the_new_arm() {
    let table = table();
    let world = World::new()
        .grant(
            "alice",
            &SecurableRef::new(SecurableType::ExternalLocation, "cat"),
            "MANAGE",
        )
        .grant(
            "alice",
            &SecurableRef::new(SecurableType::ManagedRoot, "sch"),
            "USE_SCHEMA",
        )
        .row(
            "alice",
            "CONNECTION",
            "tbl",
            "SELECT",
            LifecycleState::Active,
            GrantProvenance::Legacy,
        )
        .row(
            "bob",
            "catalog",
            "cat",
            "USE_CATALOG",
            LifecycleState::Active,
            GrantProvenance::Legacy,
        );
    for privilege in Privilege::ALL {
        for prefix in table.prefixes() {
            assert!(
                !holds(&world, "alice", &prefix, privilege),
                "{privilege} {prefix:?}"
            );
        }
    }
    // Lowercase types still name the securable.
    assert!(holds(
        &world,
        "bob",
        &level(&table, SecurableType::Catalog),
        Privilege::UseCatalog
    ));
}

// ---------------------------------------------------------------------------
// Item 2: V2 implies, ownership and creation
// ---------------------------------------------------------------------------

#[test]
fn management_never_yields_creation_data_or_storage_on_a_descendant() {
    let table = table();
    for on in [metastore_ref(), catalog_ref(), schema_ref()] {
        let world = World::new().grant("admin", &on, "MANAGE");
        let below = |securable_type| level(&table, securable_type);
        assert!(holds(&world, "admin", &table, Privilege::Manage), "{on}");
        assert!(holds(&world, "admin", &table, Privilege::Browse), "{on}");
        for privilege in [Privilege::Select, Privilege::Modify] {
            assert!(
                !holds(&world, "admin", &table, privilege),
                "{on} {privilege}"
            );
        }
        assert!(!holds(
            &world,
            "admin",
            &below(SecurableType::Schema),
            Privilege::CreateTable
        ));
        assert!(!holds(
            &world,
            "admin",
            &below(SecurableType::Catalog),
            Privilege::CreateSchema
        ));
        assert!(!holds(
            &world,
            "admin",
            &below(SecurableType::Metastore),
            Privilege::CreateCatalog
        ));
        for operation in [CatalogOperation::LoadTable, CatalogOperation::CommitTable] {
            let decision = decide(
                &world.clone().grant("admin", &catalog_ref(), "USE_CATALOG"),
                "admin",
                operation,
                &table,
            );
            assert!(!decision.is_allowed(), "{on}");
        }
    }

    // Storage securables: MANAGE and ownership never satisfy storage privileges.
    let location = SecurableChain::root(ChainElement::new(
        SecurableRef::new(SecurableType::ExternalLocation, "loc"),
        Some("owner"),
    ))
    .expect("storage chain");
    let world = World::new().grant("alice", location.target_ref(), "MANAGE");
    for principal in ["alice", "owner"] {
        assert!(
            holds(&world, principal, &location, Privilege::Manage),
            "{principal}"
        );
        for privilege in [
            Privilege::ReadFiles,
            Privilege::WriteFiles,
            Privilege::CredentialMint,
        ] {
            assert!(
                !holds(&world, principal, &location, privilege),
                "{principal} {privilege}"
            );
        }
    }
    // A storage privilege granted directly is unchanged.
    let world = world.grant("bob", location.target_ref(), "READ_FILES");
    assert!(holds(&world, "bob", &location, Privilege::ReadFiles));
}

#[test]
fn an_owner_holds_everything_on_its_own_object_and_only_management_below() {
    let world = World::new();
    let owned_table = chain([None, None, None, Some("owner")]);
    for privilege in [
        Privilege::Select,
        Privilege::Modify,
        Privilege::Manage,
        Privilege::Browse,
    ] {
        assert!(
            holds(&world, "owner", &owned_table, privilege),
            "{privilege}"
        );
    }
    let owned_catalog = chain([None, Some("owner"), None, None]);
    let catalog = level(&owned_catalog, SecurableType::Catalog);
    for privilege in [
        Privilege::UseCatalog,
        Privilege::CreateSchema,
        Privilege::Manage,
    ] {
        assert!(holds(&world, "owner", &catalog, privilege), "{privilege}");
    }
    let owned_schema = level(
        &chain([None, None, Some("owner"), None]),
        SecurableType::Schema,
    );
    for privilege in [Privilege::UseSchema, Privilege::CreateTable] {
        assert!(
            holds(&world, "owner", &owned_schema, privilege),
            "{privilege}"
        );
    }
    let owned_metastore = level(
        &chain([Some("owner"), None, None, None]),
        SecurableType::Metastore,
    );
    assert!(holds(
        &world,
        "owner",
        &owned_metastore,
        Privilege::CreateCatalog
    ));

    // Container ownership is management only.
    let schema = level(&owned_catalog, SecurableType::Schema);
    assert_eq!(
        with_visibility(&world, "owner", |visibility| visibility
            .rule()
            .holds(&schema, Privilege::UseSchema)),
        Some(HeldVia::ContainerOwnership { on: catalog_ref() })
    );
    assert!(!holds(&world, "owner", &schema, Privilege::CreateTable));
    assert!(!holds(&world, "owner", &owned_catalog, Privilege::Select));
    // Ownership confers nothing to a principal that is not admitted.
    let disabled = World::new();
    let index = disabled.index();
    assert!(admit_principal(&index, "disabled", AdmissionArm::New, Some(&binding())).is_err());
}

#[test]
fn an_inherited_manage_holder_cannot_create() {
    let table = table();
    let schema = level(&table, SecurableType::Schema);
    let catalog = level(&table, SecurableType::Catalog);
    let metastore = level(&table, SecurableType::Metastore);
    let managed = managed_create();
    let metastore_admin = World::new().grant("admin", &metastore_ref(), "MANAGE");
    let catalog_admin = World::new().grant("admin", &catalog_ref(), "MANAGE");
    let catalog_owner = World::new();
    let owned = chain([None, Some("admin"), None, None]);
    let cases = [
        (
            &metastore_admin,
            CatalogOperation::CreateCatalog {
                custom_storage_root: false,
            },
            &metastore,
        ),
        (
            &metastore_admin,
            CatalogOperation::CreateSchema {
                custom_storage_root: false,
            },
            &catalog,
        ),
        (&metastore_admin, managed.clone(), &schema),
        (
            &catalog_admin,
            CatalogOperation::CreateSchema {
                custom_storage_root: false,
            },
            &catalog,
        ),
        (&catalog_admin, managed.clone(), &schema),
        (
            &catalog_owner,
            managed,
            &level(&owned, SecurableType::Schema),
        ),
    ];
    for (world, operation, subject) in cases {
        let decision = decide(world, "admin", operation.clone(), subject);
        assert_eq!(
            status(&decision),
            Some(RefusalStatus::Forbidden),
            "{operation:?}"
        );
        let Verdict::Refuse(refusal) = decision.verdict() else {
            panic!("refused");
        };
        assert!(
            refusal.internal_reason().starts_with("requires_CREATE_"),
            "{refusal:?}"
        );
    }
    // The management side still works for the same holders.
    assert!(
        decide(
            &catalog_admin,
            "admin",
            CatalogOperation::ManageCatalog(ManageVerb::Drop),
            &catalog
        )
        .is_allowed()
    );
    assert!(
        decide(
            &metastore_admin,
            "admin",
            CatalogOperation::DropTable,
            &table
        )
        .is_allowed()
    );
}

#[test]
fn the_exact_creation_privilege_with_usage_can_create() {
    let table = table();
    let catalog = level(&table, SecurableType::Catalog);
    let metastore = level(&table, SecurableType::Metastore);

    let creator = World::new().grant("alice", &metastore_ref(), "CREATE_CATALOG");
    assert!(
        decide(
            &creator,
            "alice",
            CatalogOperation::CreateCatalog {
                custom_storage_root: false
            },
            &metastore
        )
        .is_allowed()
    );
    // A custom storage root also needs metastore MANAGE.
    assert!(
        !decide(
            &creator,
            "alice",
            CatalogOperation::CreateCatalog {
                custom_storage_root: true
            },
            &metastore
        )
        .is_allowed()
    );

    let schema_creator = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &catalog_ref(), "CREATE_SCHEMA");
    assert!(
        decide(
            &schema_creator,
            "alice",
            CatalogOperation::CreateSchema {
                custom_storage_root: false
            },
            &catalog
        )
        .is_allowed()
    );
    let without_usage = World::new().grant("alice", &catalog_ref(), "CREATE_SCHEMA");
    assert!(
        !decide(
            &without_usage,
            "alice",
            CatalogOperation::CreateSchema {
                custom_storage_root: false
            },
            &catalog
        )
        .is_allowed()
    );
}

#[test]
fn the_exact_create_table_privilege_with_usage_can_create() {
    let schema = level(&table(), SecurableType::Schema);
    let managed = managed_create();
    let table_creator = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &schema_ref(), "CREATE_TABLE");
    assert!(
        decide_with(
            &table_creator,
            "alice",
            managed.clone(),
            &schema,
            derived_placement()
        )
        .is_allowed()
    );
    // CREATE_TABLE granted on the catalog covers every schema in it.
    let catalog_wide = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &catalog_ref(), "USE_SCHEMA")
        .grant("alice", &catalog_ref(), "CREATE_TABLE");
    assert!(
        decide_with(
            &catalog_wide,
            "alice",
            managed.clone(),
            &schema,
            derived_placement()
        )
        .is_allowed()
    );
    let no_schema_usage = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "CREATE_TABLE");
    assert!(
        !decide_with(
            &no_schema_usage,
            "alice",
            managed,
            &schema,
            derived_placement()
        )
        .is_allowed()
    );
    // A client-supplied location also needs metastore MANAGE and placement.
    let client = CatalogOperation::CreateTable {
        placement: TablePlacement::ClientLocation,
        table_id: Some("t_new".to_string()),
    };
    assert!(!decide(&table_creator, "alice", client, &schema).is_allowed());
}

#[test]
fn an_admin_creates_in_another_owners_catalog_only_through_a_self_grant() {
    let owned = chain([None, Some("alice"), None, None]);
    let catalog = level(&owned, SecurableType::Catalog);
    let create = CatalogOperation::CreateSchema {
        custom_storage_root: false,
    };
    let admin = World::new().grant("admin", &metastore_ref(), "MANAGE");
    assert!(!decide(&admin, "admin", create.clone(), &catalog).is_allowed());
    let self_granted = admin.typed_grant("admin", &catalog_ref(), "CREATE_SCHEMA");
    assert!(decide(&self_granted, "admin", create, &catalog).is_allowed());
}

// ---------------------------------------------------------------------------
// Item 3: applicability
// ---------------------------------------------------------------------------

#[test]
fn applicability_matches_the_adr_table() {
    use SecurableType as T;
    let storage = [T::ExternalLocation, T::ManagedRoot, T::StorageCredential];
    let expected: [(Privilege, &[SecurableType]); 9] = [
        (
            Privilege::Manage,
            &[T::Metastore, T::Catalog, T::Schema, T::Table],
        ),
        (Privilege::Browse, &[T::Metastore, T::Catalog]),
        (Privilege::UseCatalog, &[T::Catalog]),
        (Privilege::UseSchema, &[T::Catalog, T::Schema]),
        (Privilege::CreateCatalog, &[T::Metastore]),
        (Privilege::CreateSchema, &[T::Catalog]),
        (Privilege::CreateTable, &[T::Catalog, T::Schema]),
        (
            Privilege::Select,
            &[T::Metastore, T::Catalog, T::Schema, T::Table],
        ),
        (Privilege::Modify, &[T::Catalog, T::Schema, T::Table]),
    ];
    for (privilege, grantable) in expected {
        for securable_type in SecurableType::ALL {
            let applicable = grantable.contains(&securable_type)
                || (privilege == Privilege::Manage && storage.contains(&securable_type));
            assert_eq!(
                privilege.grantable_on(securable_type),
                applicable,
                "{privilege} {securable_type}"
            );
            let validated = validate_grant_change(
                GrantChange::Add,
                privilege.as_str(),
                securable_type.as_str(),
            );
            assert_eq!(
                validated.is_ok(),
                applicable,
                "{privilege} {securable_type}"
            );
        }
    }
    for privilege in [
        Privilege::ReadFiles,
        Privilege::WriteFiles,
        Privilege::CredentialMint,
    ] {
        for securable_type in SecurableType::ALL {
            assert_eq!(
                privilege.grantable_on(securable_type),
                storage.contains(&securable_type)
            );
        }
    }
}

#[test]
fn new_browse_grants_on_schemas_or_tables_are_rejected_but_existing_rows_are_removable() {
    for securable_type in ["SCHEMA", "TABLE", "table"] {
        let added = validate_grant_change(GrantChange::Add, "BROWSE", securable_type);
        assert_eq!(added, Err(GrantRejection::PrivilegeNotApplicable));
        assert_eq!(
            added.map_err(GrantRejection::code),
            Err("privilege_not_applicable")
        );
        assert_eq!(
            validate_grant_change(GrantChange::Remove, "BROWSE", securable_type),
            Ok(())
        );
    }
    assert_eq!(
        validate_grant_change(GrantChange::Add, "BROWSE", "CATALOG"),
        Ok(())
    );
    assert_eq!(
        validate_grant_change(GrantChange::Add, "BROWSE", "CONNECTION"),
        Err(GrantRejection::PrivilegeNotApplicable)
    );
    for unmodeled in [
        "CREATE_VOLUME",
        "CREATE_FUNCTION",
        "CREATE_MODEL",
        "OWN",
        "",
    ] {
        assert_eq!(
            validate_grant_change(GrantChange::Add, unmodeled, "SCHEMA")
                .map_err(GrantRejection::code),
            Err("privilege_not_modeled")
        );
        assert_eq!(
            validate_grant_change(GrantChange::Remove, unmodeled, "SCHEMA"),
            Ok(())
        );
    }
}

#[test]
fn existing_inapplicable_browse_rows_confer_nothing_on_the_new_arm_but_stay_on_the_legacy_arm() {
    let table = table();
    let world =
        World::new()
            .grant("alice", &schema_ref(), "BROWSE")
            .grant("alice", &table_ref(), "BROWSE");
    with_visibility(&world, "alice", |visibility| {
        for prefix in table.prefixes().skip(1) {
            assert!(!visibility.visible(&prefix), "{prefix:?}");
        }
    });
    let legacy = world.legacy(&[&table]);
    for (object_id, object_type) in [("sch", "SCHEMA"), ("tbl", "TABLE")] {
        let decision = AuthzDecision::evaluate(
            &AuthzRequest::new("alice", object_id, object_type, Privilege::Browse),
            &legacy,
        );
        assert_eq!(decision.outcome, DecisionOutcome::Allow, "{object_type}");
    }
}

// ---------------------------------------------------------------------------
// ADR-045 section 10.2 decision table
// ---------------------------------------------------------------------------

#[test]
fn field_classes_follow_the_decision_table() {
    let table = table();
    let schema = level(&table, SecurableType::Schema);
    let usage = |world: World| {
        world.grant("alice", &catalog_ref(), "USE_CATALOG").grant(
            "alice",
            &schema_ref(),
            "USE_SCHEMA",
        )
    };
    let rows: [(&str, World, SecurableChain, FieldSet); 7] = [
        (
            "catalog BROWSE",
            World::new().grant("alice", &catalog_ref(), "BROWSE"),
            table.clone(),
            FieldSet::DESCRIPTIVE,
        ),
        (
            "metastore BROWSE",
            World::new().grant("alice", &metastore_ref(), "BROWSE"),
            table.clone(),
            FieldSet::DESCRIPTIVE,
        ),
        (
            "gates + SELECT",
            usage(World::new()).grant("alice", &table_ref(), "SELECT"),
            table.clone(),
            FieldSet::ALL,
        ),
        (
            "gates + MODIFY",
            usage(World::new()).grant("alice", &schema_ref(), "MODIFY"),
            table.clone(),
            FieldSet::ALL,
        ),
        (
            "gates + MANAGE",
            usage(World::new()).grant("alice", &table_ref(), "MANAGE"),
            table.clone(),
            FieldSet::DESCRIPTIVE,
        ),
        (
            "SELECT without USE_SCHEMA",
            World::new()
                .grant("alice", &catalog_ref(), "USE_CATALOG")
                .grant("alice", &table_ref(), "SELECT"),
            table,
            FieldSet::NONE,
        ),
        (
            "table ownership without gates",
            World::new(),
            chain([None, None, None, Some("alice")]),
            FieldSet::NONE,
        ),
    ];
    for (name, world, subject, fields) in rows {
        with_visibility(&world, "alice", |visibility| {
            assert_eq!(visibility.fields(&subject), fields, "{name}");
            let listed = visibility
                .list(&level(&subject, SecurableType::Schema), [&subject])
                .is_ok_and(|children| children.len() == 1);
            assert_eq!(listed, fields != FieldSet::NONE, "{name}");
            assert_eq!(
                visibility.discoverable(&subject, true),
                fields != FieldSet::NONE,
                "{name}"
            );
            assert!(!visibility.discoverable(&subject, false), "{name}");
        });
    }
    // Container ownership with gates: identity and descriptive.
    let owned = chain([None, None, Some("alice"), None]);
    let world = World::new().grant("alice", &catalog_ref(), "USE_CATALOG");
    with_visibility(&world, "alice", |visibility| {
        assert_eq!(visibility.fields(&owned), FieldSet::DESCRIPTIVE);
        assert!(visibility.visible(&level(&owned, SecurableType::Schema)));
        assert!(
            !visibility.visible(&schema),
            "ownership of another schema does not help"
        );
    });
}

// ---------------------------------------------------------------------------
// Item 4: ancestor closure, and list equals get
// ---------------------------------------------------------------------------

fn assert_closed_and_list_equals_get(visibility: &Visibility<'_>, chains: &[SecurableChain]) {
    for chain in chains {
        if visibility.visible(chain) {
            for prefix in chain.prefixes() {
                assert!(
                    visibility.visible(&prefix),
                    "{chain:?} visible but {prefix:?} not"
                );
            }
        }
        let point = visibility
            .classify(&ResolvedPath::found(chain.clone()), VerbClass::Read)
            .is_ok();
        assert_eq!(point, visibility.visible(chain), "{chain:?}");
        let Some(parent) = chain.parent() else {
            continue;
        };
        let siblings = chains
            .iter()
            .filter(|candidate| candidate.parent_ref() == Some(parent.target_ref()))
            .collect::<Vec<_>>();
        match visibility.list(&parent, siblings.iter().copied()) {
            Ok(listed) => {
                assert!(visibility.visible(&parent));
                for sibling in &siblings {
                    let gettable = visibility
                        .classify(&ResolvedPath::found((*sibling).clone()), VerbClass::Read)
                        .is_ok();
                    assert_eq!(listed.contains(sibling), gettable, "{sibling:?}");
                }
            }
            Err(refusal) => {
                // A listing of a hidden parent is refused exactly as a point
                // read of the parent is.
                assert!(!visibility.visible(&parent));
                let point = visibility
                    .classify(&ResolvedPath::found(parent.clone()), VerbClass::Read)
                    .expect_err("hidden parent");
                assert_eq!(refusal, point);
            }
        }
    }
}

/// Every chain of a small tree: two catalogs, three schemas, four tables.
fn tree(owners: &[Option<&str>]) -> Vec<SecurableChain> {
    let owner = |index: usize| owners.get(index).copied().flatten();
    let root = SecurableChain::metastore(METASTORE, owner(0));
    let mut chains = vec![root.clone()];
    let mut slot = 1;
    for (catalog, schemas) in [
        ("c0", &[("s00", 2usize), ("s01", 1)][..]),
        ("c1", &[("s10", 1)][..]),
    ] {
        let catalog = root
            .child(ChainElement::new(
                SecurableRef::catalog(catalog),
                owner(slot),
            ))
            .expect("catalog");
        slot += 1;
        chains.push(catalog.clone());
        for (schema, tables) in schemas {
            let schema = catalog
                .child(ChainElement::new(
                    SecurableRef::schema(*schema),
                    owner(slot),
                ))
                .expect("schema");
            slot += 1;
            chains.push(schema.clone());
            for table in 0..*tables {
                let id = format!("{}_t{table}", schema.target_ref().id());
                chains.push(
                    schema
                        .child(ChainElement::new(SecurableRef::table(id), owner(slot)))
                        .expect("table"),
                );
                slot += 1;
            }
        }
    }
    chains
}

#[test]
fn visibility_is_ancestor_closed_and_listing_equals_point_reads_on_fixed_cases() {
    let chains = tree(&[]);
    let cases = [
        World::new(),
        World::new().grant("alice", &SecurableRef::catalog("c0"), "BROWSE"),
        World::new().grant("alice", &SecurableRef::schema("s00"), "MANAGE"),
        World::new()
            .grant("alice", &SecurableRef::catalog("c0"), "USE_CATALOG")
            .grant("alice", &SecurableRef::table("s00_t1"), "SELECT"),
        World::new()
            .grant("alice", &SecurableRef::catalog("c0"), "USE_CATALOG")
            .grant("alice", &SecurableRef::schema("s00"), "USE_SCHEMA")
            .grant("alice", &SecurableRef::table("s00_t1"), "SELECT"),
    ];
    for world in &cases {
        with_visibility(world, "alice", |visibility| {
            assert_closed_and_list_equals_get(visibility, &chains);
        });
    }
}

#[cfg(feature = "test-utils")]
mod closure_property {
    use super::*;
    use proptest::prelude::*;

    const PRIVILEGES: [&str; 9] = [
        "SELECT",
        "MODIFY",
        "MANAGE",
        "USE_CATALOG",
        "USE_SCHEMA",
        "CREATE_TABLE",
        "CREATE_SCHEMA",
        "CREATE_CATALOG",
        "BROWSE",
    ];

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        #[test]
        fn visibility_is_ancestor_closed_and_listing_equals_point_reads(
            owners in proptest::collection::vec(proptest::option::of(0..3usize), 11),
            grants in proptest::collection::vec((0..11usize, 0..PRIVILEGES.len()), 0..10),
        ) {
            let principals = ["alice", "bob", "owner"];
            let owners = owners
                .iter()
                .map(|owner| owner.and_then(|index| principals.get(index).copied()))
                .collect::<Vec<_>>();
            let chains = tree(&owners);
            let mut world = World::new();
            for (target, privilege) in grants {
                let on = chains[target % chains.len()].target_ref().clone();
                world = world.grant("alice", &on, PRIVILEGES[privilege]);
            }
            with_visibility(&world, "alice", |visibility| {
                assert_closed_and_list_equals_get(visibility, &chains);
                for chain in &chains {
                    // Storage fields imply visibility; inapplicable BROWSE rows
                    // never change visibility.
                    if visibility.fields(chain).storage {
                        prop_assert!(visibility.visible(chain));
                    }
                }
                Ok(())
            })?;
            let mut with_inert = world.clone();
            for chain in &chains {
                if matches!(chain.target_type(), SecurableType::Schema | SecurableType::Table) {
                    with_inert = with_inert.grant("alice", chain.target_ref(), "BROWSE");
                }
            }
            let before = with_visibility(&world, "alice", |visibility| {
                chains.iter().map(|chain| visibility.visible(chain)).collect::<Vec<_>>()
            });
            let after = with_visibility(&with_inert, "alice", |visibility| {
                chains.iter().map(|chain| visibility.visible(chain)).collect::<Vec<_>>()
            });
            prop_assert_eq!(before, after);
        }
    }
}

// ---------------------------------------------------------------------------
// Item 5: classification
// ---------------------------------------------------------------------------

#[test]
fn reads_get_a_uniform_404_and_mutations_a_uniform_403() {
    let table = table();
    let schema = level(&table, SecurableType::Schema);
    let metastore = level(&table, SecurableType::Metastore);
    let paths = [
        ResolvedPath::found(table),
        ResolvedPath::missing_child(schema.clone(), SecurableType::Table).expect("path"),
        ResolvedPath::found(schema),
        ResolvedPath::missing_child(metastore, SecurableType::Catalog).expect("path"),
    ];
    // Alice has a hidden SELECT (no usage), so nothing below the metastore is visible.
    let world = World::new().grant("alice", &table_ref(), "SELECT");
    for (verb, expected) in [
        (VerbClass::Read, RefusalStatus::NotFound),
        (VerbClass::Mutation, RefusalStatus::Forbidden),
    ] {
        let responses = with_visibility(&world, "alice", |visibility| {
            paths
                .iter()
                .map(|path| {
                    let refusal = visibility.classify(path, verb).expect_err("refused");
                    (refusal.status(), refusal.public_reason())
                })
                .collect::<BTreeSet<_>>()
        });
        assert_eq!(responses.len(), 1, "{verb:?}: {responses:?}");
        let (status, public) = responses.into_iter().next().expect("one response");
        assert_eq!(status, expected);
        assert_eq!(public, expected.public_reason());
    }
}

#[test]
fn authorizer_refusals_are_uniform_and_carry_only_a_generic_public_reason() {
    let table = table();
    let schema = level(&table, SecurableType::Schema);
    // The schema is visible and the table is hidden.
    let world = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA");
    let authorizer = enforce(&world, &[&table]);
    let hidden = ResolvedPath::found(table);
    let missing = ResolvedPath::missing_child(schema, SecurableType::Table).expect("path");
    for (operation, expected) in [
        (CatalogOperation::LoadTable, RefusalStatus::NotFound),
        (CatalogOperation::GetDescriptive, RefusalStatus::NotFound),
        (
            CatalogOperation::MintCredentials {
                access: CredentialAccess::Read,
            },
            RefusalStatus::NotFound,
        ),
        (CatalogOperation::CommitTable, RefusalStatus::Forbidden),
        (CatalogOperation::DropTable, RefusalStatus::Forbidden),
        (
            CatalogOperation::MintCredentials {
                access: CredentialAccess::Write,
            },
            RefusalStatus::Forbidden,
        ),
    ] {
        let mut publics = BTreeSet::new();
        let mut internals = BTreeSet::new();
        for path in [&hidden, &missing] {
            let decision = authorizer.authorize(
                &caller("alice"),
                &AccessRequest::new(operation.clone(), path.clone(), "snapshot_1"),
            );
            let Verdict::Refuse(refusal) = decision.verdict() else {
                panic!("{operation:?} must be refused");
            };
            assert_eq!(refusal.status(), expected, "{operation:?}");
            publics.insert((refusal.status(), refusal.public_reason()));
            internals.insert(refusal.internal_reason().to_string());
            let public = refusal.public_reason();
            for secret in ["tbl", "sch", "cat", "alice", refusal.internal_reason()] {
                assert!(!public.message.contains(secret) && !public.code.contains(secret));
            }
            assert_eq!(decision.records()[0].kind, RecordKind::Deny);
            assert_eq!(
                decision.records()[0].internal_reason,
                refusal.internal_reason()
            );
        }
        assert_eq!(publics.len(), 1, "{operation:?}: missing and hidden differ");
        assert_eq!(internals.len(), 2, "audit still tells them apart");
    }
}

#[test]
fn learnable_parents_disclose_existence_only_to_callers_who_could_create() {
    let table = table();
    let schema = level(&table, SecurableType::Schema);
    let missing = ResolvedPath::missing_child(schema, SecurableType::Table).expect("path");
    let creator = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &schema_ref(), "CREATE_TABLE");
    with_visibility(&creator, "alice", |visibility| {
        // The hidden table exists: 403 even for a read.
        let hidden = visibility
            .classify(&ResolvedPath::found(table.clone()), VerbClass::Read)
            .expect_err("hidden");
        assert_eq!(hidden.status(), RefusalStatus::Forbidden);
        // A missing table: 404 even for a mutation.
        let absent = visibility
            .classify(&missing, VerbClass::Mutation)
            .expect_err("missing");
        assert_eq!(absent.status(), RefusalStatus::NotFound);
    });
    // Every child visible: schema-wide SELECT with gates.
    let reader = World::new()
        .grant("bob", &catalog_ref(), "USE_CATALOG")
        .grant("bob", &schema_ref(), "USE_SCHEMA")
        .grant("bob", &schema_ref(), "SELECT");
    with_visibility(&reader, "bob", |visibility| {
        assert!(visibility.learn(&level(&table, SecurableType::Schema), SecurableType::Table));
        let absent = visibility
            .classify(&missing, VerbClass::Mutation)
            .expect_err("missing");
        assert_eq!(absent.status(), RefusalStatus::NotFound);
    });
}

// ---------------------------------------------------------------------------
// Item 6: the stale-deny re-read
// ---------------------------------------------------------------------------

fn load_table_request<'a>(table: &SecurableChain) -> AccessRequest<'a> {
    AccessRequest::new(
        CatalogOperation::LoadTable,
        ResolvedPath::found(table.clone()),
        "snapshot_1",
    )
}

fn reader(world: World) -> World {
    world
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &table_ref(), "SELECT")
}

async fn reread(
    first: &World,
    latest: &World,
    request: &AccessRequest<'_>,
    table: &SecurableChain,
) -> (AuthorizationDecision, RereadOutcome) {
    let latest = latest.view(&[table]);
    enforce(first, &[table])
        .authorize_with_reread(&caller("alice"), request, || async move { Ok(latest) })
        .await
}

#[tokio::test]
async fn stale_deny_reread_reruns_admission_visibility_and_every_requirement() {
    let table = table();
    let request = load_table_request(&table);
    let latest = reader(World::new()).at("event_002");
    let first_views = [
        (
            "principal admission",
            reader(World::new()).set_lifecycle("alice", LifecycleState::Disabled),
        ),
        (
            "visibility",
            World::new().grant("alice", &table_ref(), "SELECT"),
        ),
        (
            "requirement",
            World::new()
                .grant("alice", &catalog_ref(), "USE_CATALOG")
                .grant("alice", &schema_ref(), "USE_SCHEMA")
                .grant("alice", &table_ref(), "MANAGE"),
        ),
    ];
    for (name, first) in first_views {
        assert!(
            !enforce(&first, &[&table])
                .authorize(&caller("alice"), &request)
                .is_allowed(),
            "{name}"
        );
        let (decision, outcome) = reread(&first, &latest, &request, &table).await;
        assert_eq!(verdict_via(&decision), Some(AllowVia::V2), "{name}");
        assert_eq!(
            outcome,
            RereadOutcome::Reread {
                denied_at: "event_001".into()
            },
            "{name}"
        );
        // One cut: the decision, its evidence and its records all name the latest view.
        assert_eq!(decision.watermark(), "event_002");
        let evidence = decision.evidence().expect("evidence");
        assert_eq!(evidence.permission_watermark(), "event_002");
        assert!(
            decision
                .records()
                .iter()
                .all(|record| record.permission_watermark == "event_002")
        );
    }

    // Admission runs again on the latest view: a principal disabled there is
    // denied even though the first view admitted it.
    let first = World::new();
    let disabled = reader(World::new())
        .set_lifecycle("alice", LifecycleState::Disabled)
        .at("event_003");
    let (decision, _) = reread(&first, &disabled, &request, &table).await;
    assert_eq!(
        decision.records()[0].internal_reason,
        "principal_not_active"
    );
    assert_eq!(decision.watermark(), "event_003");
}

#[tokio::test]
async fn stale_deny_reread_runs_once_and_only_after_a_deny() {
    let table = table();
    let request = load_table_request(&table);
    let loads = AtomicUsize::new(0);
    let allowed = reader(World::new());
    let (decision, outcome) = enforce(&allowed, &[&table])
        .authorize_with_reread(&caller("alice"), &request, || async {
            loads.fetch_add(1, Ordering::SeqCst);
            Ok(allowed.view(&[&table]))
        })
        .await;
    assert!(decision.is_allowed());
    assert_eq!(outcome, RereadOutcome::NotNeeded);
    assert_eq!(loads.load(Ordering::SeqCst), 0);

    // A deny on both views: one load, and the second deny is returned.
    let denied = World::new();
    let (decision, outcome) = enforce(&denied, &[&table])
        .authorize_with_reread(&caller("alice"), &request, || async {
            loads.fetch_add(1, Ordering::SeqCst);
            Ok(denied.clone().at("event_009").view(&[&table]))
        })
        .await;
    assert!(!decision.is_allowed());
    assert_eq!(loads.load(Ordering::SeqCst), 1);
    assert!(matches!(outcome, RereadOutcome::Reread { .. }));
    assert_eq!(decision.watermark(), "event_009");

    // A failed re-read keeps the first deny.
    let (decision, outcome) = enforce(&denied, &[&table])
        .authorize_with_reread(&caller("alice"), &request, || async {
            Err(CatalogError::Validation {
                message: "ledger unavailable".into(),
            })
        })
        .await;
    assert!(!decision.is_allowed());
    assert_eq!(outcome, RereadOutcome::Failed);
    assert_eq!(decision.watermark(), "event_001");
}

fn verdict_via(decision: &AuthorizationDecision) -> Option<AllowVia> {
    match decision.verdict() {
        Verdict::Allow(via) => Some(*via),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Item 7: legacy arm and A1 in release 1
// ---------------------------------------------------------------------------

fn transition(world: &World, table: &SecurableChain, passed: bool) -> CatalogAuthorizer {
    CatalogAuthorizer::new(
        world.view(&[table]),
        DecisionMode::Transition {
            binding_step_passed: passed,
        },
        false,
    )
}

/// Today's table-read guard: `SELECT` on the table, by stable ID.
fn today(compiled: &CompiledPermissionSet) -> bool {
    AuthzDecision::evaluate(
        &AuthzRequest::new("alice", "tbl", "TABLE", Privilege::Select),
        compiled,
    )
    .outcome
        == DecisionOutcome::Allow
}

fn kinds(decision: &AuthorizationDecision) -> Vec<RecordKind> {
    decision
        .records()
        .iter()
        .map(|record| record.kind)
        .collect()
}

/// ADR-045 P2 (writer commit review): the writer commit records owners on
/// catalog records, and that changes no release 1 decision. A catalog-record
/// owner reaches only the typed chain: the legacy compile is built from the
/// metastore's object records, whose owners are today's legacy ownership and
/// are not what P2 writes. The full basis counts ownership (`Basis::Full`), so
/// the new evaluator would let the owner read its table; the Transition
/// grant-service basis (A1, `Basis::GrantServiceOnly`) excludes it, and the
/// legacy arm does not see it. So on the release 1 decision path the owner of
/// a table it holds no grant on is denied, before and after the binding step,
/// and the full basis is recorded only as `would_allow`.
#[test]
fn ownership_alone_grants_no_access_on_the_release_1_decision_path() {
    let owned = chain([None, None, None, Some("alice")]);
    let unowned = chain([None, None, None, None]);
    let world = World::new()
        .typed_grant("alice", &catalog_ref(), "USE_CATALOG")
        .typed_grant("alice", &schema_ref(), "USE_SCHEMA");
    // The legacy compile never sees the catalog-record owner.
    let view = || {
        PermissionView::new(
            scope(),
            Arc::new(world.legacy(&[&unowned])),
            Arc::new(world.index()),
        )
        .expect("one cut")
    };
    let request = load_table_request(&owned).with_legacy_check(&today);
    for binding_step_passed in [false, true] {
        let decision = CatalogAuthorizer::new(
            view(),
            DecisionMode::Transition {
                binding_step_passed,
            },
            false,
        )
        .authorize(&caller("alice"), &request);
        assert!(
            !decision.is_allowed(),
            "binding step passed: {binding_step_passed}"
        );
        assert!(matches!(decision.verdict(), Verdict::LegacyDeny));
        assert!(
            kinds(&decision).contains(&RecordKind::WouldAllow),
            "the full basis, which counts ownership, is recorded as would_allow"
        );
    }
    // On the release 2 path (Enforce) the same owner is allowed through
    // ownership: the denial above comes from the release 1 bases alone.
    let enforced = CatalogAuthorizer::new(view(), DecisionMode::Enforce, false)
        .with_identity_configuration(binding())
        .authorize(&caller("alice"), &request);
    assert!(enforced.is_allowed());
}

#[test]
fn a1_counts_only_typed_grant_service_rows_after_the_binding_step() {
    let table = table();
    let typed = World::new()
        .typed_grant("alice", &catalog_ref(), "USE_CATALOG")
        .typed_grant("alice", &schema_ref(), "USE_SCHEMA")
        .typed_grant("alice", &schema_ref(), "SELECT");
    let request = load_table_request(&table).with_legacy_check(&today);
    let decision = transition(&typed, &table, true).authorize(&caller("alice"), &request);
    assert_eq!(verdict_via(&decision), Some(AllowVia::Typed));
    assert_eq!(decision.records()[0].allow_via, Some(AllowVia::Typed));
    assert_eq!(
        decision.evidence().map(AdmissionEvidence::allow_via),
        Some(AllowVia::Typed)
    );
    // Before the binding step, A1 does not apply.
    let decision = transition(&typed, &table, false).authorize(&caller("alice"), &request);
    assert_eq!(decision.verdict(), &Verdict::LegacyDeny);
    assert_eq!(
        kinds(&decision),
        vec![RecordKind::Deny, RecordKind::WouldAllow]
    );

    // The same rows without provenance are legacy rows: never A1.
    let legacy_rows = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &schema_ref(), "SELECT");
    let decision = transition(&legacy_rows, &table, true).authorize(&caller("alice"), &request);
    assert_eq!(decision.verdict(), &Verdict::LegacyDeny);
    assert_eq!(
        kinds(&decision),
        vec![RecordKind::Deny, RecordKind::WouldAllow]
    );

    // A staged (inactive) typed row allows nothing on either arm.
    let staged = World::new()
        .typed_grant("alice", &catalog_ref(), "USE_CATALOG")
        .typed_grant("alice", &schema_ref(), "USE_SCHEMA")
        .row(
            "alice",
            "TABLE",
            "tbl",
            "SELECT",
            LifecycleState::Disabled,
            GrantProvenance::GrantService,
        );
    let decision = transition(&staged, &table, true).authorize(&caller("alice"), &request);
    assert_eq!(decision.verdict(), &Verdict::LegacyDeny);
    assert_eq!(kinds(&decision), vec![RecordKind::Deny]);

    // An allow only ownership would give stays denied, with would_allow.
    let owned = chain([None, None, None, Some("alice")]);
    let gates = World::new()
        .typed_grant("alice", &catalog_ref(), "USE_CATALOG")
        .typed_grant("alice", &schema_ref(), "USE_SCHEMA");
    let request = load_table_request(&owned).with_legacy_check(&today);
    let authorizer = CatalogAuthorizer::new(
        gates.view(&[&table]),
        DecisionMode::Transition {
            binding_step_passed: true,
        },
        false,
    );
    let decision = authorizer.authorize(&caller("alice"), &request);
    assert_eq!(decision.verdict(), &Verdict::LegacyDeny);
    assert_eq!(
        kinds(&decision),
        vec![RecordKind::Deny, RecordKind::WouldAllow]
    );
}

#[test]
fn the_legacy_arm_keeps_todays_allows_with_would_deny_and_common_checks_deny_on_both_arms() {
    let table = table();
    let request = load_table_request(&table).with_legacy_check(&today);
    // Legacy MANAGE implies SELECT; the new rule denies (no data from management).
    let legacy_manage = World::new().grant("alice", &table_ref(), "MANAGE");
    for mode in [
        DecisionMode::Shadow,
        DecisionMode::Transition {
            binding_step_passed: true,
        },
    ] {
        let decision = CatalogAuthorizer::new(legacy_manage.view(&[&table]), mode, false)
            .authorize(&caller("alice"), &request);
        assert_eq!(verdict_via(&decision), Some(AllowVia::Legacy), "{mode:?}");
        assert_eq!(
            kinds(&decision),
            vec![RecordKind::Allow, RecordKind::WouldDeny],
            "{mode:?}"
        );
        assert_eq!(decision.records()[1].internal_reason, "not_visible");
    }
    // An unbound principal keeps today's allow: the binding is new-arm only.
    let unbound = World::new()
        .grant("alice", &table_ref(), "SELECT")
        .unbind("alice");
    let decision = transition(&unbound, &table, true).authorize(&caller("alice"), &request);
    assert_eq!(verdict_via(&decision), Some(AllowVia::Legacy));

    // Common checks deny on both arms even when today's guard would allow.
    let always = |_: &CompiledPermissionSet| true;
    let ignores_guard = load_table_request(&table).with_legacy_check(&always);
    let disabled = World::new().set_lifecycle("alice", LifecycleState::Disabled);
    for principal in ["alice", "ext", "nobody"] {
        assert_eq!(
            transition(&disabled, &table, true)
                .authorize(&caller(principal), &ignores_guard)
                .verdict(),
            &Verdict::LegacyDeny,
            "{principal}"
        );
    }
    assert_eq!(
        verdict_via(
            &transition(&World::new(), &table, true).authorize(&caller("alice"), &ignores_guard)
        ),
        Some(AllowVia::Legacy)
    );
    let stale = World::new();
    let stale_view = PermissionView::new(
        scope(),
        Arc::new(CompiledPermissionSet::new(
            "event_001",
            "event_001",
            false,
            Vec::new(),
        )),
        Arc::new(stale.index().with_freshness(false)),
    )
    .expect("one cut");
    let decision = CatalogAuthorizer::new(
        stale_view.clone(),
        DecisionMode::Transition {
            binding_step_passed: true,
        },
        false,
    )
    .authorize(&caller("alice"), &ignores_guard);
    assert_eq!(decision.verdict(), &Verdict::LegacyDeny);
    // Shadow keeps today's decision exactly, and records what the new rule
    // would do.
    let decision = CatalogAuthorizer::new(stale_view, DecisionMode::Shadow, false)
        .authorize(&caller("alice"), &ignores_guard);
    assert_eq!(verdict_via(&decision), Some(AllowVia::Legacy));
    assert_eq!(
        kinds(&decision),
        vec![RecordKind::Allow, RecordKind::WouldDeny]
    );
    assert_eq!(
        decision.records()[1].internal_reason,
        "permission_view_not_admitted"
    );
    // Without a legacy check the legacy arm fails closed.
    let decision = transition(&World::new(), &table, true)
        .authorize(&caller("alice"), &load_table_request(&table));
    assert_eq!(decision.verdict(), &Verdict::LegacyDeny);
}

#[test]
fn shadow_mode_keeps_the_legacy_decision_and_records_would_allow() {
    let table = table();
    let typed = reader(World::new());
    let never = |_: &CompiledPermissionSet| false;
    let request = load_table_request(&table).with_legacy_check(&never);
    let decision = CatalogAuthorizer::new(typed.view(&[&table]), DecisionMode::Shadow, false)
        .authorize(&caller("alice"), &request);
    assert_eq!(decision.verdict(), &Verdict::LegacyDeny);
    assert_eq!(
        kinds(&decision),
        vec![RecordKind::Deny, RecordKind::WouldAllow]
    );
}

// ---------------------------------------------------------------------------
// Evidence, records, placement and source admission
// ---------------------------------------------------------------------------

#[test]
fn an_allow_freezes_its_evidence_with_server_issued_record_ids() {
    let owned = chain([None, Some("owner"), None, None]);
    let world = reader(World::new());
    let caller = caller("alice").with_client_request_id("client-123");
    let decision = enforce(&world, &[&owned]).authorize(
        &caller,
        &AccessRequest::new(
            CatalogOperation::LoadTable,
            ResolvedPath::found(owned.clone()),
            "snapshot_7",
        ),
    );
    let evidence = decision.evidence().expect("evidence");
    assert_eq!(evidence.principal_id(), "alice");
    assert_eq!(evidence.catalog_snapshot(), "snapshot_7");
    assert_eq!(evidence.permission_watermark(), "event_001");
    assert_eq!(evidence.chain().len(), 4);
    assert_eq!(
        evidence.chain()[1].owner_principal_id.as_deref(),
        Some("owner")
    );
    assert_eq!(evidence.chain()[2].parent, Some(catalog_ref()));
    assert_eq!(evidence.chain()[0].parent, None);
    assert_ne!(caller.request_record_id(), "client-123");
    assert!(uuid::Uuid::parse_str(caller.request_record_id()).is_ok());
    assert_eq!(evidence.request_record_id(), caller.request_record_id());
    let record = &decision.records()[0];
    assert_eq!(record.request_record_id, caller.request_record_id());
    assert_eq!(record.client_request_id.as_deref(), Some("client-123"));
    assert_ne!(record.record_id, caller.request_record_id());
    assert_eq!(record.kind.as_str(), "allow");
    assert_eq!(record.allow_via.map(AllowVia::as_str), Some("v2"));
}

#[test]
fn registration_needs_placement_and_source_admission() {
    let table = table();
    let schema = level(&table, SecurableType::Schema);
    let world = World::new()
        .grant("admin", &metastore_ref(), "MANAGE")
        .grant("admin", &catalog_ref(), "USE_CATALOG")
        .grant("admin", &schema_ref(), "USE_SCHEMA")
        .grant("admin", &schema_ref(), "CREATE_TABLE");
    let placement = PlacementEvidence {
        location: "s3://bucket/governed/t/".into(),
        approved_placement: "s3://bucket/governed/".into(),
    };
    let register = |admissions: AdmissionInputs| {
        enforce(&world, &[&schema]).authorize(
            &caller("admin"),
            &AccessRequest::new(
                CatalogOperation::RegisterTable { overwrite: false },
                ResolvedPath::found(schema.clone()),
                "snapshot_1",
            )
            .with_admissions(admissions),
        )
    };
    let source = SourceEvidence {
        metadata_location: "s3://bucket/governed/t/metadata/v1.json".into(),
        declared_locations: vec!["s3://bucket/governed/t/data/".into()],
    };
    let admitted = register(AdmissionInputs {
        placement: Some(placement.clone()),
        source: Some(source.clone()),
        ..AdmissionInputs::default()
    });
    assert!(admitted.is_allowed());
    assert_eq!(
        admitted
            .evidence()
            .and_then(|evidence| evidence.placement()),
        Some(&placement)
    );
    for (admissions, reason) in [
        (
            AdmissionInputs {
                source: Some(source.clone()),
                ..AdmissionInputs::default()
            },
            AdmissionFailure::PlacementMissing,
        ),
        (
            AdmissionInputs {
                placement: Some(placement.clone()),
                ..AdmissionInputs::default()
            },
            AdmissionFailure::SourceMissing,
        ),
        (
            AdmissionInputs {
                placement: Some(placement),
                source: Some(SourceEvidence {
                    declared_locations: vec!["s3://other/".into()],
                    ..source
                }),
                ..AdmissionInputs::default()
            },
            AdmissionFailure::DeclaredLocationOutsidePlacement,
        ),
    ] {
        let decision = register(admissions);
        let Verdict::Refuse(refusal) = decision.verdict() else {
            panic!("refused");
        };
        assert_eq!(refusal.status(), RefusalStatus::Forbidden);
        assert_eq!(refusal.internal_reason(), reason.code());
    }
}

#[test]
fn combined_field_updates_and_transfers_meet_every_requirement() {
    let table = table();
    let destination = SecurableChain::metastore(METASTORE, None)
        .child(ChainElement::unowned(catalog_ref()))
        .and_then(|chain| chain.child(ChainElement::unowned(SecurableRef::schema("dest"))))
        .expect("destination");
    let manager = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &table_ref(), "MANAGE");
    let update = |world: &World, fields: Vec<UpdateField>, admissions: AdmissionInputs| {
        enforce(world, &[&table, &destination]).authorize(
            &caller("alice"),
            &AccessRequest::new(
                CatalogOperation::UpdateTable { fields },
                ResolvedPath::found(table.clone()),
                "s",
            )
            .with_destination(ResolvedPath::found(destination.clone()))
            .with_admissions(admissions),
        )
    };
    assert!(
        update(
            &manager,
            vec![UpdateField::Comment],
            AdmissionInputs::default()
        )
        .is_allowed()
    );
    // A rename also needs CREATE_TABLE (and visibility) at the destination.
    assert!(
        !update(
            &manager,
            vec![UpdateField::Comment, UpdateField::Name],
            AdmissionInputs::default()
        )
        .is_allowed()
    );
    let mover = manager
        .clone()
        .grant("alice", &SecurableRef::schema("dest"), "USE_SCHEMA")
        .grant("alice", &SecurableRef::schema("dest"), "CREATE_TABLE");
    assert!(
        update(
            &mover,
            vec![UpdateField::Comment, UpdateField::Name],
            AdmissionInputs::default()
        )
        .is_allowed()
    );
    // A location change also needs placement admission.
    assert!(
        !update(
            &mover,
            vec![UpdateField::Name, UpdateField::Location],
            AdmissionInputs::default()
        )
        .is_allowed()
    );
    // An owner change needs an active, bound new owner.
    let to = |owner: &str| AdmissionInputs {
        new_owner: Some(owner.to_string()),
        ..AdmissionInputs::default()
    };
    assert!(update(&manager, vec![UpdateField::Owner], to("bob")).is_allowed());
    assert!(!update(&manager, vec![UpdateField::Owner], to("disabled")).is_allowed());
    assert!(!update(&manager.unbind("bob"), vec![UpdateField::Owner], to("bob")).is_allowed());
}

// ---------------------------------------------------------------------------
// Review fixes: admission binding, server-managed placement, rename
// destinations, the new owner's identity configuration, fail-closed readers
// ---------------------------------------------------------------------------

#[test]
fn the_chain_rule_refuses_a_principal_admitted_on_the_legacy_arm() {
    let world = World::new()
        .unbind("bob")
        .grant("bob", &table_ref(), "SELECT");
    let index = world.index();
    let legacy = admit_principal(&index, "bob", AdmissionArm::Legacy, None)
        .expect("the legacy arm admits an unbound principal");
    for basis in [Basis::Full, Basis::GrantServiceOnly] {
        assert_eq!(
            ChainRule::new(&index, &legacy, basis).err(),
            Some(ChainRuleError::LegacyAdmission),
            "{basis:?}"
        );
    }
    // A bound principal admitted on the legacy arm is refused too.
    let bound = admit_principal(&index, "alice", AdmissionArm::Legacy, None).expect("legacy");
    assert_eq!(
        ChainRule::new(&index, &bound, Basis::Full).err(),
        Some(ChainRuleError::LegacyAdmission)
    );
}

#[test]
fn the_chain_rule_refuses_a_principal_admitted_on_another_cut() {
    let old = reader(World::new());
    let old_index = old.index();
    let admitted = admit_principal(&old_index, "alice", AdmissionArm::New, Some(&binding()))
        .expect("admitted on the old cut");
    assert!(ChainRule::new(&old_index, &admitted, Basis::Full).is_ok());
    // A clone is the same view.
    let cloned = old_index.clone();
    assert_eq!(cloned.view_id(), old_index.view_id());
    assert!(ChainRule::new(&cloned, &admitted, Basis::Full).is_ok());

    // A newer view in which the principal is disabled.
    let newer = reader(World::new())
        .set_lifecycle("alice", LifecycleState::Disabled)
        .at("event_002");
    let new_index = newer.index();
    assert!(admit_principal(&new_index, "alice", AdmissionArm::New, Some(&binding())).is_err());
    assert_eq!(
        ChainRule::new(&new_index, &admitted, Basis::Full).err(),
        Some(ChainRuleError::ViewMismatch)
    );
    // Another compile of the same state, at the same watermark, is another view,
    // and so is a change of freshness or identity cut.
    assert_eq!(
        ChainRule::new(&old.index(), &admitted, Basis::Full).err(),
        Some(ChainRuleError::ViewMismatch)
    );
    assert_eq!(
        ChainRule::new(
            &old_index.clone().with_freshness(true),
            &admitted,
            Basis::Full
        )
        .err(),
        Some(ChainRuleError::ViewMismatch)
    );
    assert_eq!(admitted.view_id(), old_index.view_id());
    assert_eq!(admitted.watermark(), "event_001");
}

#[test]
fn server_managed_creation_requires_a_server_derived_placement_for_the_same_table() {
    let schema = level(&table(), SecurableType::Schema);
    let creator = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &schema_ref(), "CREATE_TABLE");

    let allowed = decide_with(
        &creator,
        "alice",
        managed_create(),
        &schema,
        derived_placement(),
    );
    assert!(allowed.is_allowed());
    let evidence = allowed.evidence().and_then(AdmissionEvidence::placement);
    assert_eq!(
        evidence.map(|placement| placement.location.as_str()),
        Some("s3://bucket/managed/sch/t_new/")
    );
    assert_eq!(
        evidence.map(|placement| placement.approved_placement.as_str()),
        Some("s3://bucket/managed/sch/")
    );

    let client = PlacementEvidence {
        location: "s3://bucket/managed/sch/t_new/".into(),
        approved_placement: "s3://bucket/managed/sch/".into(),
    };
    let other = SecurableRef::schema("other");
    let other_schema = managed_placement(
        &level(&table(), SecurableType::Catalog)
            .child(ChainElement::unowned(other.clone()))
            .expect("other schema"),
        Some(&approved_root(
            "root_other",
            "s3://bucket/managed/other",
            &other,
        )),
        None,
        "t_new",
    )
    .expect("derived for another schema");
    let cases = [
        (
            managed_create(),
            AdmissionInputs::default(),
            AdmissionFailure::ManagedPlacementMissing,
        ),
        (
            managed_create(),
            AdmissionInputs {
                placement: Some(client.clone()),
                ..AdmissionInputs::default()
            },
            AdmissionFailure::ClientPlacementOnManagedCreate,
        ),
        (
            managed_create(),
            AdmissionInputs {
                placement: Some(client),
                ..derived_placement()
            },
            AdmissionFailure::ClientPlacementOnManagedCreate,
        ),
        (
            managed_create(),
            AdmissionInputs {
                managed_placement: Some(other_schema),
                ..AdmissionInputs::default()
            },
            AdmissionFailure::ManagedPlacementSchemaMismatch,
        ),
        // A placement derived for table A cannot create table B.
        (
            CatalogOperation::CreateTable {
                placement: TablePlacement::ServerManaged,
                table_id: Some("t_b".to_string()),
            },
            derived_placement_for("t_a"),
            AdmissionFailure::ManagedPlacementTableMismatch,
        ),
        (
            CatalogOperation::CreateTable {
                placement: TablePlacement::ServerManaged,
                table_id: None,
            },
            derived_placement(),
            AdmissionFailure::ManagedTableIdMissing,
        ),
    ];
    for (operation, admissions, reason) in cases {
        let decision = decide_with(&creator, "alice", operation, &schema, admissions);
        assert_eq!(
            status(&decision),
            Some(RefusalStatus::Forbidden),
            "{reason:?}"
        );
        assert_eq!(refusal_reason(&decision).as_deref(), Some(reason.code()));
    }
    assert_eq!(
        managed_placement(&schema_chain(), None, None, "t_new"),
        Err(AdmissionFailure::ManagedRootUnavailable)
    );
}

#[test]
fn managed_placement_evidence_binds_only_the_new_evaluator() {
    let schema = level(&table(), SecurableType::Schema);
    let creator = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &schema_ref(), "CREATE_TABLE");
    let always = |_: &CompiledPermissionSet| true;
    let request = |admissions: AdmissionInputs| {
        AccessRequest::new(managed_create(), ResolvedPath::found(schema.clone()), "s")
            .with_admissions(admissions)
            .with_legacy_check(&always)
    };
    let authorizer = |mode| {
        CatalogAuthorizer::new(creator.view(&[&schema]), mode, false)
            .with_identity_configuration(binding())
    };
    let transition = DecisionMode::Transition {
        binding_step_passed: true,
    };

    // Today's decision is authoritative in release 1: without the new
    // evidence, the legacy allow stands, and the disagreement is recorded.
    for mode in [transition, DecisionMode::Shadow] {
        let decision =
            authorizer(mode).authorize(&caller("alice"), &request(AdmissionInputs::default()));
        assert_eq!(verdict_via(&decision), Some(AllowVia::Legacy), "{mode:?}");
        assert_eq!(
            kinds(&decision),
            vec![RecordKind::Allow, RecordKind::WouldDeny],
            "{mode:?}"
        );
        assert_eq!(
            decision.records()[1].internal_reason,
            AdmissionFailure::ManagedPlacementMissing.code(),
            "{mode:?}"
        );
    }
    // With the evidence, no disagreement is recorded.
    let decision =
        authorizer(transition).authorize(&caller("alice"), &request(derived_placement()));
    assert_eq!(verdict_via(&decision), Some(AllowVia::Legacy));
    assert_eq!(kinds(&decision), vec![RecordKind::Allow]);
    // The new evaluator denies without the evidence.
    let decision = authorizer(DecisionMode::Enforce)
        .authorize(&caller("alice"), &request(AdmissionInputs::default()));
    assert_eq!(
        refusal_reason(&decision).as_deref(),
        Some(AdmissionFailure::ManagedPlacementMissing.code())
    );
}

#[test]
fn a_rename_destination_must_be_a_schema() {
    let table = table();
    let catalog = level(&table, SecurableType::Catalog);
    let destination = catalog
        .child(ChainElement::unowned(SecurableRef::schema("dest")))
        .expect("destination schema");
    // Catalog-wide grants: they cover every schema in the catalog.
    let mover = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &catalog_ref(), "USE_SCHEMA")
        .grant("alice", &catalog_ref(), "CREATE_TABLE")
        .grant("alice", &table_ref(), "MANAGE");
    let rename = |path: ResolvedPath| {
        enforce(&mover, &[&table, &destination]).authorize(
            &caller("alice"),
            &AccessRequest::new(
                CatalogOperation::RenameTable,
                ResolvedPath::found(table.clone()),
                "s",
            )
            .with_destination(path),
        )
    };
    assert!(rename(ResolvedPath::found(destination.clone())).is_allowed());

    let to_catalog = rename(ResolvedPath::found(catalog.clone()));
    assert_eq!(status(&to_catalog), Some(RefusalStatus::Forbidden));
    assert_eq!(
        refusal_reason(&to_catalog).as_deref(),
        Some("destination_type_mismatch")
    );
    let to_metastore = rename(ResolvedPath::found(level(&table, SecurableType::Metastore)));
    assert_eq!(
        refusal_reason(&to_metastore).as_deref(),
        Some("destination_type_mismatch")
    );
    let missing =
        ResolvedPath::missing_child(catalog.clone(), SecurableType::Schema).expect("path");
    let to_missing = rename(missing);
    assert!(!to_missing.is_allowed());
    assert_eq!(status(&to_missing), Some(RefusalStatus::NotFound));

    // The requirement check itself never takes a container for the schema.
    with_visibility(&mover, "alice", |visibility| {
        let requirements = CatalogOperation::RenameTable.requirements();
        assert_eq!(requirements.destination_type(), Some(SecurableType::Schema));
        assert!(
            requirements
                .unmet(visibility.rule(), &table, Some(&catalog))
                .is_some()
        );
        assert!(
            requirements
                .unmet(visibility.rule(), &table, Some(&destination))
                .is_none()
        );
    });
}

#[test]
fn a_transfer_checks_the_new_owner_against_the_servers_identity_configuration() {
    let table = table();
    let manager = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &table_ref(), "MANAGE");
    let request = AccessRequest::new(
        CatalogOperation::TransferOwnership,
        ResolvedPath::found(table.clone()),
        "s",
    )
    .with_admissions(AdmissionInputs {
        new_owner: Some("bob".to_string()),
        ..AdmissionInputs::default()
    });
    let authorizer = |configuration: Option<IdentityBinding>| {
        let authorizer =
            CatalogAuthorizer::new(manager.view(&[&table]), DecisionMode::Enforce, false);
        if let Some(configuration) = configuration {
            authorizer.with_identity_configuration(configuration)
        } else {
            authorizer
        }
    };
    assert!(
        authorizer(Some(binding()))
            .authorize(&caller("alice"), &request)
            .is_allowed()
    );
    // Without the server's configuration, or after it rotated, the transfer is
    // refused, although the caller itself was verified with `binding()`.
    for configuration in [
        None,
        Some(IdentityBinding::new("https://rotated.example", "sub")),
    ] {
        let decision = authorizer(configuration).authorize(&caller("alice"), &request);
        assert_eq!(
            refusal_reason(&decision).as_deref(),
            Some(AdmissionFailure::NewOwnerNotAdmitted.code())
        );
    }
}

#[test]
fn the_default_provenance_and_binding_readers_fail_closed() {
    let table = table();
    let world = World::new()
        .typed_grant("alice", &catalog_ref(), "USE_CATALOG")
        .typed_grant("alice", &schema_ref(), "USE_SCHEMA")
        .typed_grant("alice", &table_ref(), "SELECT");
    // The default readers: every row is legacy and every principal unbound.
    let index = compile_typed_index(TypedIndexInput::new(&world.state, "event_001"));
    assert!(
        index
            .grants()
            .all(|grant| grant.provenance == GrantProvenance::Legacy)
    );
    assert_eq!(
        admit_principal(&index, "alice", AdmissionArm::New, Some(&binding())).err(),
        Some(PrincipalDenial::IdentityUnbound)
    );
    let view = PermissionView::new(scope(), Arc::new(world.legacy(&[&table])), Arc::new(index))
        .expect("one cut");
    let never = |_: &CompiledPermissionSet| false;
    let request = load_table_request(&table).with_legacy_check(&never);
    for mode in [
        DecisionMode::Enforce,
        DecisionMode::Transition {
            binding_step_passed: true,
        },
    ] {
        let decision =
            CatalogAuthorizer::new(view.clone(), mode, false).authorize(&caller("alice"), &request);
        assert!(!decision.is_allowed(), "{mode:?}");
    }
}

#[test]
fn managed_placement_roots_are_bound_to_the_request_scope_and_the_schema_or_catalog() {
    let schema = schema_chain();
    let creator = World::new()
        .grant("alice", &catalog_ref(), "USE_CATALOG")
        .grant("alice", &schema_ref(), "USE_SCHEMA")
        .grant("alice", &schema_ref(), "CREATE_TABLE");
    let create = |placement| {
        decide_with(
            &creator,
            "alice",
            managed_create(),
            &schema,
            AdmissionInputs {
                managed_placement: Some(placement),
                ..AdmissionInputs::default()
            },
        )
    };
    let derive = |schema_root: Option<&ApprovedRoot>, catalog_root: Option<&ApprovedRoot>| {
        managed_placement(&schema, schema_root, catalog_root, "t_new")
    };

    // Positive: the schema's own configured root, or its catalog's.
    let schema_root = approved_root("root_sch", "s3://bucket/managed/sch", &schema_ref());
    let catalog_root = approved_root("root_cat", "s3://bucket/managed", &catalog_ref());
    for (schema_slot, catalog_slot, bound_to) in [
        (Some(&schema_root), Some(&catalog_root), schema_ref()),
        (None, Some(&catalog_root), catalog_ref()),
    ] {
        let placement = derive(schema_slot, catalog_slot).expect("associated root");
        assert_eq!(placement.root_bound_to(), &bound_to);
        assert!(create(placement).is_allowed(), "{bound_to}");
    }

    // A root approved for another workspace, or for another tenant, yields
    // placement evidence the request's scope refuses.
    for foreign in [
        ControlPlaneScope::workspace_alias("acme", "other_workspace").expect("scope"),
        ControlPlaneScope::workspace_alias("other_tenant", METASTORE).expect("scope"),
    ] {
        let root = approved_root_in(
            &foreign,
            "root_sch",
            "s3://bucket/managed/sch",
            &schema_ref(),
        );
        let placement = derive(Some(&root), None).expect("consistent foreign roots");
        let decision = create(placement);
        assert_eq!(
            refusal_reason(&decision).as_deref(),
            Some(AdmissionFailure::ManagedPlacementScopeMismatch.code()),
            "{foreign:?}"
        );
    }

    // A different root in the same workspace that is not configured on this
    // schema or its catalog cannot derive a placement for it.
    let unrelated_schema_root = approved_root(
        "root_other",
        "s3://bucket/managed/other",
        &SecurableRef::schema("other"),
    );
    let unrelated_catalog_root =
        approved_root("root_x", "s3://bucket/x", &SecurableRef::catalog("x"));
    for (schema_slot, catalog_slot) in [
        (Some(&unrelated_schema_root), None),
        (None, Some(&unrelated_catalog_root)),
        (Some(&catalog_root), None),
    ] {
        assert_eq!(
            derive(schema_slot, catalog_slot),
            Err(AdmissionFailure::ManagedRootNotAssociated)
        );
    }
    // A root cannot be approved for a securable whose configured root differs.
    let record = ManagedRootRecord {
        root_id: "root_other".to_string(),
        name: "root_other".to_string(),
        workspace_id: METASTORE.to_string(),
        url: "s3://bucket/managed/other".to_string(),
        owner: "admin".to_string(),
        lifecycle_state: LifecycleState::Active,
        updated_at_ms: 0,
        properties: BTreeMap::new(),
    };
    assert_eq!(
        ApprovedRoot::from_managed_root(
            &record,
            &scope(),
            &schema_ref(),
            "s3://bucket/managed/sch"
        ),
        None
    );
}
