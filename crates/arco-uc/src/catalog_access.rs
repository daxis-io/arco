//! Object-level privilege requirements for catalog DDL and catalog snapshot
//! disclosure.
//!
//! The native (`/api/v1`) routes and the Unity Catalog facade share this one
//! requirement model, so the same operation is authorized identically on
//! either surface. Every requirement is evaluated with
//! [`AuthzDecision::evaluate`] over the request scope's
//! [`CompiledPermissionSet`] — the output of the grant compiler
//! (`arco_catalog::authz::compiler`) — so there is no second grant authority.
//!
//! # Securable identity
//!
//! Requirements name securables with the keys the pre-existing guards already
//! use, so one grant authorizes one object on every route:
//!
//! | Securable | `object_id` | Object type |
//! |---|---|---|
//! | Metastore | `ControlPlaneScope::metastore_id()` | `METASTORE` |
//! | Catalog | catalog name | `CATALOG` |
//! | Schema | `catalog.schema` (the UC `CREATE_TABLE` and managed-Delta guards) | `SCHEMA` |
//! | Table | stable table UUID (the Delta `MODIFY` and table-read `SELECT` guards) | `TABLE` |
//!
//! # Privilege semantics
//!
//! Unity Catalog semantics, restricted to the privileges the codebase models
//! ([`Privilege`]):
//!
//! - Acting on or inside a schema requires `USE_CATALOG` on its catalog, and
//!   acting on or inside a table additionally requires `USE_SCHEMA` on its
//!   schema.
//! - Ownership compiles to a `MANAGE` row, and `MANAGE` implies every privilege
//!   on the same object, so an owner satisfies every requirement on the object
//!   it owns. The metastore compile is flat: a grant on a catalog does not
//!   imply privileges on its schemas or tables.
//! - `CREATE_CATALOG` and `CREATE_SCHEMA` are not modeled. Catalog creation is
//!   therefore restricted to metastore administrators, and schema creation to
//!   principals holding `MANAGE` (ownership) on the parent catalog.
//! - A metastore administrator (`MANAGE` on `METASTORE`, the same privilege the
//!   storage-governance routes require) satisfies every DDL requirement.
//!
//! Every denial is fail-closed: an absent principal, an unavailable or stale
//! permission view, or a missing allow row denies.

use std::borrow::Cow;

use arco_catalog::authz::compiler::CompiledPermissionSet;
use arco_catalog::authz::decision::{AuthzDecision, AuthzRequest, DecisionOutcome};
use arco_catalog::authz::privileges::Privilege;

/// Object type of the metastore root securable.
pub const METASTORE_OBJECT_TYPE: &str = "METASTORE";
/// Object type of a catalog securable.
pub const CATALOG_OBJECT_TYPE: &str = "CATALOG";
/// Object type of a schema securable.
pub const SCHEMA_OBJECT_TYPE: &str = "SCHEMA";
/// Object type of a table securable.
pub const TABLE_OBJECT_TYPE: &str = "TABLE";

/// Returns the securable object ID of a schema.
#[must_use]
pub fn schema_object_id(catalog: &str, schema: &str) -> String {
    format!("{catalog}.{schema}")
}

/// A securable named by a catalog requirement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Securable {
    /// The request scope's metastore root.
    Metastore,
    /// A catalog, keyed by name.
    Catalog {
        /// Catalog name.
        catalog: String,
    },
    /// A schema, keyed by `catalog.schema`.
    Schema {
        /// Parent catalog name.
        catalog: String,
        /// Schema name.
        schema: String,
    },
    /// A table, keyed by its stable UUID.
    Table {
        /// Stable table ID.
        table_id: String,
    },
}

impl Securable {
    /// Returns the securable's object type.
    #[must_use]
    pub const fn object_type(&self) -> &'static str {
        match self {
            Self::Metastore => METASTORE_OBJECT_TYPE,
            Self::Catalog { .. } => CATALOG_OBJECT_TYPE,
            Self::Schema { .. } => SCHEMA_OBJECT_TYPE,
            Self::Table { .. } => TABLE_OBJECT_TYPE,
        }
    }

    /// Returns the securable's object ID within a metastore scope.
    #[must_use]
    pub fn object_id<'a>(&'a self, metastore_id: &'a str) -> Cow<'a, str> {
        match self {
            Self::Metastore => Cow::Borrowed(metastore_id),
            Self::Catalog { catalog } => Cow::Borrowed(catalog.as_str()),
            Self::Schema { catalog, schema } => Cow::Owned(schema_object_id(catalog, schema)),
            Self::Table { table_id } => Cow::Borrowed(table_id.as_str()),
        }
    }
}

/// One privilege required on one securable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requirement {
    /// Securable the privilege is required on.
    pub securable: Securable,
    /// Required privilege.
    pub privilege: Privilege,
}

/// A denied catalog access decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAccessDenial {
    /// Stable decision reason code, such as `absence_of_allow`.
    pub reason_code: String,
    /// Privilege of the first unmet requirement.
    pub privilege: Privilege,
    /// Object type of the first unmet requirement.
    pub object_type: &'static str,
}

impl CatalogAccessDenial {
    /// Returns a safe, stable denial reason for error messages.
    ///
    /// The reason names the unmet privilege and object type, never an object
    /// ID or a grant.
    #[must_use]
    pub fn reason(&self) -> String {
        format!(
            "authz_{}:requires_{}_on_{}",
            self.reason_code, self.privilege, self.object_type
        )
    }
}

/// The privileges an operation requires; every requirement must be met.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAccess {
    requirements: Vec<Requirement>,
    metastore_admin_satisfies: bool,
}

impl CatalogAccess {
    fn ddl(requirements: Vec<Requirement>) -> Self {
        Self {
            requirements,
            metastore_admin_satisfies: true,
        }
    }

    fn requirement(securable: Securable, privilege: Privilege) -> Requirement {
        Requirement {
            securable,
            privilege,
        }
    }

    fn catalog(catalog: &str) -> Securable {
        Securable::Catalog {
            catalog: catalog.to_string(),
        }
    }

    fn schema(catalog: &str, schema: &str) -> Securable {
        Securable::Schema {
            catalog: catalog.to_string(),
            schema: schema.to_string(),
        }
    }

    /// Workspace-admin-only operations: `MANAGE` on the metastore.
    #[must_use]
    pub fn metastore_admin() -> Self {
        Self::ddl(vec![Self::requirement(
            Securable::Metastore,
            Privilege::Manage,
        )])
    }

    /// Create a catalog. `CREATE_CATALOG` is not modeled, so this is
    /// metastore-admin-only.
    #[must_use]
    pub fn create_catalog() -> Self {
        Self::metastore_admin()
    }

    /// Update or delete a catalog: `MANAGE` (ownership) on the catalog.
    #[must_use]
    pub fn manage_catalog(catalog: &str) -> Self {
        Self::ddl(vec![Self::requirement(
            Self::catalog(catalog),
            Privilege::Manage,
        )])
    }

    /// Create a schema. `CREATE_SCHEMA` is not modeled, so this requires
    /// `MANAGE` (ownership) on the parent catalog, which implies
    /// `USE_CATALOG`.
    #[must_use]
    pub fn create_schema(catalog: &str) -> Self {
        Self::manage_catalog(catalog)
    }

    /// Update or delete a schema: `USE_CATALOG` on the parent catalog and
    /// `MANAGE` (ownership) on the schema.
    #[must_use]
    pub fn manage_schema(catalog: &str, schema: &str) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(catalog), Privilege::UseCatalog),
            Self::requirement(Self::schema(catalog, schema), Privilege::Manage),
        ])
    }

    /// Create or register a table: `USE_CATALOG`, `USE_SCHEMA`, and
    /// `CREATE_TABLE` on the parent schema.
    #[must_use]
    pub fn create_table(catalog: &str, schema: &str) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(catalog), Privilege::UseCatalog),
            Self::requirement(Self::schema(catalog, schema), Privilege::UseSchema),
            Self::requirement(Self::schema(catalog, schema), Privilege::CreateTable),
        ])
    }

    /// Update, rename, or drop a table: `USE_CATALOG`, `USE_SCHEMA`, and
    /// `MANAGE` (ownership) on the table.
    #[must_use]
    pub fn manage_table(catalog: &str, schema: &str, table_id: &str) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(catalog), Privilege::UseCatalog),
            Self::requirement(Self::schema(catalog, schema), Privilege::UseSchema),
            Self::requirement(
                Securable::Table {
                    table_id: table_id.to_string(),
                },
                Privilege::Manage,
            ),
        ])
    }

    /// Read workspace-wide catalog snapshot artifacts (catalog, lineage,
    /// executions, and search domains): `SELECT` on the metastore.
    ///
    /// Each artifact holds rows for every object in the scope, so no single
    /// table owns it and no per-table grant may authorize it. A metastore
    /// administrator's `MANAGE` implies `SELECT`.
    #[must_use]
    pub fn read_catalog_snapshots() -> Self {
        Self {
            requirements: vec![Self::requirement(Securable::Metastore, Privilege::Select)],
            metastore_admin_satisfies: false,
        }
    }

    /// Returns the requirements.
    #[must_use]
    pub fn requirements(&self) -> &[Requirement] {
        &self.requirements
    }

    /// Whether a metastore administrator satisfies this access.
    #[must_use]
    pub const fn metastore_admin_satisfies(&self) -> bool {
        self.metastore_admin_satisfies
    }

    /// Evaluates this access for a principal against a compiled view.
    ///
    /// # Errors
    ///
    /// Returns the first unmet requirement when the principal is denied.
    pub fn evaluate(
        &self,
        permissions: &CompiledPermissionSet,
        principal_id: &str,
        metastore_id: &str,
        request_id: &str,
    ) -> Result<(), CatalogAccessDenial> {
        let decide = |requirement: &Requirement| {
            let request = AuthzRequest::new(
                principal_id,
                requirement.securable.object_id(metastore_id),
                requirement.securable.object_type(),
                requirement.privilege,
            )
            .with_request_id(request_id);
            AuthzDecision::evaluate(&request, permissions)
        };

        let Some(denial) = self.requirements.iter().find_map(|requirement| {
            let decision = decide(requirement);
            (decision.outcome == DecisionOutcome::Deny).then(|| CatalogAccessDenial {
                reason_code: decision.reason_code,
                privilege: requirement.privilege,
                object_type: requirement.securable.object_type(),
            })
        }) else {
            return Ok(());
        };

        let admin = Self::requirement(Securable::Metastore, Privilege::Manage);
        if self.metastore_admin_satisfies && decide(&admin).outcome == DecisionOutcome::Allow {
            return Ok(());
        }
        Err(denial)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_catalog::authz::compiler::CompiledPermissionRow;

    const METASTORE_ID: &str = "metastore_acme";

    fn row(
        principal: &str,
        object_id: &str,
        object_type: &str,
        privilege: Privilege,
    ) -> CompiledPermissionRow {
        CompiledPermissionRow {
            principal_id: principal.to_string(),
            object_id: object_id.to_string(),
            object_type: object_type.to_string(),
            privilege,
            source: "grant".to_string(),
            source_grant_id: Some(format!("grant_{principal}_{object_id}_{privilege}")),
            source_principal_id: principal.to_string(),
            source_object_id: object_id.to_string(),
            inheritance_path: object_id.to_string(),
            grant_option: false,
            group_snapshot_version: "groups".to_string(),
        }
    }

    fn view(rows: Vec<CompiledPermissionRow>) -> CompiledPermissionSet {
        CompiledPermissionSet::new("event_1", "groups", true, rows)
    }

    #[test]
    fn create_table_requires_parent_usage_and_create_table() {
        let access = CatalogAccess::create_table("main", "sales");
        let create_only = view(vec![row(
            "alice",
            "main.sales",
            "SCHEMA",
            Privilege::CreateTable,
        )]);
        let denial = access
            .evaluate(&create_only, "alice", METASTORE_ID, "req")
            .expect_err("missing USE_CATALOG must deny");
        assert_eq!(denial.privilege, Privilege::UseCatalog);
        assert_eq!(
            denial.reason(),
            "authz_absence_of_allow:requires_USE_CATALOG_on_CATALOG"
        );

        let granted = view(vec![
            row("alice", "main", "CATALOG", Privilege::UseCatalog),
            row("alice", "main.sales", "SCHEMA", Privilege::UseSchema),
            row("alice", "main.sales", "SCHEMA", Privilege::CreateTable),
        ]);
        assert!(
            access
                .evaluate(&granted, "alice", METASTORE_ID, "req")
                .is_ok()
        );
        assert!(
            access
                .evaluate(&granted, "mallory", METASTORE_ID, "req")
                .is_err(),
            "rows for another principal must not authorize"
        );
    }

    #[test]
    fn manage_implies_every_privilege_on_the_same_object_only() {
        let owner = view(vec![
            row("alice", "main", "CATALOG", Privilege::Manage),
            row("alice", "main.sales", "SCHEMA", Privilege::Manage),
        ]);
        assert!(
            CatalogAccess::create_table("main", "sales")
                .evaluate(&owner, "alice", METASTORE_ID, "req")
                .is_ok()
        );
        let catalog_owner_only = view(vec![row("alice", "main", "CATALOG", Privilege::Manage)]);
        assert!(
            CatalogAccess::manage_schema("main", "sales")
                .evaluate(&catalog_owner_only, "alice", METASTORE_ID, "req")
                .is_err(),
            "the metastore compile is flat: catalog ownership does not imply schema ownership"
        );
    }

    #[test]
    fn metastore_admin_satisfies_ddl_but_not_a_missing_view() {
        let admin = view(vec![row(
            "root",
            METASTORE_ID,
            "METASTORE",
            Privilege::Manage,
        )]);
        for access in [
            CatalogAccess::create_catalog(),
            CatalogAccess::manage_catalog("main"),
            CatalogAccess::create_schema("main"),
            CatalogAccess::manage_schema("main", "sales"),
            CatalogAccess::create_table("main", "sales"),
            CatalogAccess::manage_table("main", "sales", "0190d6a4-0000-7000-8000-000000000001"),
            CatalogAccess::read_catalog_snapshots(),
        ] {
            assert!(access.evaluate(&admin, "root", METASTORE_ID, "req").is_ok());
            assert!(
                access
                    .evaluate(&admin, "root", "metastore_other", "req")
                    .is_err(),
                "an administrator of another metastore must be denied"
            );
        }

        let stale = CompiledPermissionSet::new(
            "event_1",
            "groups",
            false,
            vec![row("root", METASTORE_ID, "METASTORE", Privilege::Manage)],
        );
        let denial = CatalogAccess::create_catalog()
            .evaluate(&stale, "root", METASTORE_ID, "req")
            .expect_err("a stale view must deny closed");
        assert_eq!(denial.reason_code, "stale_projection");
    }

    #[test]
    fn snapshot_reads_require_metastore_select_not_a_table_grant() {
        let table_reader = view(vec![row(
            "alice",
            "0190d6a4-0000-7000-8000-000000000001",
            "TABLE",
            Privilege::Select,
        )]);
        assert!(
            CatalogAccess::read_catalog_snapshots()
                .evaluate(&table_reader, "alice", METASTORE_ID, "req")
                .is_err()
        );
        let reader = view(vec![row(
            "alice",
            METASTORE_ID,
            "METASTORE",
            Privilege::Select,
        )]);
        assert!(
            CatalogAccess::read_catalog_snapshots()
                .evaluate(&reader, "alice", METASTORE_ID, "req")
                .is_ok()
        );
        assert!(
            CatalogAccess::create_catalog()
                .evaluate(&reader, "alice", METASTORE_ID, "req")
                .is_err(),
            "metastore SELECT must not authorize DDL"
        );
    }
}
