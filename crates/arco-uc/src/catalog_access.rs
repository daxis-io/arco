//! Object-level privileges for table DDL and table metadata reads.
//!
//! The native (`/api/v1`) routes and the Unity Catalog facade share this one
//! model, so the same table operation is authorized identically on either
//! surface. Every check is evaluated with [`AuthzDecision::evaluate`] over the
//! request scope's [`CompiledPermissionSet`], the output of the grant compiler
//! (`arco_catalog::authz::compiler`), so there is no second grant authority.
//!
//! # Securable identity
//!
//! Securables use the keys the pre-existing table guards already use, so one
//! grant authorizes one object on every route:
//!
//! | Securable | `object_id` | Object type |
//! |---|---|---|
//! | Metastore | `ControlPlaneScope::metastore_id()` | `METASTORE` |
//! | Catalog | catalog name | `CATALOG` |
//! | Schema | `catalog.schema` (the UC `CREATE_TABLE` guard) | `SCHEMA` |
//! | Table | stable table UUID (the Delta `MODIFY` and table-read `SELECT` guards) | `TABLE` |
//!
//! # DDL requirements
//!
//! Unity Catalog semantics, restricted to the privileges the codebase models
//! ([`Privilege`]):
//!
//! - Acting inside a schema requires `USE_CATALOG` on its catalog, and acting
//!   inside a table additionally requires `USE_SCHEMA` on its schema.
//! - Ownership compiles to a `MANAGE` row, and `MANAGE` implies every privilege
//!   on the same object. The metastore compile is flat: a grant on a catalog
//!   does not imply privileges on its schemas or tables.
//! - A metastore administrator (`MANAGE` on `METASTORE`) satisfies every DDL
//!   requirement.
//!
//! # Table visibility (ADR-045 section 10.1)
//!
//! For an admitted caller `c` and table `t` in catalog `C` and schema `S`:
//!
//! - `browse(c, C)`: `BROWSE` on the metastore or on `C`;
//! - `gates(c, C, S)`: `USE_CATALOG` on `C` and `USE_SCHEMA` on `S`;
//! - `holds(c, t)`: `SELECT`, `MODIFY` or `MANAGE` on `t`;
//! - `visible(c, t) := browse(c, C) ∨ (gates(c, C, S) ∧ holds(c, t))`.
//!
//! Governed discovery additionally admits a direct table-level `BROWSE`
//! (`discoverable`). That grant is honored only by discovery, as the legacy
//! arm keeps it in release 1 (ADR-045 section 14.2); point reads and listings
//! do not honor it.
//!
//! Every denial is fail-closed: an absent principal, an unavailable or stale
//! permission view, or a missing allow row denies. Read callers map a denied
//! table to the same response as an absent one, so a hidden table is not
//! distinguishable from a missing one.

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

/// A securable named by a table requirement.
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

/// A denied table DDL decision.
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

/// The privileges a table DDL operation requires; every requirement must be met.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogAccess {
    requirements: Vec<Requirement>,
}

impl CatalogAccess {
    fn ddl(requirements: Vec<Requirement>) -> Self {
        Self { requirements }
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

    /// Update or drop a table: `USE_CATALOG`, `USE_SCHEMA`, and `MANAGE`
    /// (ownership) on the table.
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

    /// Update or drop a table that does not resolve: `USE_CATALOG` and
    /// `MANAGE` (ownership) on the parent schema.
    ///
    /// An absent table is authorized at its schema, so the authority's
    /// not-found outcome is reachable only by a principal that could manage
    /// the schema.
    #[must_use]
    pub fn manage_schema(catalog: &str, schema: &str) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(catalog), Privilege::UseCatalog),
            Self::requirement(Self::schema(catalog, schema), Privilege::Manage),
        ])
    }

    /// Returns the requirements.
    #[must_use]
    pub fn requirements(&self) -> &[Requirement] {
        &self.requirements
    }

    /// Evaluates this access for a principal against a compiled view.
    ///
    /// A metastore administrator satisfies every requirement.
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
        let decide = |securable: &Securable, privilege: Privilege| {
            let request = AuthzRequest::new(
                principal_id,
                securable.object_id(metastore_id),
                securable.object_type(),
                privilege,
            )
            .with_request_id(request_id);
            AuthzDecision::evaluate(&request, permissions)
        };

        let Some(denial) = self.requirements.iter().find_map(|requirement| {
            let decision = decide(&requirement.securable, requirement.privilege);
            (decision.outcome == DecisionOutcome::Deny).then(|| CatalogAccessDenial {
                reason_code: decision.reason_code,
                privilege: requirement.privilege,
                object_type: requirement.securable.object_type(),
            })
        }) else {
            return Ok(());
        };

        let admin = decide(&Securable::Metastore, Privilege::Manage);
        if admin.outcome == DecisionOutcome::Allow {
            return Ok(());
        }
        Err(denial)
    }
}

/// Table visibility for one admitted caller on one compiled view (ADR-045
/// section 10.1).
#[derive(Debug, Clone, Copy)]
pub struct TableVisibility<'a> {
    permissions: &'a CompiledPermissionSet,
    principal_id: &'a str,
    metastore_id: &'a str,
    request_id: &'a str,
}

impl<'a> TableVisibility<'a> {
    /// Creates the visibility evaluator for one caller on one view.
    #[must_use]
    pub const fn new(
        permissions: &'a CompiledPermissionSet,
        principal_id: &'a str,
        metastore_id: &'a str,
        request_id: &'a str,
    ) -> Self {
        Self {
            permissions,
            principal_id,
            metastore_id,
            request_id,
        }
    }

    fn allows(&self, securable: &Securable, privilege: Privilege) -> bool {
        let request = AuthzRequest::new(
            self.principal_id,
            securable.object_id(self.metastore_id),
            securable.object_type(),
            privilege,
        )
        .with_request_id(self.request_id);
        AuthzDecision::evaluate(&request, self.permissions).outcome == DecisionOutcome::Allow
    }

    /// `browse(c, C)`: `BROWSE` on the metastore or on the catalog. A metastore
    /// administrator's `MANAGE` implies `BROWSE` on the metastore.
    fn browse(&self, catalog: &str) -> bool {
        self.allows(&Securable::Metastore, Privilege::Manage)
            || self.allows(&Securable::Metastore, Privilege::Browse)
            || self.allows(&CatalogAccess::catalog(catalog), Privilege::Browse)
    }

    /// `gates(c, C, S)`: `USE_CATALOG` on the catalog and `USE_SCHEMA` on the
    /// schema.
    fn gates(&self, catalog: &str, schema: &str) -> bool {
        self.allows(&CatalogAccess::catalog(catalog), Privilege::UseCatalog)
            && self.allows(
                &CatalogAccess::schema(catalog, schema),
                Privilege::UseSchema,
            )
    }

    /// `holds(c, t)`: `SELECT`, `MODIFY` or `MANAGE` on the table.
    fn holds(&self, table_id: &str) -> bool {
        let table = Securable::Table {
            table_id: table_id.to_string(),
        };
        [Privilege::Select, Privilege::Modify, Privilege::Manage]
            .into_iter()
            .any(|privilege| self.allows(&table, privilege))
    }

    /// Whether a schema's table listing may be served: the caller can browse
    /// the catalog, or holds both usage gates. Each listed table is still
    /// filtered by [`Self::table_visible`].
    #[must_use]
    pub fn may_list(&self, catalog: &str, schema: &str) -> bool {
        self.browse(catalog) || self.gates(catalog, schema)
    }

    /// Whether a table is visible to the caller for point reads and listings.
    #[must_use]
    pub fn table_visible(&self, catalog: &str, schema: &str, table_id: &str) -> bool {
        self.browse(catalog) || (self.gates(catalog, schema) && self.holds(table_id))
    }

    /// Whether governed discovery shows the table: visible, or directly granted
    /// `BROWSE` on the table (legacy discovery grant, ADR-045 section 14.2).
    #[must_use]
    pub fn discoverable(&self, catalog: &str, schema: &str, table_id: &str) -> bool {
        self.table_visible(catalog, schema, table_id)
            || self.allows(
                &Securable::Table {
                    table_id: table_id.to_string(),
                },
                Privilege::Browse,
            )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arco_catalog::authz::compiler::CompiledPermissionRow;

    const METASTORE_ID: &str = "metastore_acme";
    const TABLE_ID: &str = "0190d6a4-0000-7000-8000-000000000001";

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

    fn visible<'a>(
        permissions: &'a CompiledPermissionSet,
        principal: &'a str,
    ) -> TableVisibility<'a> {
        TableVisibility::new(permissions, principal, METASTORE_ID, "req")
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
    fn manage_table_requires_the_stable_id_and_usage_gates() {
        let by_id = view(vec![
            row("alice", "main", "CATALOG", Privilege::UseCatalog),
            row("alice", "main.sales", "SCHEMA", Privilege::UseSchema),
            row("alice", TABLE_ID, "TABLE", Privilege::Manage),
        ]);
        let access = CatalogAccess::manage_table("main", "sales", TABLE_ID);
        assert!(
            access
                .evaluate(&by_id, "alice", METASTORE_ID, "req")
                .is_ok()
        );

        let other_table =
            CatalogAccess::manage_table("main", "sales", "0190d6a4-0000-7000-8000-000000000002");
        assert!(
            other_table
                .evaluate(&by_id, "alice", METASTORE_ID, "req")
                .is_err(),
            "a grant on one table must not authorize its sibling"
        );

        let no_usage = view(vec![row("alice", TABLE_ID, "TABLE", Privilege::Manage)]);
        assert!(
            access
                .evaluate(&no_usage, "alice", METASTORE_ID, "req")
                .is_err(),
            "table ownership without USE_CATALOG and USE_SCHEMA must deny"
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
            CatalogAccess::create_table("main", "sales"),
            CatalogAccess::manage_table("main", "sales", TABLE_ID),
            CatalogAccess::manage_schema("main", "sales"),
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
        let denial = CatalogAccess::create_table("main", "sales")
            .evaluate(&stale, "root", METASTORE_ID, "req")
            .expect_err("a stale view must deny closed");
        assert_eq!(denial.reason_code, "stale_projection");
    }

    #[test]
    fn point_read_visibility_needs_gates_and_a_table_holding() {
        let gated_reader = view(vec![
            row("alice", "main", "CATALOG", Privilege::UseCatalog),
            row("alice", "main.sales", "SCHEMA", Privilege::UseSchema),
            row("alice", TABLE_ID, "TABLE", Privilege::Select),
        ]);
        assert!(visible(&gated_reader, "alice").table_visible("main", "sales", TABLE_ID));

        let select_without_usage = view(vec![row("alice", TABLE_ID, "TABLE", Privilege::Select)]);
        assert!(
            !visible(&select_without_usage, "alice").table_visible("main", "sales", TABLE_ID),
            "SELECT without USE_SCHEMA is not visible (ADR-045 section 10.2)"
        );

        let owner_without_gates = view(vec![row("alice", TABLE_ID, "TABLE", Privilege::Manage)]);
        assert!(
            !visible(&owner_without_gates, "alice").table_visible("main", "sales", TABLE_ID),
            "table ownership without gates is not visible"
        );

        assert!(
            !visible(&gated_reader, "alice").table_visible(
                "main",
                "sales",
                "0190d6a4-0000-7000-8000-000000000002"
            ),
            "a grant on one table must not reveal its sibling"
        );
    }

    #[test]
    fn catalog_browse_shows_tables_without_usage_gates() {
        let browser = view(vec![row("alice", "main", "CATALOG", Privilege::Browse)]);
        let lens = visible(&browser, "alice");
        assert!(lens.table_visible("main", "sales", TABLE_ID));
        assert!(lens.may_list("main", "sales"));
        assert!(
            !visible(&browser, "alice").table_visible("other", "sales", TABLE_ID),
            "BROWSE on one catalog must not reveal another catalog"
        );
    }

    #[test]
    fn discovery_keeps_the_legacy_table_browse_grant_but_point_reads_do_not() {
        let table_browse = view(vec![row("alice", TABLE_ID, "TABLE", Privilege::Browse)]);
        let lens = visible(&table_browse, "alice");
        assert!(lens.discoverable("main", "sales", TABLE_ID));
        assert!(
            !lens.table_visible("main", "sales", TABLE_ID),
            "table-level BROWSE is a discovery-only grant in release 1"
        );
    }

    #[test]
    fn metastore_admin_is_visible_everywhere_and_listable() {
        let admin = view(vec![row(
            "root",
            METASTORE_ID,
            "METASTORE",
            Privilege::Manage,
        )]);
        let lens = visible(&admin, "root");
        assert!(lens.table_visible("anything", "any", TABLE_ID));
        assert!(lens.may_list("anything", "any"));
        assert!(lens.discoverable("anything", "any", TABLE_ID));
    }

    #[test]
    fn a_stale_view_denies_every_table_read_and_ddl() {
        let stale = CompiledPermissionSet::new(
            "event_1",
            "groups",
            false,
            vec![
                row("alice", "main", "CATALOG", Privilege::UseCatalog),
                row("alice", "main.sales", "SCHEMA", Privilege::UseSchema),
                row("alice", TABLE_ID, "TABLE", Privilege::Select),
            ],
        );
        let lens = visible(&stale, "alice");
        assert!(!lens.table_visible("main", "sales", TABLE_ID));
        assert!(!lens.may_list("main", "sales"));
        assert!(
            CatalogAccess::create_table("main", "sales")
                .evaluate(&stale, "alice", METASTORE_ID, "req")
                .is_err()
        );
    }
}
