//! Object-level privileges for catalog DDL and table metadata reads.
//!
//! The native (`/api/v1`) routes, the transaction service, the Unity Catalog
//! facade and the Iceberg REST routes share this one model, so the same
//! operation is authorized identically on every surface. Every check is evaluated with [`AuthzDecision::denial_reason`] over the
//! request scope's [`CompiledPermissionSet`], the output of the grant compiler
//! ([`crate::authz::compiler`]), so there is no second grant authority.
//!
//! # Securable identity
//!
//! Every securable is keyed by its stable ID (ADR-054), so a grant follows the
//! object through a rename and gives nothing on another object that gets its
//! name. A row that holds a catalog or schema name as its object ID matches
//! nothing. One grant authorizes one object on every route:
//!
//! | Securable | `object_id` | Object type |
//! |---|---|---|
//! | Metastore | `ControlPlaneScope::metastore_id()` | `METASTORE` |
//! | Catalog | stable catalog ID | `CATALOG` |
//! | Schema | stable schema ID | `SCHEMA` |
//! | Table | stable table UUID (the Delta `MODIFY` and table-read `SELECT` guards) | `TABLE` |
//!
//! A request names a catalog or schema. [`crate::CatalogAuthority::resolve_path`]
//! turns the names into an [`ObjectPath`] once, and the decision is made on its
//! IDs. A name that does not resolve has no ID and meets no requirement, so only
//! a metastore administrator learns that the object is absent.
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
//! - A change is addressed by name and decided on IDs, so its commit must check
//!   that the names still lead to those IDs:
//!   [`WriteOptions::with_expected_path`](crate::WriteOptions::with_expected_path)
//!   for the catalog and schema, [`crate::TableExpectation`] for a table.
//! - Dropping a catalog or schema with its contents needs `MANAGE` on that
//!   object only.
//! - The compiler of this arm ignores grants that name `CREATE_CATALOG` or
//!   `CREATE_SCHEMA`. Until it accepts them, `MANAGE` on the parent, or on the
//!   metastore, is what satisfies those requirements.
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
//! Governed discovery (`/extensions/tables`) keeps its verified predicate in
//! this slice: `BROWSE` or `SELECT` on the table, and the profile allowlist. It
//! does not apply the usage gates above, so that route's behavior is unchanged.

//! Every denial is fail-closed: an absent principal, an unavailable or stale
//! permission view, or a missing allow row denies. Read callers map a denied
//! table to the same response as an absent one, so a hidden table is not
//! distinguishable from a missing one.

use std::sync::Arc;

use crate::authz::compiler::CompiledPermissionSet;
use crate::authz::decision::{AuthzDecision, AuthzRequest};
use crate::authz::privileges::Privilege;
use crate::error::CatalogError;
use crate::writer::Table;

/// Object type of the metastore root securable.
pub const METASTORE_OBJECT_TYPE: &str = "METASTORE";
/// Object type of a catalog securable.
pub const CATALOG_OBJECT_TYPE: &str = "CATALOG";
/// Object type of a schema securable.
pub const SCHEMA_OBJECT_TYPE: &str = "SCHEMA";
/// Object type of a table securable.
pub const TABLE_OBJECT_TYPE: &str = "TABLE";

/// Returns the object ID that a schema had in grants before ADR-054.
///
/// No decision uses it. It identifies the schema that a historical, name-keyed
/// row was about.
///
/// It is `catalog.schema` unless a name holds a dot. Then the joined form would
/// be the same for `a` + `b.c` and `a.b` + `c`, so each name is escaped (`~` as
/// `~0`, `.` as `~1`) and `~~` joins them: `a~~b~1c` and `a~1b~~c`. The plain
/// form always holds a dot and the escaped form never does, so the ID of one
/// schema is never that of another, nor the plain joined name that a grant may
/// have been recorded under. Storage paths accept these characters, and an
/// event ID or a file name may hold an object ID.
#[must_use]
pub fn schema_object_id(catalog: &str, schema: &str) -> String {
    if !catalog.contains('.') && !schema.contains('.') {
        return format!("{catalog}.{schema}");
    }
    let escape = |name: &str| name.replace('~', "~0").replace('.', "~1");
    format!("{}~~{}", escape(catalog), escape(schema))
}

/// A securable named by a table requirement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Securable {
    /// The request scope's metastore root.
    Metastore,
    /// A catalog, keyed by its stable ID.
    Catalog {
        /// Stable catalog ID, or `None` when the name does not resolve.
        catalog_id: Option<String>,
    },
    /// A schema, keyed by its stable ID.
    Schema {
        /// Stable schema ID, or `None` when the name does not resolve.
        schema_id: Option<String>,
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

    /// Returns the securable's object ID within a metastore scope, or `None`
    /// for an object that does not exist.
    #[must_use]
    pub fn object_id<'a>(&'a self, metastore_id: &'a str) -> Option<&'a str> {
        match self {
            Self::Metastore => Some(metastore_id),
            Self::Catalog { catalog_id } => catalog_id.as_deref(),
            Self::Schema { schema_id } => schema_id.as_deref(),
            Self::Table { table_id } => Some(table_id),
        }
    }

    /// Why `principal_id` lacks `privilege` on this securable, or `None` when it
    /// holds it. Nobody holds a privilege on an object that does not exist, and
    /// the reason is the one of an object without a grant.
    fn denial_reason(
        &self,
        permissions: &CompiledPermissionSet,
        principal_id: &str,
        metastore_id: &str,
        request_id: &str,
        privilege: Privilege,
    ) -> Option<&'static str> {
        let Some(object_id) = self.object_id(metastore_id) else {
            return Some(if permissions.fresh {
                "absence_of_allow"
            } else {
                "stale_projection"
            });
        };
        let request = AuthzRequest::new(principal_id, object_id, self.object_type(), privilege)
            .with_request_id(request_id);
        AuthzDecision::denial_reason(&request, permissions)
    }
}

/// One step of an [`ObjectPath`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct PathObject {
    name: String,
    id: Option<String>,
}

/// A catalog, and optionally a schema in it, as a request names them, with the
/// stable IDs that the names led to on one catalog view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectPath {
    catalog: PathObject,
    schema: Option<PathObject>,
}

impl ObjectPath {
    /// The path of a catalog. `id` is `None` when the name does not resolve.
    #[must_use]
    pub fn catalog(name: impl Into<String>, id: Option<String>) -> Self {
        Self {
            catalog: PathObject {
                name: name.into(),
                id,
            },
            schema: None,
        }
    }

    /// The path of a schema in this catalog.
    #[must_use]
    pub fn with_schema(mut self, name: impl Into<String>, id: Option<String>) -> Self {
        self.schema = Some(PathObject {
            name: name.into(),
            id,
        });
        self
    }

    /// A path in a workspace without a catalog, where no name resolves.
    #[must_use]
    pub fn unresolved(catalog: &str, schema: Option<&str>) -> Self {
        Self::resolve((catalog, schema), [], [])
    }

    /// Resolves names on one legacy catalog snapshot.
    ///
    /// `catalogs` are names and IDs, `schemas` are names, IDs and catalog IDs. A
    /// schema from before catalogs had records has no catalog ID and belongs to
    /// `default`.
    pub(crate) fn resolve<'a>(
        (catalog, schema): (&str, Option<&str>),
        catalogs: impl IntoIterator<Item = (&'a str, &'a str)>,
        schemas: impl IntoIterator<Item = (&'a str, &'a str, Option<&'a str>)>,
    ) -> Self {
        let catalog_id = catalogs
            .into_iter()
            .find_map(|(name, id)| (name == catalog).then_some(id));
        let path = Self::catalog(catalog, catalog_id.map(str::to_string));
        let Some(schema) = schema else {
            return path;
        };
        let schema_id = schemas.into_iter().find_map(|(name, id, parent)| {
            let in_catalog = parent.map_or(catalog == "default", |id| catalog_id == Some(id));
            (name == schema && in_catalog).then(|| id.to_string())
        });
        path.with_schema(schema, schema_id)
    }

    /// The name of the catalog.
    #[must_use]
    pub fn catalog_name(&self) -> &str {
        &self.catalog.name
    }

    /// The name of the schema, if the path has one.
    #[must_use]
    pub fn schema_name(&self) -> Option<&str> {
        self.schema.as_ref().map(|schema| schema.name.as_str())
    }

    /// The catalog's stable ID, if its name resolved.
    #[must_use]
    pub fn catalog_id(&self) -> Option<&str> {
        self.catalog.id.as_deref()
    }

    /// The schema's stable ID, if the path has a schema whose name resolved.
    #[must_use]
    pub fn schema_id(&self) -> Option<&str> {
        self.schema.as_ref()?.id.as_deref()
    }

    /// Whether `table` is in this path's schema. A table that was read by name
    /// after the path was resolved may be in another schema that got the name.
    #[must_use]
    pub fn holds(&self, table: &Table) -> bool {
        self.schema_id() == Some(table.namespace_id.as_str())
    }

    /// The names whose current IDs [`Self::require_current`] compares.
    pub(crate) fn names(&self) -> (&str, Option<&str>) {
        let schema = self.schema.as_ref().map(|schema| schema.name.as_str());
        (&self.catalog.name, schema)
    }

    /// Requires that the names still lead to the objects that a change was
    /// authorized on. `current` resolves the same names on the state that the
    /// change commits on.
    ///
    /// A name that did not resolve constrains nothing: only a metastore
    /// administrator passes the check on one, and that right covers any object.
    ///
    /// # Errors
    ///
    /// Returns `NotFound` when an object is gone, and `PreconditionFailed` when
    /// another one has its name.
    pub(crate) fn require_current(&self, current: &Self) -> Result<(), CatalogError> {
        let objects = [
            ("catalog", Some(&self.catalog), Some(&current.catalog)),
            ("schema", self.schema.as_ref(), current.schema.as_ref()),
        ];
        for (entity, expected, current) in objects {
            let Some((expected, id)) =
                expected.and_then(|object| Some((object, object.id.as_ref()?)))
            else {
                continue;
            };
            match current.and_then(|object| object.id.as_ref()) {
                Some(current) if current == id => {}
                Some(_) => {
                    return Err(CatalogError::PreconditionFailed {
                        message: format!("{entity} identity changed after authorization"),
                    });
                }
                None => {
                    return Err(CatalogError::NotFound {
                        entity: entity.to_string(),
                        name: expected.name.clone(),
                    });
                }
            }
        }
        Ok(())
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

/// A denied catalog DDL decision.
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
    /// Reason for a mutation whose unmet requirement depends on name resolution.
    #[must_use]
    pub fn mutation_reason(&self) -> &'static str {
        match self.reason_code.as_str() {
            "stale_projection" => "authz_stale_projection",
            _ => "authz_absence_of_allow",
        }
    }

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

/// The privileges a catalog operation requires; every requirement must be met.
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

    fn catalog(path: &ObjectPath) -> Securable {
        Securable::Catalog {
            catalog_id: path.catalog_id().map(str::to_string),
        }
    }

    fn schema(path: &ObjectPath) -> Securable {
        Securable::Schema {
            schema_id: path.schema_id().map(str::to_string),
        }
    }

    fn table(table_id: &str) -> Securable {
        Securable::Table {
            table_id: table_id.to_string(),
        }
    }

    /// Create a catalog: `CREATE_CATALOG` on the metastore.
    #[must_use]
    pub fn create_catalog() -> Self {
        Self::ddl(vec![Self::requirement(
            Securable::Metastore,
            Privilege::CreateCatalog,
        )])
    }

    /// Alter, rename or drop a catalog: `MANAGE` (ownership) on the catalog.
    #[must_use]
    pub fn manage_catalog(path: &ObjectPath) -> Self {
        Self::ddl(vec![Self::requirement(
            Self::catalog(path),
            Privilege::Manage,
        )])
    }

    /// Rename a catalog: the requirements of [`Self::manage_catalog`], and
    /// `CREATE_CATALOG` on the metastore for the new name.
    #[must_use]
    pub fn rename_catalog(path: &ObjectPath) -> Self {
        let mut access = Self::manage_catalog(path);
        access
            .requirements
            .extend(Self::create_catalog().requirements);
        access
    }

    /// Create a schema: `USE_CATALOG` and `CREATE_SCHEMA` on the catalog.
    #[must_use]
    pub fn create_schema(path: &ObjectPath) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(path), Privilege::UseCatalog),
            Self::requirement(Self::catalog(path), Privilege::CreateSchema),
        ])
    }

    /// Adds the requirement of a request that sets or clears a storage root:
    /// `MANAGE` on the metastore, which governs storage.
    #[must_use]
    pub fn with_storage_root(mut self, changed: bool) -> Self {
        if changed {
            self.requirements
                .push(Self::requirement(Securable::Metastore, Privilege::Manage));
        }
        self
    }

    /// Create or register a table: `USE_CATALOG`, `USE_SCHEMA`, and
    /// `CREATE_TABLE` on the parent schema.
    #[must_use]
    pub fn create_table(path: &ObjectPath) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(path), Privilege::UseCatalog),
            Self::requirement(Self::schema(path), Privilege::UseSchema),
            Self::requirement(Self::schema(path), Privilege::CreateTable),
        ])
    }

    /// Update or drop a table: `USE_CATALOG`, `USE_SCHEMA`, and `MANAGE`
    /// (ownership) on the table.
    #[must_use]
    pub fn manage_table(path: &ObjectPath, table_id: &str) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(path), Privilege::UseCatalog),
            Self::requirement(Self::schema(path), Privilege::UseSchema),
            Self::requirement(Self::table(table_id), Privilege::Manage),
        ])
    }

    /// Rename a table inside its schema: the requirements of
    /// [`Self::manage_table`], and `CREATE_TABLE` on the schema for the new
    /// name.
    #[must_use]
    pub fn rename_table(path: &ObjectPath, table_id: &str) -> Self {
        let mut access = Self::manage_table(path, table_id);
        access.requirements.push(Self::requirement(
            Self::schema(path),
            Privilege::CreateTable,
        ));
        access
    }

    /// Commit table data or metadata: `USE_CATALOG`, `USE_SCHEMA`, and `MODIFY`
    /// on the table.
    #[must_use]
    pub fn commit_table(path: &ObjectPath, table_id: &str) -> Self {
        Self::table_by_id(Some(path), table_id, Privilege::Modify)
    }

    /// Use a table that the request names by ID: `USE_CATALOG`, `USE_SCHEMA`,
    /// and `privilege` on the table.
    ///
    /// `path` leads to its catalog and schema, or is `None` when no table has the
    /// ID. Then `privilege` on the ID is required alone, so only
    /// a holder of that grant learns that the table is gone.
    #[must_use]
    pub fn table_by_id(path: Option<&ObjectPath>, table_id: &str, privilege: Privilege) -> Self {
        let mut requirements = Vec::new();
        if let Some(path) = path {
            requirements.extend([
                Self::requirement(Self::catalog(path), Privilege::UseCatalog),
                Self::requirement(Self::schema(path), Privilege::UseSchema),
            ]);
        }
        requirements.push(Self::requirement(Self::table(table_id), privilege));
        Self::ddl(requirements)
    }

    /// Alter, rename or drop a schema, or change a table that does not
    /// resolve: `USE_CATALOG` and `MANAGE` (ownership) on the schema.
    ///
    /// An absent table is authorized at its schema, so the authority's
    /// not-found outcome is reachable only by a principal that could manage
    /// the schema.
    #[must_use]
    pub fn manage_schema(path: &ObjectPath) -> Self {
        Self::ddl(vec![
            Self::requirement(Self::catalog(path), Privilege::UseCatalog),
            Self::requirement(Self::schema(path), Privilege::Manage),
        ])
    }

    /// Rename a schema: the requirements of [`Self::manage_schema`], and
    /// `CREATE_SCHEMA` on its catalog for the new name, as for a catalog.
    #[must_use]
    pub fn rename_schema(path: &ObjectPath) -> Self {
        let mut access = Self::manage_schema(path);
        access
            .requirements
            .extend(Self::create_schema(path).requirements);
        access
    }

    /// Read a whole-workspace browser artifact (ADR-045 section 10.4).
    #[must_use]
    pub fn select_metastore() -> Self {
        Self::ddl(vec![Self::requirement(
            Securable::Metastore,
            Privilege::Select,
        )])
    }

    /// Act on a table whose identity is not known: `MANAGE` on the metastore,
    /// which satisfies every requirement here.
    #[must_use]
    pub fn manage_metastore() -> Self {
        Self::ddl(vec![Self::requirement(
            Securable::Metastore,
            Privilege::Manage,
        )])
    }

    /// Returns the requirements.
    #[must_use]
    pub fn requirements(&self) -> &[Requirement] {
        &self.requirements
    }

    /// Evaluates this access for a principal against a compiled view.
    ///
    /// A metastore administrator satisfies every requirement. An access without
    /// requirements is a programming error and admits nobody.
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
        let denial_reason = |securable: &Securable, privilege: Privilege| {
            securable.denial_reason(
                permissions,
                principal_id,
                metastore_id,
                request_id,
                privilege,
            )
        };

        if self.requirements.is_empty() {
            return Err(CatalogAccessDenial {
                reason_code: "absence_of_allow".to_owned(),
                privilege: Privilege::Manage,
                object_type: METASTORE_OBJECT_TYPE,
            });
        }
        let Some(denial) = self.requirements.iter().find_map(|requirement| {
            let reason_code = denial_reason(&requirement.securable, requirement.privilege)?;
            Some(CatalogAccessDenial {
                reason_code: reason_code.to_owned(),
                privilege: requirement.privilege,
                object_type: requirement.securable.object_type(),
            })
        }) else {
            return Ok(());
        };

        if denial_reason(&Securable::Metastore, Privilege::Manage).is_none() {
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
        securable
            .denial_reason(
                self.permissions,
                self.principal_id,
                self.metastore_id,
                self.request_id,
                privilege,
            )
            .is_none()
    }

    /// `browse(c, C)`: `BROWSE` on the metastore or on the catalog. A metastore
    /// administrator's `MANAGE` implies `BROWSE` on the metastore.
    fn browse(&self, path: &ObjectPath) -> bool {
        self.allows(&Securable::Metastore, Privilege::Manage)
            || self.allows(&Securable::Metastore, Privilege::Browse)
            || self.allows(&CatalogAccess::catalog(path), Privilege::Browse)
    }

    /// `gates(c, C, S)`: `USE_CATALOG` on the catalog and `USE_SCHEMA` on the
    /// schema.
    fn gates(&self, path: &ObjectPath) -> bool {
        self.allows(&CatalogAccess::catalog(path), Privilege::UseCatalog)
            && self.allows(&CatalogAccess::schema(path), Privilege::UseSchema)
    }

    /// `holds(c, t)`: `SELECT`, `MODIFY` or `MANAGE` on the table.
    fn holds(&self, table_id: &str) -> bool {
        let table = CatalogAccess::table(table_id);
        [Privilege::Select, Privilege::Modify, Privilege::Manage]
            .into_iter()
            .any(|privilege| self.allows(&table, privilege))
    }

    /// Whether the caller may see a catalog: it can browse it, or holds
    /// `USE_CATALOG`, `CREATE_SCHEMA` or `MANAGE` on it.
    #[must_use]
    pub fn catalog_visible(&self, path: &ObjectPath) -> bool {
        let object = CatalogAccess::catalog(path);
        self.browse(path)
            || [
                Privilege::UseCatalog,
                Privilege::CreateSchema,
                Privilege::Manage,
            ]
            .into_iter()
            .any(|privilege| self.allows(&object, privilege))
    }

    /// Whether the caller may see a schema: it can browse the catalog, or holds
    /// `USE_CATALOG` on the catalog and `USE_SCHEMA`, `CREATE_TABLE` or `MANAGE`
    /// on the schema.
    #[must_use]
    pub fn schema_visible(&self, path: &ObjectPath) -> bool {
        let object = CatalogAccess::schema(path);
        self.browse(path)
            || (self.allows(&CatalogAccess::catalog(path), Privilege::UseCatalog)
                && [
                    Privilege::UseSchema,
                    Privilege::CreateTable,
                    Privilege::Manage,
                ]
                .into_iter()
                .any(|privilege| self.allows(&object, privilege)))
    }

    /// Whether a schema's table listing may be served: the caller can browse
    /// the catalog, or holds both usage gates. Each listed table is still
    /// filtered by [`Self::table_visible`].
    #[must_use]
    pub fn may_list(&self, path: &ObjectPath) -> bool {
        self.browse(path) || self.gates(path)
    }

    /// Whether a table is visible to the caller for point reads and listings.
    /// A table outside the path's schema is not: the path does not decide on it.
    #[must_use]
    pub fn table_visible(&self, path: &ObjectPath, table: &Table) -> bool {
        path.holds(table) && (self.browse(path) || (self.gates(path) && self.holds(&table.id)))
    }

    /// Whether the caller may load the table's full metadata, storage fields
    /// and credentials: both usage gates, and `SELECT` or `MODIFY` on the
    /// table. `BROWSE` is not enough. A metastore administrator may.
    #[must_use]
    pub fn table_loadable(&self, path: &ObjectPath, table: &Table) -> bool {
        path.holds(table) && self.table_id_loadable(path, &table.id)
    }

    /// [`Self::table_loadable`] for the ID of a table that was in the path's schema
    /// and may be gone. So a caller without access to it does not learn which.
    #[must_use]
    pub fn table_id_loadable(&self, path: &ObjectPath, table_id: &str) -> bool {
        self.allows(&Securable::Metastore, Privilege::Manage)
            || (self.gates(path) && self.holds(table_id))
    }
}

/// One admitted caller on one compiled view, for a request that reads.
#[derive(Debug, Clone)]
pub struct CallerView {
    permissions: Arc<CompiledPermissionSet>,
    principal_id: String,
    metastore_id: String,
    request_id: String,
}

impl CallerView {
    /// Creates the view of `principal_id` in the metastore scope.
    #[must_use]
    pub fn new(
        permissions: Arc<CompiledPermissionSet>,
        principal_id: impl Into<String>,
        metastore_id: impl Into<String>,
        request_id: impl Into<String>,
    ) -> Self {
        Self {
            permissions,
            principal_id: principal_id.into(),
            metastore_id: metastore_id.into(),
            request_id: request_id.into(),
        }
    }

    /// Whether the caller meets every requirement of `access`.
    #[must_use]
    pub fn allows(&self, access: &CatalogAccess) -> bool {
        access
            .evaluate(
                &self.permissions,
                &self.principal_id,
                &self.metastore_id,
                &self.request_id,
            )
            .is_ok()
    }

    /// Whether the caller administers the metastore, which covers every object.
    #[must_use]
    pub fn is_administrator(&self) -> bool {
        self.tables()
            .allows(&Securable::Metastore, Privilege::Manage)
    }

    /// Whether the caller still has any right. A disabled principal has none, and
    /// so cannot have a request answered from its receipt (ADR-045 section 7.1).
    #[must_use]
    pub fn is_admitted(&self) -> bool {
        let mut rows = self.permissions.rows().iter();
        rows.any(|row| row.principal_id == self.principal_id)
    }

    /// The caller's table visibility.
    #[must_use]
    pub fn tables(&self) -> TableVisibility<'_> {
        TableVisibility::new(
            &self.permissions,
            &self.principal_id,
            &self.metastore_id,
            &self.request_id,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::authz::compiler::CompiledPermissionRow;

    const METASTORE_ID: &str = "metastore_acme";
    const TABLE_ID: &str = "0190d6a4-0000-7000-8000-000000000001";

    const CATALOG_ID: &str = "0190d6a4-0000-7000-8000-0000000000c1";
    const SCHEMA_ID: &str = "0190d6a4-0000-7000-8000-0000000000d1";

    /// The catalog `main` and its schema `sales`.
    fn sales() -> ObjectPath {
        ObjectPath::catalog("main", Some(CATALOG_ID.to_string()))
            .with_schema("sales", Some(SCHEMA_ID.to_string()))
    }

    fn table(id: &str) -> Table {
        Table {
            id: id.to_string(),
            namespace_id: SCHEMA_ID.to_string(),
            name: "orders".to_string(),
            description: None,
            location: None,
            format: None,
            table_type: None,
            properties: None,
            created_at: 1,
            updated_at: 1,
            owner_principal_id: None,
        }
    }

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

    fn allowed(access: &CatalogAccess, rows: Vec<CompiledPermissionRow>) -> bool {
        access
            .evaluate(&view(rows), "alice", METASTORE_ID, "req")
            .is_ok()
    }

    #[test]
    fn catalog_and_schema_ddl_needs_the_object_or_the_metastore() {
        let on = |id: &str, kind: &str, privilege| row("alice", id, kind, privilege);
        let manage_catalog = || on(CATALOG_ID, "CATALOG", Privilege::Manage);
        let admin = || on(METASTORE_ID, "METASTORE", Privilege::Manage);
        for access in [
            CatalogAccess::create_catalog(),
            CatalogAccess::manage_catalog(&sales()),
            CatalogAccess::create_schema(&sales()),
            CatalogAccess::manage_schema(&sales()),
            CatalogAccess::manage_catalog(&sales()).with_storage_root(true),
        ] {
            assert!(!allowed(&access, vec![]));
            assert!(!allowed(
                &access,
                vec![on("other", "CATALOG", Privilege::Manage)]
            ));
            assert!(allowed(&access, vec![admin()]));
        }
        assert!(allowed(
            &CatalogAccess::manage_catalog(&sales()),
            vec![manage_catalog()]
        ));
        assert!(allowed(
            &CatalogAccess::create_schema(&sales()),
            vec![manage_catalog()]
        ));
        assert!(!allowed(
            &CatalogAccess::create_schema(&sales()),
            vec![on(CATALOG_ID, "CATALOG", Privilege::UseCatalog)]
        ));
        // A catalog grant reaches neither the metastore nor the schemas.
        for access in [
            CatalogAccess::create_catalog(),
            CatalogAccess::manage_schema(&sales()),
            CatalogAccess::manage_catalog(&sales()).with_storage_root(true),
        ] {
            assert!(!allowed(&access, vec![manage_catalog()]));
        }
    }

    #[test]
    fn an_access_without_requirements_admits_nobody() {
        let empty = CatalogAccess {
            requirements: Vec::new(),
        };
        let admin = row("alice", METASTORE_ID, "METASTORE", Privilege::Manage);
        assert!(!allowed(&empty, vec![admin]));
    }

    #[test]
    fn a_table_named_by_id_needs_its_usage_unless_it_is_gone() {
        let modify = || row("alice", TABLE_ID, "TABLE", Privilege::Modify);
        let usage = || {
            [
                row("alice", CATALOG_ID, "CATALOG", Privilege::UseCatalog),
                row("alice", SCHEMA_ID, "SCHEMA", Privilege::UseSchema),
            ]
        };
        let live = CatalogAccess::table_by_id(Some(&sales()), TABLE_ID, Privilege::Modify);
        let gone = CatalogAccess::table_by_id(None, TABLE_ID, Privilege::Modify);
        let with_usage: Vec<_> = usage().into_iter().chain([modify()]).collect();
        assert!(allowed(&live, with_usage));
        assert!(!allowed(&live, vec![modify()]));
        assert!(!allowed(&live, usage().to_vec()));
        assert!(allowed(&gone, vec![modify()]));
        assert!(!allowed(&gone, usage().to_vec()));
    }

    #[test]
    fn every_schema_has_its_own_object_id() {
        let mut names = vec![String::new()];
        let mut all = Vec::new();
        for _ in 0..3 {
            names = names
                .iter()
                .flat_map(|name| ["a", ".", "~", "0", "1"].map(|part| format!("{name}{part}")))
                .collect();
            all.extend(names.clone());
        }
        let mut seen = std::collections::HashMap::new();
        for catalog in &all {
            for schema in &all {
                let id = schema_object_id(catalog, schema);
                let plain = format!("{catalog}.{schema}");
                if catalog.contains('.') || schema.contains('.') {
                    assert!(!id.contains('.'), "{id} may be a plain joined name");
                } else {
                    assert_eq!(id, plain, "names without a dot keep their ID");
                }
                let other = seen.insert(id.clone(), (catalog, schema));
                assert_eq!(other, None, "{id} also names {catalog} + {schema}");
            }
        }
        assert_eq!(schema_object_id("a", "b.c"), "a~~b~1c");
        assert_eq!(schema_object_id("a.b", "c"), "a~1b~~c");
    }

    #[test]
    fn rename_needs_the_table_and_creation_in_its_schema() {
        let base = || {
            vec![
                row("alice", CATALOG_ID, "CATALOG", Privilege::UseCatalog),
                row("alice", SCHEMA_ID, "SCHEMA", Privilege::UseSchema),
            ]
        };
        let access = CatalogAccess::rename_table(&sales(), TABLE_ID);
        let manage = row("alice", TABLE_ID, "TABLE", Privilege::Manage);
        let create = row("alice", SCHEMA_ID, "SCHEMA", Privilege::CreateTable);
        let with = |extra: &[CompiledPermissionRow]| {
            let mut rows = base();
            rows.extend_from_slice(extra);
            rows
        };
        assert!(!allowed(&access, with(std::slice::from_ref(&manage))));
        assert!(!allowed(&access, with(std::slice::from_ref(&create))));
        assert!(allowed(&access, with(&[manage, create])));
    }

    #[test]
    fn browse_shows_a_table_but_does_not_load_it() {
        let permissions = view(vec![row("alice", CATALOG_ID, "CATALOG", Privilege::Browse)]);
        let tables = visible(&permissions, "alice");
        assert!(tables.table_visible(&sales(), &table(TABLE_ID)));
        assert!(!tables.table_loadable(&sales(), &table(TABLE_ID)));
    }

    #[test]
    fn create_table_requires_parent_usage_and_create_table() {
        let access = CatalogAccess::create_table(&sales());
        let create_only = view(vec![row(
            "alice",
            SCHEMA_ID,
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
            row("alice", CATALOG_ID, "CATALOG", Privilege::UseCatalog),
            row("alice", SCHEMA_ID, "SCHEMA", Privilege::UseSchema),
            row("alice", SCHEMA_ID, "SCHEMA", Privilege::CreateTable),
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
            row("alice", CATALOG_ID, "CATALOG", Privilege::Manage),
            row("alice", SCHEMA_ID, "SCHEMA", Privilege::Manage),
        ]);
        assert!(
            CatalogAccess::create_table(&sales())
                .evaluate(&owner, "alice", METASTORE_ID, "req")
                .is_ok()
        );
        let catalog_owner_only = view(vec![row("alice", CATALOG_ID, "CATALOG", Privilege::Manage)]);
        assert!(
            CatalogAccess::manage_schema(&sales())
                .evaluate(&catalog_owner_only, "alice", METASTORE_ID, "req")
                .is_err(),
            "the metastore compile is flat: catalog ownership does not imply schema ownership"
        );
    }

    #[test]
    fn manage_table_requires_the_stable_id_and_usage_gates() {
        let by_id = view(vec![
            row("alice", CATALOG_ID, "CATALOG", Privilege::UseCatalog),
            row("alice", SCHEMA_ID, "SCHEMA", Privilege::UseSchema),
            row("alice", TABLE_ID, "TABLE", Privilege::Manage),
        ]);
        let access = CatalogAccess::manage_table(&sales(), TABLE_ID);
        assert!(
            access
                .evaluate(&by_id, "alice", METASTORE_ID, "req")
                .is_ok()
        );

        let other_table =
            CatalogAccess::manage_table(&sales(), "0190d6a4-0000-7000-8000-000000000002");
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
            CatalogAccess::create_table(&sales()),
            CatalogAccess::manage_table(&sales(), TABLE_ID),
            CatalogAccess::manage_schema(&sales()),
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
        let denial = CatalogAccess::create_table(&sales())
            .evaluate(&stale, "root", METASTORE_ID, "req")
            .expect_err("a stale view must deny closed");
        assert_eq!(denial.reason_code, "stale_projection");
    }

    #[test]
    fn point_read_visibility_needs_gates_and_a_table_holding() {
        let gated_reader = view(vec![
            row("alice", CATALOG_ID, "CATALOG", Privilege::UseCatalog),
            row("alice", SCHEMA_ID, "SCHEMA", Privilege::UseSchema),
            row("alice", TABLE_ID, "TABLE", Privilege::Select),
        ]);
        assert!(visible(&gated_reader, "alice").table_visible(&sales(), &table(TABLE_ID)));

        let select_without_usage = view(vec![row("alice", TABLE_ID, "TABLE", Privilege::Select)]);
        assert!(
            !visible(&select_without_usage, "alice").table_visible(&sales(), &table(TABLE_ID)),
            "SELECT without USE_SCHEMA is not visible (ADR-045 section 10.2)"
        );

        let owner_without_gates = view(vec![row("alice", TABLE_ID, "TABLE", Privilege::Manage)]);
        assert!(
            !visible(&owner_without_gates, "alice").table_visible(&sales(), &table(TABLE_ID)),
            "table ownership without gates is not visible"
        );

        assert!(
            !visible(&gated_reader, "alice")
                .table_visible(&sales(), &table("0190d6a4-0000-7000-8000-000000000002")),
            "a grant on one table must not reveal its sibling"
        );
    }

    #[test]
    fn catalog_browse_shows_tables_without_usage_gates() {
        let browser = view(vec![row("alice", CATALOG_ID, "CATALOG", Privilege::Browse)]);
        let lens = visible(&browser, "alice");
        assert!(lens.table_visible(&sales(), &table(TABLE_ID)));
        assert!(lens.may_list(&sales()));
        let other = ObjectPath::catalog("other", Some("other-id".to_string()))
            .with_schema("sales", Some(SCHEMA_ID.to_string()));
        assert!(
            !visible(&browser, "alice").table_visible(&other, &table(TABLE_ID)),
            "BROWSE on one catalog must not reveal another catalog"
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
        assert!(lens.table_visible(&sales(), &table(TABLE_ID)));
        assert!(lens.may_list(&sales()));
        assert!(lens.may_list(&ObjectPath::unresolved("anything", Some("any"))));
    }

    /// A table that was read from another schema than the path's is not shown.
    #[test]
    fn a_table_outside_the_path_is_hidden() {
        let admin = view(vec![row(
            "root",
            METASTORE_ID,
            "METASTORE",
            Privilege::Manage,
        )]);
        let replaced = ObjectPath::catalog("lake", Some(CATALOG_ID.to_string()))
            .with_schema("sales", Some("replacement".to_string()));
        assert!(!visible(&admin, "root").table_visible(&replaced, &table(TABLE_ID)));
    }

    /// No grant covers a name that does not resolve, also not one recorded on
    /// the name.
    #[test]
    fn a_name_that_does_not_resolve_is_for_the_administrator() {
        let absent = ObjectPath::unresolved("lake", Some("sales"));
        let by_name = ["lake", "lake.sales", ""]
            .into_iter()
            .flat_map(|id| {
                [
                    row("alice", id, "CATALOG", Privilege::Manage),
                    row("alice", id, "SCHEMA", Privilege::Manage),
                    row("alice", id, "SCHEMA", Privilege::CreateTable),
                ]
            })
            .collect::<Vec<_>>();
        let admin = || row("alice", METASTORE_ID, "METASTORE", Privilege::Manage);
        for access in [
            CatalogAccess::manage_catalog(&absent),
            CatalogAccess::rename_catalog(&absent),
            CatalogAccess::create_schema(&absent),
            CatalogAccess::manage_schema(&absent),
            CatalogAccess::rename_schema(&absent),
            CatalogAccess::create_table(&absent),
        ] {
            assert!(!allowed(&access, by_name.clone()), "{access:?}");
            assert!(allowed(&access, vec![admin()]), "{access:?}");
        }
    }

    #[test]
    fn a_path_admits_only_the_objects_it_was_resolved_to() {
        let path = |catalog: Option<&str>, schema: Option<&str>| {
            ObjectPath::catalog("lake", catalog.map(str::to_string))
                .with_schema("sales", schema.map(str::to_string))
        };
        let expected = path(Some("c1"), Some("s1"));
        assert!(expected.require_current(&expected).is_ok());
        for current in [
            path(Some("c2"), Some("s1")),
            path(Some("c1"), Some("s2")),
            path(Some("c2"), None),
        ] {
            assert!(matches!(
                expected.require_current(&current),
                Err(CatalogError::PreconditionFailed { .. })
            ));
        }
        for current in [path(None, None), path(Some("c1"), None)] {
            assert!(matches!(
                expected.require_current(&current),
                Err(CatalogError::NotFound { .. })
            ));
        }
        // What did not resolve is not compared, and the rest still is.
        assert!(path(None, None).require_current(&expected).is_ok());
        let missing_schema = path(Some("c1"), None);
        assert!(missing_schema.require_current(&expected).is_ok());
        assert!(
            missing_schema
                .require_current(&path(Some("c2"), None))
                .is_err()
        );
    }

    #[test]
    fn a_stale_view_denies_every_table_read_and_ddl() {
        let stale = CompiledPermissionSet::new(
            "event_1",
            "groups",
            false,
            vec![
                row("alice", CATALOG_ID, "CATALOG", Privilege::UseCatalog),
                row("alice", SCHEMA_ID, "SCHEMA", Privilege::UseSchema),
                row("alice", TABLE_ID, "TABLE", Privilege::Select),
                row("alice", METASTORE_ID, "METASTORE", Privilege::Select),
            ],
        );
        assert!(
            CatalogAccess::select_metastore()
                .evaluate(&stale, "alice", METASTORE_ID, "req")
                .is_err()
        );
        let lens = visible(&stale, "alice");
        assert!(!lens.table_visible(&sales(), &table(TABLE_ID)));
        assert!(!lens.may_list(&sales()));
        assert!(
            CatalogAccess::create_table(&sales())
                .evaluate(&stale, "alice", METASTORE_ID, "req")
                .is_err()
        );
    }
}
