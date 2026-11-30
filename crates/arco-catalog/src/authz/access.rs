//! Operation requirements (ADR-045 section 3.6).
//!
//! Each [`CatalogOperation`] maps to [`Requirements`]: privileges that must
//! *all* hold on named levels of the operation's subject chain, and the
//! admissions the operation needs:
//!
//! - **server-managed placement**: the caller supplies no location, and the
//!   server derives the placement from the schema's or catalog's approved
//!   managed root ([`managed_placement`]);
//! - **placement admission**: a client-supplied location must resolve to an
//!   approved governed placement ([`admit_placement`]);
//! - **source admission**: registration's metadata location, and every
//!   location the metadata declares, must lie under the admitted placement
//!   ([`admit_source`]);
//! - an active, bound new owner for a transfer.
//!
//! `MANAGE` never confers creation, data or storage (D2, D14). A metastore
//! `MANAGE` holder satisfies management requirements throughout the
//! metastore, because `MANAGE` applies to descendants, but must grant itself a
//! creation privilege to create inside another principal's catalog.
//!
//! This module replaces the requirement constructors of PR #509
//! (`crates/arco-uc/src/catalog_access.rs`), rewritten for typed chains and the
//! V2 rule.

use arco_core::ControlPlaneScope;

use crate::metastore::events::{LifecycleState, ManagedRootRecord};
use crate::storage_governance::path_normalization::GovernedPath;

use super::decision::ChainRule;
use super::privileges::Privilege;
use super::securable::{SecurableChain, SecurableRef, SecurableType};
use super::visibility::Verb;

/// Alter, rename or drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManageVerb {
    /// Alter.
    Alter,
    /// Rename.
    Rename,
    /// Drop.
    Drop,
}

/// How a new table's location is chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TablePlacement {
    /// The caller supplies no location; the server derives and binds it.
    ServerManaged,
    /// The caller supplies a location.
    ClientLocation,
}

/// A field changed by a table update. One update that changes several fields
/// must meet the requirement of every field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum UpdateField {
    /// The comment.
    Comment,
    /// Columns.
    Columns,
    /// Properties that carry no location.
    Properties,
    /// Location-bearing properties.
    StorageProperties,
    /// The location.
    Location,
    /// The name, which may move the table to another schema.
    Name,
    /// The owner.
    Owner,
}

/// Credential access requested from a mint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CredentialAccess {
    /// Read credentials.
    Read,
    /// Read-write credentials.
    Write,
}

/// Catalog operations (ADR-045 section 3.6).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogOperation {
    /// Create a catalog. The subject is the metastore.
    CreateCatalog {
        /// Whether the request names a custom storage root.
        custom_storage_root: bool,
    },
    /// Alter, rename or drop a catalog. The subject is the catalog.
    ManageCatalog(ManageVerb),
    /// Create a schema. The subject is the parent catalog.
    CreateSchema {
        /// Whether the request names a custom storage root.
        custom_storage_root: bool,
    },
    /// Alter, rename or drop a schema. The subject is the schema.
    ManageSchema(ManageVerb),
    /// Create a table. The subject is the parent schema.
    CreateTable {
        /// How the location is chosen.
        placement: TablePlacement,
        /// The table ID the server pre-minted for the new table. Server-managed
        /// placement admission requires it and binds the placement to it.
        table_id: Option<String>,
    },
    /// Register existing files. The subject is the parent schema, or the
    /// replaced table with `overwrite`.
    RegisterTable {
        /// Whether an existing table is replaced.
        overwrite: bool,
    },
    /// Update a table, possibly changing several fields at once. The subject
    /// is the table.
    UpdateTable {
        /// The changed fields.
        fields: Vec<UpdateField>,
    },
    /// Drop a table. The subject is the table.
    DropTable,
    /// Rename a table. The subject is the table, and the destination is the
    /// destination schema.
    RenameTable,
    /// Transfer ownership of the subject.
    TransferOwnership,
    /// Commit table data or metadata. The subject is the table.
    CommitTable,
    /// Load full metadata, or any response with storage fields. The subject is
    /// the table.
    LoadTable,
    /// Get descriptive metadata of the subject.
    GetDescriptive,
    /// List the subject's children.
    List,
    /// Read the subject's permissions.
    ReadPermissions,
    /// Patch the subject's permissions.
    PatchPermissions,
    /// Vend or re-mint table credentials (ADR-045 section 11). The subject is
    /// the table. Visibility only classifies the response; the gates and the
    /// data privilege are checked as requirements of their own, because
    /// `BROWSE` makes a table visible without usage.
    MintCredentials {
        /// Requested access.
        access: CredentialAccess,
    },
    /// Read whole-workspace snapshot artifacts. The subject is the metastore.
    WorkspaceSnapshotArtifacts,
    /// Storage governance. The subject is the metastore.
    StorageGovernance,
}

impl CatalogOperation {
    /// The server-managed creation of a child of `kind`, if `kind` can be
    /// created.
    #[must_use]
    pub const fn create_child(kind: SecurableType) -> Option<Self> {
        match kind {
            SecurableType::Catalog => Some(Self::CreateCatalog {
                custom_storage_root: false,
            }),
            SecurableType::Schema => Some(Self::CreateSchema {
                custom_storage_root: false,
            }),
            SecurableType::Table => Some(Self::CreateTable {
                placement: TablePlacement::ServerManaged,
                table_id: None,
            }),
            _ => None,
        }
    }

    /// The operation's disclosure verb.
    #[must_use]
    pub fn verb(&self) -> Verb {
        match self {
            Self::CreateCatalog { .. } | Self::CreateSchema { .. } | Self::CreateTable { .. } => {
                Verb::Create
            }
            Self::RegisterTable { .. } => Verb::Register,
            Self::ManageCatalog(verb) | Self::ManageSchema(verb) => match verb {
                ManageVerb::Alter => Verb::Alter,
                ManageVerb::Rename => Verb::Rename,
                ManageVerb::Drop => Verb::Drop,
            },
            Self::UpdateTable { .. } | Self::StorageGovernance => Verb::Alter,
            Self::DropTable => Verb::Drop,
            Self::RenameTable => Verb::Rename,
            Self::TransferOwnership => Verb::Transfer,
            Self::CommitTable => Verb::Commit,
            Self::PatchPermissions => Verb::GrantChange,
            Self::MintCredentials {
                access: CredentialAccess::Write,
            } => Verb::ReadWriteCredentials,
            Self::MintCredentials {
                access: CredentialAccess::Read,
            } => Verb::UcReadCredentials,
            Self::LoadTable => Verb::IcebergLoad,
            Self::GetDescriptive | Self::ReadPermissions => Verb::Get,
            Self::List => Verb::List,
            Self::WorkspaceSnapshotArtifacts => Verb::BrowserUrlMint,
        }
    }

    /// A short stable operation name for evidence and audit.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::CreateCatalog { .. } => "create_catalog",
            Self::ManageCatalog(_) => "manage_catalog",
            Self::CreateSchema { .. } => "create_schema",
            Self::ManageSchema(_) => "manage_schema",
            Self::CreateTable { .. } => "create_table",
            Self::RegisterTable { .. } => "register_table",
            Self::UpdateTable { .. } => "update_table",
            Self::DropTable => "drop_table",
            Self::RenameTable => "rename_table",
            Self::TransferOwnership => "transfer_ownership",
            Self::CommitTable => "commit_table",
            Self::LoadTable => "load_table",
            Self::GetDescriptive => "get_descriptive",
            Self::List => "list",
            Self::ReadPermissions => "read_permissions",
            Self::PatchPermissions => "patch_permissions",
            Self::MintCredentials { .. } => "mint_credentials",
            Self::WorkspaceSnapshotArtifacts => "workspace_snapshot_artifacts",
            Self::StorageGovernance => "storage_governance",
        }
    }

    /// The operation's requirements.
    // One arm per row of the ADR-045 section 3.6 table keeps the table
    // reviewable in one place.
    #[allow(clippy::too_many_lines)]
    #[must_use]
    pub fn requirements(&self) -> Requirements {
        use Privilege as P;
        use SecurableType as T;
        let usage_to_schema = [
            at(T::Catalog, &[P::UseCatalog]),
            at(T::Schema, &[P::UseSchema]),
        ];
        let mut requirements = Requirements::subject(match self {
            Self::CreateCatalog { .. }
            | Self::WorkspaceSnapshotArtifacts
            | Self::StorageGovernance => Some(T::Metastore),
            Self::ManageCatalog(_) | Self::CreateSchema { .. } => Some(T::Catalog),
            Self::ManageSchema(_)
            | Self::CreateTable { .. }
            | Self::RegisterTable { overwrite: false } => Some(T::Schema),
            Self::RegisterTable { overwrite: true }
            | Self::UpdateTable { .. }
            | Self::DropTable
            | Self::RenameTable
            | Self::CommitTable
            | Self::LoadTable
            | Self::MintCredentials { .. } => Some(T::Table),
            Self::TransferOwnership
            | Self::GetDescriptive
            | Self::List
            | Self::ReadPermissions
            | Self::PatchPermissions => None,
        });
        match self {
            Self::CreateCatalog {
                custom_storage_root,
            } => {
                requirements.require(at(T::Metastore, &[P::CreateCatalog]));
                if *custom_storage_root {
                    requirements.require(at(T::Metastore, &[P::Manage]));
                }
            }
            Self::ManageCatalog(_) => requirements.require(at(T::Catalog, &[P::Manage])),
            Self::CreateSchema {
                custom_storage_root,
            } => {
                requirements.require(at(T::Catalog, &[P::UseCatalog]));
                requirements.require(at(T::Catalog, &[P::CreateSchema]));
                if *custom_storage_root {
                    requirements.require(at(T::Metastore, &[P::Manage]));
                }
            }
            Self::ManageSchema(_) => {
                requirements.require(at(T::Catalog, &[P::UseCatalog]));
                requirements.require(at(T::Schema, &[P::Manage]));
            }
            Self::CreateTable { placement, .. } => {
                requirements.extend(usage_to_schema);
                requirements.require(at(T::Schema, &[P::CreateTable]));
                match placement {
                    TablePlacement::ServerManaged => {
                        requirements.server_managed_placement = true;
                        requirements.admit(AdmissionCheck::ServerManagedPlacement);
                    }
                    TablePlacement::ClientLocation => {
                        requirements.require(at(T::Metastore, &[P::Manage]));
                        requirements.admit(AdmissionCheck::Placement);
                    }
                }
            }
            Self::RegisterTable { overwrite } => {
                requirements.extend(usage_to_schema);
                requirements.require(at(T::Schema, &[P::CreateTable]));
                requirements.require(at(T::Metastore, &[P::Manage]));
                requirements.admit(AdmissionCheck::Placement);
                requirements.admit(AdmissionCheck::Source);
                if *overwrite {
                    requirements.require(at(T::Table, &[P::Manage]));
                }
            }
            Self::UpdateTable { fields } => {
                requirements.extend(usage_to_schema);
                requirements.require(at(T::Table, &[P::Manage]));
                for field in fields {
                    match field {
                        UpdateField::Comment | UpdateField::Columns | UpdateField::Properties => {}
                        UpdateField::StorageProperties | UpdateField::Location => {
                            requirements.admit(AdmissionCheck::Placement);
                        }
                        UpdateField::Name => {
                            requirements.require(Requirement {
                                anchor: Anchor::Destination(T::Schema),
                                any_of: &[P::CreateTable],
                            });
                            requirements.needs_destination = true;
                        }
                        UpdateField::Owner => requirements.admit(AdmissionCheck::ActiveNewOwner),
                    }
                }
            }
            Self::DropTable => {
                requirements.extend(usage_to_schema);
                requirements.require(at(T::Table, &[P::Manage]));
            }
            Self::RenameTable => {
                return Self::UpdateTable {
                    fields: vec![UpdateField::Name],
                }
                .requirements();
            }
            Self::TransferOwnership => {
                requirements.require(Requirement {
                    anchor: Anchor::Target,
                    any_of: &[P::Manage],
                });
                requirements.admit(AdmissionCheck::ActiveNewOwner);
            }
            Self::CommitTable => {
                requirements.extend(usage_to_schema);
                requirements.require(at(T::Table, &[P::Modify]));
            }
            Self::LoadTable => {
                requirements.extend(usage_to_schema);
                requirements.require(at(T::Table, &[P::Select, P::Modify]));
            }
            Self::GetDescriptive | Self::List => {}
            Self::ReadPermissions | Self::PatchPermissions => requirements.require(Requirement {
                anchor: Anchor::Target,
                any_of: &[P::Manage],
            }),
            Self::MintCredentials { access } => {
                requirements.extend(usage_to_schema);
                requirements.require(at(
                    T::Table,
                    match access {
                        CredentialAccess::Read => &[P::Select],
                        CredentialAccess::Write => &[P::Modify],
                    },
                ));
                requirements.admit(AdmissionCheck::Placement);
                requirements.admit(AdmissionCheck::ProfileAllowlist);
            }
            // `SELECT` granted on the metastore: every table below it.
            Self::WorkspaceSnapshotArtifacts => requirements.require(at(T::Table, &[P::Select])),
            Self::StorageGovernance => requirements.require(at(T::Metastore, &[P::Manage])),
        }
        requirements
    }
}

const fn at(level: SecurableType, any_of: &'static [Privilege]) -> Requirement {
    Requirement {
        anchor: Anchor::Subject(level),
        any_of,
    }
}

/// Where a requirement is checked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Anchor {
    /// The subject chain's element of this type. A type below the subject's
    /// target means every table (or schema) below it, so `SELECT` at
    /// `Subject(Table)` on a metastore subject is metastore `SELECT`.
    Subject(SecurableType),
    /// The subject's target, whatever its type.
    Target,
    /// The destination chain's element of this type.
    Destination(SecurableType),
}

/// One requirement: at least one of `any_of` must be held at `anchor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Requirement {
    /// Where the privilege must be held.
    pub anchor: Anchor,
    /// Acceptable privileges.
    pub any_of: &'static [Privilege],
}

/// Admissions beyond privileges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AdmissionCheck {
    /// The server derived the placement from an approved managed root
    /// ([`managed_placement`]), and the caller supplied no placement of its
    /// own.
    ServerManagedPlacement,
    /// A location must resolve to an approved governed placement.
    Placement,
    /// Registration's source locations must lie under the admitted placement.
    Source,
    /// The new owner must be an active, eligible, bound principal.
    ActiveNewOwner,
    /// The governed-read profile allowlist must admit the request.
    ProfileAllowlist,
}

/// An unmet requirement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnmetRequirement {
    /// The requirement.
    pub requirement: Requirement,
    /// The securable it was checked on, if the anchor resolved to one.
    pub securable: Option<SecurableRef>,
}

impl UnmetRequirement {
    /// The internal reason code, such as `requires_USE_CATALOG_on_CATALOG`.
    #[must_use]
    pub fn reason(&self) -> String {
        let privileges = self
            .requirement
            .any_of
            .iter()
            .map(|privilege| privilege.as_str())
            .collect::<Vec<_>>()
            .join("_or_");
        let level = match self.requirement.anchor {
            Anchor::Subject(level) | Anchor::Destination(level) => level.as_str(),
            Anchor::Target => self
                .securable
                .as_ref()
                .map_or("TARGET", |securable| securable.securable_type().as_str()),
        };
        format!("requires_{privileges}_on_{level}")
    }
}

/// The requirements of one operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requirements {
    subject: Option<SecurableType>,
    privileges: Vec<Requirement>,
    admissions: Vec<AdmissionCheck>,
    needs_destination: bool,
    server_managed_placement: bool,
}

impl Requirements {
    const fn subject(subject: Option<SecurableType>) -> Self {
        Self {
            subject,
            privileges: Vec::new(),
            admissions: Vec::new(),
            needs_destination: false,
            server_managed_placement: false,
        }
    }

    fn require(&mut self, requirement: Requirement) {
        if !self.privileges.contains(&requirement) {
            self.privileges.push(requirement);
        }
    }

    fn extend(&mut self, requirements: impl IntoIterator<Item = Requirement>) {
        for requirement in requirements {
            self.require(requirement);
        }
    }

    fn admit(&mut self, admission: AdmissionCheck) {
        if !self.admissions.contains(&admission) {
            self.admissions.push(admission);
        }
    }

    /// The privilege requirements, every one of which must hold.
    #[must_use]
    pub fn requirements(&self) -> &[Requirement] {
        &self.privileges
    }

    /// The admissions the operation needs.
    #[must_use]
    pub fn admissions(&self) -> &[AdmissionCheck] {
        &self.admissions
    }

    /// The subject's required type, or `None` when any type is accepted.
    #[must_use]
    pub const fn subject_type(&self) -> Option<SecurableType> {
        self.subject
    }

    /// Whether the operation needs a destination chain (a rename).
    #[must_use]
    pub const fn needs_destination(&self) -> bool {
        self.needs_destination
    }

    /// The securable type a destination chain must resolve to, when the
    /// operation needs one: a rename's destination is always a schema.
    #[must_use]
    pub const fn destination_type(&self) -> Option<SecurableType> {
        if self.needs_destination {
            Some(SecurableType::Schema)
        } else {
            None
        }
    }

    /// Whether the server derives the placement, so the caller must supply no
    /// location.
    #[must_use]
    pub const fn server_managed_placement(&self) -> bool {
        self.server_managed_placement
    }

    /// Whether `subject` has the type the operation acts on.
    #[must_use]
    pub fn subject_matches(&self, subject: &SecurableChain) -> bool {
        self.subject
            .is_none_or(|subject_type| subject.target_type() == subject_type)
    }

    /// The first requirement the caller does not meet, if any.
    #[must_use]
    pub fn unmet(
        &self,
        rule: &ChainRule<'_>,
        subject: &SecurableChain,
        destination: Option<&SecurableChain>,
    ) -> Option<UnmetRequirement> {
        self.privileges.iter().find_map(|requirement| {
            let (chain, level) = match requirement.anchor {
                Anchor::Subject(level) => (Some(subject), Some(level)),
                Anchor::Target => (Some(subject), None),
                // A destination must be exactly a securable of that type:
                // never a container whose grants would cover it from above.
                Anchor::Destination(level) => (
                    destination.filter(|destination| destination.target_type() == level),
                    Some(level),
                ),
            };
            let held = chain.is_some_and(|chain| {
                requirement.any_of.iter().any(|&privilege| {
                    level
                        .map_or_else(
                            || rule.holds(chain, privilege),
                            |level| rule.holds_at(chain, level, privilege),
                        )
                        .is_some()
                })
            });
            (!held).then(|| UnmetRequirement {
                requirement: *requirement,
                securable: chain.and_then(|chain| {
                    level.map_or_else(
                        || Some(chain.target_ref().clone()),
                        |level| {
                            chain
                                .element(level)
                                .map(|element| element.securable().clone())
                        },
                    )
                }),
            })
        })
    }
}

/// Why an admission failed. The reasons are internal (audit only).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AdmissionFailure {
    /// No placement evidence was supplied.
    #[error("placement_missing")]
    PlacementMissing,
    /// The location or placement is not a governed path.
    #[error("placement_not_governed")]
    PlacementNotGoverned,
    /// The location is outside the approved placement.
    #[error("location_outside_placement")]
    LocationOutsidePlacement,
    /// No approved managed root exists for server-managed placement.
    #[error("managed_root_unavailable")]
    ManagedRootUnavailable,
    /// A server-managed create has no server-derived placement.
    #[error("managed_placement_missing")]
    ManagedPlacementMissing,
    /// A server-managed create carries a caller-supplied placement.
    #[error("client_placement_on_managed_create")]
    ClientPlacementOnManagedCreate,
    /// The server-derived placement was derived for another schema.
    #[error("managed_placement_schema_mismatch")]
    ManagedPlacementSchemaMismatch,
    /// A server-managed create names no pre-minted table ID.
    #[error("managed_table_id_missing")]
    ManagedTableIdMissing,
    /// The server-derived placement was derived for another table.
    #[error("managed_placement_table_mismatch")]
    ManagedPlacementTableMismatch,
    /// An approved root is not the configured managed root of the schema or
    /// catalog it is used for.
    #[error("managed_root_not_associated")]
    ManagedRootNotAssociated,
    /// The placement's approved root belongs to another tenant or workspace
    /// than the request.
    #[error("managed_placement_scope_mismatch")]
    ManagedPlacementScopeMismatch,
    /// No source evidence was supplied.
    #[error("source_missing")]
    SourceMissing,
    /// The source metadata location is outside the admitted placement.
    #[error("source_outside_placement")]
    SourceOutsidePlacement,
    /// A location the metadata declares is outside the admitted placement.
    #[error("declared_location_outside_placement")]
    DeclaredLocationOutsidePlacement,
    /// No new owner was named.
    #[error("new_owner_missing")]
    NewOwnerMissing,
    /// The new owner failed principal admission.
    #[error("new_owner_not_admitted")]
    NewOwnerNotAdmitted,
    /// The governed-read profile allowlist does not admit the request.
    #[error("profile_not_admitted")]
    ProfileNotAdmitted,
}

impl AdmissionFailure {
    /// The stable internal reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::PlacementMissing => "placement_missing",
            Self::PlacementNotGoverned => "placement_not_governed",
            Self::LocationOutsidePlacement => "location_outside_placement",
            Self::ManagedRootUnavailable => "managed_root_unavailable",
            Self::ManagedPlacementMissing => "managed_placement_missing",
            Self::ClientPlacementOnManagedCreate => "client_placement_on_managed_create",
            Self::ManagedPlacementSchemaMismatch => "managed_placement_schema_mismatch",
            Self::ManagedTableIdMissing => "managed_table_id_missing",
            Self::ManagedPlacementTableMismatch => "managed_placement_table_mismatch",
            Self::ManagedRootNotAssociated => "managed_root_not_associated",
            Self::ManagedPlacementScopeMismatch => "managed_placement_scope_mismatch",
            Self::SourceMissing => "source_missing",
            Self::SourceOutsidePlacement => "source_outside_placement",
            Self::DeclaredLocationOutsidePlacement => "declared_location_outside_placement",
            Self::NewOwnerMissing => "new_owner_missing",
            Self::NewOwnerNotAdmitted => "new_owner_not_admitted",
            Self::ProfileNotAdmitted => "profile_not_admitted",
        }
    }
}

/// A location and the approved governed placement it resolved to.
///
/// The resolution and governed-location validation happen in the
/// storage-governance layer; admission checks that the location lies under the
/// placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlacementEvidence {
    /// The requested or bound location.
    pub location: String,
    /// The approved governed placement root.
    pub approved_placement: String,
}

/// Source locations of a registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceEvidence {
    /// The metadata location, checked before it is opened.
    pub metadata_location: String,
    /// Every location the metadata declares. Registration does not open
    /// manifests or data files.
    pub declared_locations: Vec<String>,
}

fn governed(raw: &str) -> Result<GovernedPath, AdmissionFailure> {
    GovernedPath::parse(raw).map_err(|_| AdmissionFailure::PlacementNotGoverned)
}

/// Placement admission: the location lies under its approved governed
/// placement.
///
/// # Errors
///
/// Returns the admission failure.
pub fn admit_placement(evidence: &PlacementEvidence) -> Result<(), AdmissionFailure> {
    let placement = governed(&evidence.approved_placement)?;
    let location = governed(&evidence.location)?;
    if placement.contains(&location) {
        Ok(())
    } else {
        Err(AdmissionFailure::LocationOutsidePlacement)
    }
}

/// Source admission: the metadata location and every declared location lie
/// under the admitted placement.
///
/// # Errors
///
/// Returns the admission failure.
pub fn admit_source(
    source: &SourceEvidence,
    placement: &PlacementEvidence,
) -> Result<(), AdmissionFailure> {
    admit_placement(placement)?;
    let root = governed(&placement.approved_placement)?;
    let under = |raw: &str| GovernedPath::parse(raw).is_ok_and(|path| root.contains(&path));
    if !under(&source.metadata_location) {
        return Err(AdmissionFailure::SourceOutsidePlacement);
    }
    if !source
        .declared_locations
        .iter()
        .all(|location| under(location))
    {
        return Err(AdmissionFailure::DeclaredLocationOutsidePlacement);
    }
    Ok(())
}

/// An approved managed root, taken from authoritative storage-governance
/// state and bound to its scope and to the one catalog or schema it serves.
///
/// Its fields are private and its only constructor is
/// [`ApprovedRoot::from_managed_root`], so a caller-supplied string can never
/// stand in for one.
///
/// **Adapter contract.** The `ManagedRootRecord`, the scope and the configured
/// root passed to the constructor must come from authoritative governance and
/// catalog replay for the request's scope, read at the request's admitted cut.
/// The adapter that loads them owns that provenance; this type only binds what
/// it was given.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApprovedRoot {
    tenant_id: String,
    workspace_id: String,
    bound_to: SecurableRef,
    root_id: String,
    url: String,
}

impl ApprovedRoot {
    /// Takes an approved root from a replayed managed-root record, for the
    /// catalog or schema `bound_to` whose configured managed root is
    /// `configured_root`.
    ///
    /// The record must be active and bound to the scope's workspace, its URL
    /// must be governed, `bound_to` must be a catalog or a schema, and the
    /// securable's configured root must be this root. Otherwise it returns
    /// `None`.
    #[must_use]
    pub fn from_managed_root(
        record: &ManagedRootRecord,
        scope: &ControlPlaneScope,
        bound_to: &SecurableRef,
        configured_root: &str,
    ) -> Option<Self> {
        if record.lifecycle_state != LifecycleState::Active
            || record.workspace_id != scope.workspace_id()
            || !matches!(
                bound_to.securable_type(),
                SecurableType::Catalog | SecurableType::Schema
            )
        {
            return None;
        }
        let url = GovernedPath::parse(&record.url).ok()?;
        let configured = GovernedPath::parse(configured_root).ok()?;
        if url != configured {
            return None;
        }
        Some(Self {
            tenant_id: scope.tenant_id().to_string(),
            workspace_id: scope.workspace_id().to_string(),
            bound_to: bound_to.clone(),
            root_id: record.root_id.clone(),
            url: url.canonical_uri(),
        })
    }

    /// The tenant the root was approved for.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// The workspace the root was approved for.
    #[must_use]
    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    /// The catalog or schema the root is the configured managed root of.
    #[must_use]
    pub const fn bound_to(&self) -> &SecurableRef {
        &self.bound_to
    }

    /// The managed root's stable ID.
    #[must_use]
    pub fn root_id(&self) -> &str {
        &self.root_id
    }

    /// The canonical root URL.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    fn same_scope(&self, tenant_id: &str, workspace_id: &str) -> bool {
        self.tenant_id == tenant_id && self.workspace_id == workspace_id
    }
}

/// A placement the server derived for one pre-minted table in one schema
/// (ADR-045 section 3.6).
///
/// Only [`managed_placement`] creates one, so a caller-supplied location can
/// never stand in for it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagedPlacement {
    tenant_id: String,
    workspace_id: String,
    schema: SecurableRef,
    table_id: String,
    root_id: String,
    root_bound_to: SecurableRef,
    evidence: PlacementEvidence,
}

impl ManagedPlacement {
    /// The tenant of the approved root.
    #[must_use]
    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    /// The workspace of the approved root.
    #[must_use]
    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    /// The schema the placement was derived for.
    #[must_use]
    pub const fn schema(&self) -> &SecurableRef {
        &self.schema
    }

    /// The pre-minted table ID the placement was derived for.
    #[must_use]
    pub fn table_id(&self) -> &str {
        &self.table_id
    }

    /// The approved managed root the placement lies under.
    #[must_use]
    pub fn root_id(&self) -> &str {
        &self.root_id
    }

    /// The schema or catalog whose configured managed root was used.
    #[must_use]
    pub const fn root_bound_to(&self) -> &SecurableRef {
        &self.root_bound_to
    }

    /// The bound location and the approved managed root it lies under.
    #[must_use]
    pub const fn evidence(&self) -> &PlacementEvidence {
        &self.evidence
    }
}

/// Server-managed placement for a new table in the schema `schema` resolves.
///
/// It uses the schema's approved managed root, or else its catalog's, with the
/// pre-minted table's own directory below it. The caller supplies no location.
///
/// `schema_managed_root` must be bound to the resolved schema and
/// `catalog_managed_root` to its catalog ([`ApprovedRoot::bound_to`]). Both
/// must belong to one scope. The roots MUST come from authoritative
/// storage-governance state ([`ApprovedRoot`]); the adapter owns that
/// provenance.
///
/// # Errors
///
/// Returns [`AdmissionFailure::ManagedRootUnavailable`] without a root,
/// [`AdmissionFailure::ManagedRootNotAssociated`] for a root that belongs to
/// another securable, [`AdmissionFailure::ManagedPlacementScopeMismatch`]
/// when the roots come from different scopes, and a placement failure when the
/// derived location is not governed or is not exactly one segment below the
/// root.
pub fn managed_placement(
    schema: &SecurableChain,
    schema_managed_root: Option<&ApprovedRoot>,
    catalog_managed_root: Option<&ApprovedRoot>,
    table_id: &str,
) -> Result<ManagedPlacement, AdmissionFailure> {
    if schema.target_type() != SecurableType::Schema {
        return Err(AdmissionFailure::ManagedPlacementSchemaMismatch);
    }
    let schema_ref = schema.target_ref();
    let catalog_ref = schema
        .element(SecurableType::Catalog)
        .map(super::securable::ChainElement::securable)
        .ok_or(AdmissionFailure::ManagedPlacementSchemaMismatch)?;
    if schema_managed_root.is_some_and(|root| root.bound_to() != schema_ref)
        || catalog_managed_root.is_some_and(|root| root.bound_to() != catalog_ref)
    {
        return Err(AdmissionFailure::ManagedRootNotAssociated);
    }
    if let (Some(schema_root), Some(catalog_root)) = (schema_managed_root, catalog_managed_root) {
        if !schema_root.same_scope(catalog_root.tenant_id(), catalog_root.workspace_id()) {
            return Err(AdmissionFailure::ManagedPlacementScopeMismatch);
        }
    }
    let root = schema_managed_root
        .or(catalog_managed_root)
        .ok_or(AdmissionFailure::ManagedRootUnavailable)?;
    let canonical_root = governed(root.url())?.canonical_uri();
    let evidence = PlacementEvidence {
        location: format!("{canonical_root}{table_id}/"),
        approved_placement: canonical_root,
    };
    admit_placement(&evidence)?;
    // The table directory must be exactly one segment below the root.
    let root_path = governed(&evidence.approved_placement)?;
    let location = governed(&evidence.location)?;
    if table_id.is_empty() || table_id.contains('/') || location == root_path {
        return Err(AdmissionFailure::LocationOutsidePlacement);
    }
    Ok(ManagedPlacement {
        tenant_id: root.tenant_id().to_string(),
        workspace_id: root.workspace_id().to_string(),
        schema: schema_ref.clone(),
        table_id: table_id.to_string(),
        root_id: root.root_id().to_string(),
        root_bound_to: root.bound_to().clone(),
        evidence,
    })
}

/// Server-managed placement admission. It requires a server-derived
/// placement:
///
/// - whose approved root belongs to the request's scope;
/// - for the subject's schema, through the schema's or its catalog's own
///   configured root;
/// - for exactly the pre-minted table being created.
///
/// The placement is re-verified, and any caller-supplied placement is refused.
///
/// # Errors
///
/// Returns the admission failure.
pub fn admit_managed_placement(
    managed: Option<&ManagedPlacement>,
    client_placement: Option<&PlacementEvidence>,
    subject: &SecurableChain,
    table_id: Option<&str>,
    scope: &ControlPlaneScope,
) -> Result<(), AdmissionFailure> {
    if client_placement.is_some() {
        return Err(AdmissionFailure::ClientPlacementOnManagedCreate);
    }
    let managed = managed.ok_or(AdmissionFailure::ManagedPlacementMissing)?;
    if managed.tenant_id() != scope.tenant_id() || managed.workspace_id() != scope.workspace_id() {
        return Err(AdmissionFailure::ManagedPlacementScopeMismatch);
    }
    let element = |securable_type| {
        subject
            .element(securable_type)
            .map(super::securable::ChainElement::securable)
    };
    if element(SecurableType::Schema) != Some(managed.schema()) {
        return Err(AdmissionFailure::ManagedPlacementSchemaMismatch);
    }
    let associated = [SecurableType::Schema, SecurableType::Catalog]
        .into_iter()
        .any(|securable_type| element(securable_type) == Some(managed.root_bound_to()));
    if !associated {
        return Err(AdmissionFailure::ManagedRootNotAssociated);
    }
    let table_id = table_id.ok_or(AdmissionFailure::ManagedTableIdMissing)?;
    if table_id != managed.table_id() {
        return Err(AdmissionFailure::ManagedPlacementTableMismatch);
    }
    admit_placement(managed.evidence())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placement_admission_requires_containment() {
        let inside = PlacementEvidence {
            location: "s3://bucket/root/table/".into(),
            approved_placement: "s3://bucket/root/".into(),
        };
        assert_eq!(admit_placement(&inside), Ok(()));
        let sibling = PlacementEvidence {
            location: "s3://bucket/root2/table/".into(),
            approved_placement: "s3://bucket/root".into(),
        };
        assert_eq!(
            admit_placement(&sibling),
            Err(AdmissionFailure::LocationOutsidePlacement)
        );
        let traversal = PlacementEvidence {
            location: "s3://bucket/root/../other/".into(),
            approved_placement: "s3://bucket/root/".into(),
        };
        assert_eq!(
            admit_placement(&traversal),
            Err(AdmissionFailure::PlacementNotGoverned)
        );
    }

    #[test]
    fn source_admission_checks_metadata_and_declared_locations() {
        let placement = PlacementEvidence {
            location: "s3://bucket/root/t/".into(),
            approved_placement: "s3://bucket/root/".into(),
        };
        let ok = SourceEvidence {
            metadata_location: "s3://bucket/root/t/metadata/v1.json".into(),
            declared_locations: vec!["s3://bucket/root/t/data/".into()],
        };
        assert_eq!(admit_source(&ok, &placement), Ok(()));
        let outside_metadata = SourceEvidence {
            metadata_location: "s3://other/t/metadata/v1.json".into(),
            ..ok.clone()
        };
        assert_eq!(
            admit_source(&outside_metadata, &placement),
            Err(AdmissionFailure::SourceOutsidePlacement)
        );
        let outside_declared = SourceEvidence {
            declared_locations: vec!["s3://bucket/elsewhere/".into()],
            ..ok
        };
        assert_eq!(
            admit_source(&outside_declared, &placement),
            Err(AdmissionFailure::DeclaredLocationOutsidePlacement)
        );
    }

    fn root(root_id: &str, url: &str) -> ManagedRootRecord {
        ManagedRootRecord {
            root_id: root_id.to_string(),
            name: root_id.to_string(),
            workspace_id: "ws".to_string(),
            url: url.to_string(),
            owner: "admin".to_string(),
            lifecycle_state: LifecycleState::Active,
            updated_at_ms: 0,
            properties: std::collections::BTreeMap::new(),
        }
    }

    fn scope(tenant: &str, workspace: &str) -> ControlPlaneScope {
        ControlPlaneScope::workspace_alias(tenant, workspace).expect("scope")
    }

    fn schema_chain(catalog: &str, schema: &str) -> SecurableChain {
        SecurableChain::from_elements([
            super::super::securable::ChainElement::unowned(SecurableRef::metastore("ws")),
            super::super::securable::ChainElement::unowned(SecurableRef::catalog(catalog)),
            super::super::securable::ChainElement::unowned(SecurableRef::schema(schema)),
        ])
        .expect("schema chain")
    }

    #[test]
    fn approved_roots_bind_their_scope_and_securable() {
        let record = root("r1", "s3://b/root");
        let schema = SecurableRef::schema("s");
        let approved =
            ApprovedRoot::from_managed_root(&record, &scope("t", "ws"), &schema, "s3://b/root/")
                .expect("approved");
        assert_eq!(approved.root_id(), "r1");
        assert_eq!(approved.url(), "s3://b/root/");
        assert_eq!(approved.tenant_id(), "t");
        assert_eq!(approved.workspace_id(), "ws");
        assert_eq!(approved.bound_to(), &schema);
        // Another workspace, a configured root that is a different root, a
        // securable that cannot have a managed root, an inactive record and an
        // ungoverned URL are all refused.
        let refused = [
            ApprovedRoot::from_managed_root(&record, &scope("t", "other"), &schema, "s3://b/root"),
            ApprovedRoot::from_managed_root(
                &record,
                &scope("t", "ws"),
                &schema,
                "s3://b/elsewhere",
            ),
            ApprovedRoot::from_managed_root(
                &record,
                &scope("t", "ws"),
                &SecurableRef::table("x"),
                "s3://b/root",
            ),
            ApprovedRoot::from_managed_root(
                &ManagedRootRecord {
                    lifecycle_state: LifecycleState::Disabled,
                    ..record.clone()
                },
                &scope("t", "ws"),
                &schema,
                "s3://b/root",
            ),
            ApprovedRoot::from_managed_root(
                &ManagedRootRecord {
                    url: "ftp://b/root".to_string(),
                    ..record
                },
                &scope("t", "ws"),
                &schema,
                "ftp://b/root",
            ),
        ];
        assert!(refused.iter().all(Option::is_none), "{refused:?}");
    }

    #[test]
    fn managed_placement_uses_only_roots_associated_with_the_schema_or_its_catalog() {
        let chain = schema_chain("c", "s");
        let at = |root_id: &str, url: &str, bound_to: SecurableRef| {
            ApprovedRoot::from_managed_root(&root(root_id, url), &scope("t", "ws"), &bound_to, url)
                .expect("approved")
        };
        let schema_root = at("rs", "s3://b/schema", SecurableRef::schema("s"));
        let catalog_root = at("rc", "s3://b/catalog/", SecurableRef::catalog("c"));
        let placement = managed_placement(&chain, Some(&schema_root), Some(&catalog_root), "t1")
            .expect("placement");
        assert_eq!(placement.schema(), &SecurableRef::schema("s"));
        assert_eq!(placement.table_id(), "t1");
        assert_eq!(placement.root_id(), "rs");
        assert_eq!(placement.root_bound_to(), &SecurableRef::schema("s"));
        assert_eq!(
            (placement.tenant_id(), placement.workspace_id()),
            ("t", "ws")
        );
        assert_eq!(placement.evidence().approved_placement, "s3://b/schema/");
        assert_eq!(placement.evidence().location, "s3://b/schema/t1/");
        let catalog =
            managed_placement(&chain, None, Some(&catalog_root), "t1").expect("placement");
        assert_eq!(catalog.evidence().location, "s3://b/catalog/t1/");
        assert_eq!(catalog.root_bound_to(), &SecurableRef::catalog("c"));

        // A different root in the same workspace, associated with another schema
        // or catalog, is refused in either slot.
        let other_schema_root = at("ro", "s3://b/other", SecurableRef::schema("other"));
        let other_catalog_root = at("rx", "s3://b/x", SecurableRef::catalog("x"));
        for (schema_slot, catalog_slot) in [
            (Some(&other_schema_root), None),
            (None, Some(&other_catalog_root)),
            (Some(&schema_root), Some(&other_catalog_root)),
            (Some(&catalog_root), None),
        ] {
            assert_eq!(
                managed_placement(&chain, schema_slot, catalog_slot, "t1"),
                Err(AdmissionFailure::ManagedRootNotAssociated)
            );
        }
        let foreign_catalog_root = ApprovedRoot::from_managed_root(
            &root("rc", "s3://b/catalog"),
            &scope("other_tenant", "ws"),
            &SecurableRef::catalog("c"),
            "s3://b/catalog",
        )
        .expect("approved");
        assert_eq!(
            managed_placement(
                &chain,
                Some(&schema_root),
                Some(&foreign_catalog_root),
                "t1"
            ),
            Err(AdmissionFailure::ManagedPlacementScopeMismatch)
        );
        assert_eq!(
            managed_placement(&chain, None, None, "t1"),
            Err(AdmissionFailure::ManagedRootUnavailable)
        );
        assert!(managed_placement(&chain, Some(&schema_root), None, "a/b").is_err());
        assert!(managed_placement(&chain, Some(&schema_root), None, "..").is_err());
        assert_eq!(
            managed_placement(
                &chain.parent().expect("catalog chain"),
                Some(&schema_root),
                None,
                "t1"
            ),
            Err(AdmissionFailure::ManagedPlacementSchemaMismatch)
        );
    }

    #[test]
    fn combined_updates_meet_every_field_requirement() {
        let requirements = CatalogOperation::UpdateTable {
            fields: vec![
                UpdateField::Comment,
                UpdateField::Location,
                UpdateField::Name,
            ],
        }
        .requirements();
        assert!(requirements.needs_destination());
        assert!(
            requirements
                .admissions()
                .contains(&AdmissionCheck::Placement)
        );
        assert!(requirements.requirements().contains(&Requirement {
            anchor: Anchor::Destination(SecurableType::Schema),
            any_of: &[Privilege::CreateTable],
        }));
        assert!(requirements.requirements().contains(&Requirement {
            anchor: Anchor::Subject(SecurableType::Table),
            any_of: &[Privilege::Manage],
        }));
        let comment_only = CatalogOperation::UpdateTable {
            fields: vec![UpdateField::Comment],
        }
        .requirements();
        assert!(comment_only.admissions().is_empty());
        assert!(!comment_only.needs_destination());
    }
}
