//! Catalog privilege definitions.
//!
//! Two implication rules exist during the ADR-045 transition:
//!
//! - [`Privilege::implies`] is the V2 rule (ADR-045 section 3.2, D2 and D14).
//!   `MANAGE` implies only `BROWSE` and the usage privileges. It never implies
//!   creation, data or storage privileges.
//! - [`Privilege::legacy_implies`] is today's rule, in which `MANAGE` implies
//!   every privilege. Only the legacy arm uses it, and release 2 removes it.
//!
//! The applicability table (ADR-045 section 3.3) is
//! [`Privilege::grantable_on`] and [`Privilege::targets`].

use std::fmt;
use std::str::FromStr;

use super::securable::SecurableType;

/// Stable catalog privilege names used by authorization decisions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Privilege {
    /// Read table, view, volume, function, or model metadata/data.
    Select,
    /// Modify data or metadata.
    Modify,
    /// Manage an object, including grants and ownership-sensitive updates.
    Manage,
    /// Use a catalog.
    UseCatalog,
    /// Use a schema.
    UseSchema,
    /// Create a table.
    CreateTable,
    /// Create a volume.
    CreateVolume,
    /// Create a function.
    CreateFunction,
    /// Create a registered model or model version.
    CreateModel,
    /// Mint scoped temporary credentials.
    CredentialMint,
    /// Read governed files.
    ReadFiles,
    /// Write governed files.
    WriteFiles,
    /// Discover table metadata without permission to read table data.
    Browse,
    /// Create a catalog in the metastore.
    CreateCatalog,
    /// Create a schema in a catalog.
    CreateSchema,
}

/// Privilege classes (ADR-045 section 3.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum PrivilegeClass {
    /// `SELECT` and `MODIFY`.
    Data,
    /// `MANAGE`: grant, revoke, transfer, alter, rename, drop and descriptive
    /// metadata read.
    Management,
    /// `CREATE_CATALOG`, `CREATE_SCHEMA` and `CREATE_TABLE`.
    Creation,
    /// `USE_CATALOG` and `USE_SCHEMA`.
    Usage,
    /// `BROWSE`.
    Discovery,
    /// `READ_FILES`, `WRITE_FILES` and `CREDENTIAL_MINT`, on storage-governance
    /// securables only.
    Storage,
}

impl Privilege {
    /// Every privilege.
    pub const ALL: [Self; 15] = [
        Self::Select,
        Self::Modify,
        Self::Manage,
        Self::UseCatalog,
        Self::UseSchema,
        Self::CreateTable,
        Self::CreateVolume,
        Self::CreateFunction,
        Self::CreateModel,
        Self::CredentialMint,
        Self::ReadFiles,
        Self::WriteFiles,
        Self::Browse,
        Self::CreateCatalog,
        Self::CreateSchema,
    ];

    /// Returns the stable uppercase privilege name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Modify => "MODIFY",
            Self::Manage => "MANAGE",
            Self::UseCatalog => "USE_CATALOG",
            Self::UseSchema => "USE_SCHEMA",
            Self::CreateTable => "CREATE_TABLE",
            Self::CreateVolume => "CREATE_VOLUME",
            Self::CreateFunction => "CREATE_FUNCTION",
            Self::CreateModel => "CREATE_MODEL",
            Self::CredentialMint => "CREDENTIAL_MINT",
            Self::ReadFiles => "READ_FILES",
            Self::WriteFiles => "WRITE_FILES",
            Self::Browse => "BROWSE",
            Self::CreateCatalog => "CREATE_CATALOG",
            Self::CreateSchema => "CREATE_SCHEMA",
        }
    }

    /// The privilege's class, or `None` for a privilege the V2 model does not
    /// model (`CREATE_VOLUME`, `CREATE_FUNCTION` and `CREATE_MODEL`).
    #[must_use]
    pub const fn class(self) -> Option<PrivilegeClass> {
        match self {
            Self::Select | Self::Modify => Some(PrivilegeClass::Data),
            Self::Manage => Some(PrivilegeClass::Management),
            Self::CreateCatalog | Self::CreateSchema | Self::CreateTable => {
                Some(PrivilegeClass::Creation)
            }
            Self::UseCatalog | Self::UseSchema => Some(PrivilegeClass::Usage),
            Self::Browse => Some(PrivilegeClass::Discovery),
            Self::ReadFiles | Self::WriteFiles | Self::CredentialMint => {
                Some(PrivilegeClass::Storage)
            }
            Self::CreateVolume | Self::CreateFunction | Self::CreateModel => None,
        }
    }

    /// Returns true when this privilege authorizes `requested` under the V2
    /// rule (ADR-045 section 3.2).
    ///
    /// `MANAGE` implies `BROWSE`, `USE_CATALOG` and `USE_SCHEMA`. It never
    /// implies creation, data or storage privileges (D2, D14). Every other
    /// privilege implies only itself.
    #[must_use]
    pub const fn implies(self, requested: Self) -> bool {
        self as u8 == requested as u8
            || matches!(
                (self, requested),
                (
                    Self::Manage,
                    Self::Browse | Self::UseCatalog | Self::UseSchema
                )
            )
    }

    /// Whether the legacy compiler compiles grants of this privilege.
    ///
    /// `CREATE_CATALOG` and `CREATE_SCHEMA` exist only in the V2 model, so the
    /// legacy compile keeps ignoring grants that name them, exactly as before
    /// they were modeled. Only the typed index recognizes them.
    #[must_use]
    pub const fn is_legacy(self) -> bool {
        !matches!(self, Self::CreateCatalog | Self::CreateSchema)
    }

    /// Returns true when this privilege authorizes `requested` under the
    /// legacy rule, in which `MANAGE` implies every privilege.
    ///
    /// Only the release 1 legacy arm uses this rule (ADR-045 section 14.2).
    #[must_use]
    pub const fn legacy_implies(self, requested: Self) -> bool {
        matches!(self, Self::Manage) || self as u8 == requested as u8
    }

    /// Whether a new grant of this privilege may name a securable of
    /// `securable_type` (ADR-045 section 3.3, "Grantable on").
    #[must_use]
    pub const fn grantable_on(self, securable_type: SecurableType) -> bool {
        use SecurableType as T;
        match self {
            Self::Manage => {
                matches!(
                    securable_type,
                    T::Metastore | T::Catalog | T::Schema | T::Table
                ) || securable_type.is_storage_governance()
            }
            Self::Browse => matches!(securable_type, T::Metastore | T::Catalog),
            Self::UseCatalog | Self::CreateSchema => matches!(securable_type, T::Catalog),
            Self::UseSchema | Self::CreateTable => matches!(securable_type, T::Catalog | T::Schema),
            Self::CreateCatalog => matches!(securable_type, T::Metastore),
            Self::Select => matches!(
                securable_type,
                T::Metastore | T::Catalog | T::Schema | T::Table
            ),
            Self::Modify => matches!(securable_type, T::Catalog | T::Schema | T::Table),
            Self::ReadFiles | Self::WriteFiles | Self::CredentialMint => {
                securable_type.is_storage_governance()
            }
            Self::CreateVolume | Self::CreateFunction | Self::CreateModel => false,
        }
    }

    /// Whether this privilege can be held *on* a securable of
    /// `securable_type` (ADR-045 section 3.3, "Applies to").
    ///
    /// For example, `SELECT` granted on a catalog applies to the tables below
    /// it, so `SELECT` targets only tables, and `USE_SCHEMA` granted on a
    /// catalog applies to every schema in it, so `USE_SCHEMA` targets only
    /// schemas.
    #[must_use]
    pub const fn targets(self, securable_type: SecurableType) -> bool {
        use SecurableType as T;
        match self {
            Self::Manage => {
                securable_type.is_catalog_hierarchy() || securable_type.is_storage_governance()
            }
            Self::Browse => securable_type.is_catalog_hierarchy(),
            Self::UseCatalog | Self::CreateSchema => matches!(securable_type, T::Catalog),
            Self::UseSchema | Self::CreateTable => matches!(securable_type, T::Schema),
            Self::CreateCatalog => matches!(securable_type, T::Metastore),
            Self::Select | Self::Modify => matches!(securable_type, T::Table),
            Self::ReadFiles | Self::WriteFiles | Self::CredentialMint => {
                securable_type.is_storage_governance()
            }
            Self::CreateVolume | Self::CreateFunction | Self::CreateModel => false,
        }
    }

    /// Whether a grant of this privilege on a `granted_on` securable applies
    /// to a `target` securable at or below it.
    ///
    /// A storage-governance grant applies only to the securable it names.
    #[must_use]
    pub const fn applies(self, granted_on: SecurableType, target: SecurableType) -> bool {
        let covers = match (granted_on.hierarchy_depth(), target.hierarchy_depth()) {
            (Some(granted), Some(below)) => granted <= below,
            (None, None) => granted_on.is_storage_governance() && granted_on as u8 == target as u8,
            _ => false,
        };
        covers && self.grantable_on(granted_on) && self.targets(target)
    }
}

impl fmt::Display for Privilege {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Privilege {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.to_ascii_uppercase().as_str() {
            "SELECT" => Ok(Self::Select),
            "MODIFY" => Ok(Self::Modify),
            "MANAGE" => Ok(Self::Manage),
            "USE_CATALOG" | "USE CATALOG" => Ok(Self::UseCatalog),
            "USE_SCHEMA" | "USE SCHEMA" => Ok(Self::UseSchema),
            "CREATE_TABLE" | "CREATE TABLE" => Ok(Self::CreateTable),
            "CREATE_VOLUME" | "CREATE VOLUME" => Ok(Self::CreateVolume),
            "CREATE_FUNCTION" | "CREATE FUNCTION" => Ok(Self::CreateFunction),
            "CREATE_MODEL" | "CREATE MODEL" => Ok(Self::CreateModel),
            "CREDENTIAL_MINT" | "CREDENTIAL MINT" => Ok(Self::CredentialMint),
            "READ_FILES" | "READ FILES" => Ok(Self::ReadFiles),
            "WRITE_FILES" | "WRITE FILES" => Ok(Self::WriteFiles),
            "BROWSE" => Ok(Self::Browse),
            "CREATE_CATALOG" | "CREATE CATALOG" => Ok(Self::CreateCatalog),
            "CREATE_SCHEMA" | "CREATE SCHEMA" => Ok(Self::CreateSchema),
            other => Err(format!("unknown privilege '{other}'")),
        }
    }
}

/// A change to one grant row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GrantChange {
    /// A new grant.
    Add,
    /// Removal of an existing grant.
    Remove,
}

/// Why a grant addition is rejected (ADR-045 section 6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum GrantRejection {
    /// The privilege is unknown, or the V2 model does not model it.
    #[error("privilege_not_modeled")]
    PrivilegeNotModeled,
    /// The privilege cannot be granted on the named securable type.
    #[error("privilege_not_applicable")]
    PrivilegeNotApplicable,
}

impl GrantRejection {
    /// The stable reason code.
    #[must_use]
    pub const fn code(self) -> &'static str {
        match self {
            Self::PrivilegeNotModeled => "privilege_not_modeled",
            Self::PrivilegeNotApplicable => "privilege_not_applicable",
        }
    }
}

/// Validates the privilege and securable type of one grant change.
///
/// Validation applies to additions only (ADR-045 section 6.2). A removal is
/// never blocked, so an authorized caller can always remove an existing row
/// that is inapplicable, such as a legacy `BROWSE` grant on a schema or table.
/// Principal, group and inert-grant checks belong to the grant service.
///
/// # Errors
///
/// Returns the rejection reason for an invalid addition.
pub fn validate_grant_change(
    change: GrantChange,
    privilege: &str,
    securable_type: &str,
) -> Result<(), GrantRejection> {
    if change == GrantChange::Remove {
        return Ok(());
    }
    let privilege = privilege
        .parse::<Privilege>()
        .ok()
        .filter(|privilege| privilege.class().is_some())
        .ok_or(GrantRejection::PrivilegeNotModeled)?;
    match SecurableType::parse(securable_type) {
        Some(securable_type) if privilege.grantable_on(securable_type) => Ok(()),
        _ => Err(GrantRejection::PrivilegeNotApplicable),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip() {
        for privilege in Privilege::ALL {
            assert_eq!(privilege.as_str().parse::<Privilege>(), Ok(privilege));
            assert_eq!(
                privilege.as_str().replace('_', " ").parse::<Privilege>(),
                Ok(privilege)
            );
        }
    }

    #[test]
    fn v2_manage_implies_only_discovery_and_usage() {
        for requested in Privilege::ALL {
            let expected = matches!(
                requested,
                Privilege::Manage
                    | Privilege::Browse
                    | Privilege::UseCatalog
                    | Privilege::UseSchema
            );
            assert_eq!(
                Privilege::Manage.implies(requested),
                expected,
                "{requested}"
            );
        }
        for held in Privilege::ALL {
            for requested in Privilege::ALL {
                if held != Privilege::Manage {
                    assert_eq!(
                        held.implies(requested),
                        held == requested,
                        "{held} {requested}"
                    );
                }
            }
        }
    }

    #[test]
    fn legacy_manage_implies_everything() {
        for held in Privilege::ALL {
            for requested in Privilege::ALL {
                assert_eq!(
                    held.legacy_implies(requested),
                    held == Privilege::Manage || held == requested
                );
            }
        }
    }

    #[test]
    fn browse_is_grantable_only_on_metastore_and_catalog() {
        for securable_type in SecurableType::ALL {
            assert_eq!(
                Privilege::Browse.grantable_on(securable_type),
                matches!(
                    securable_type,
                    SecurableType::Metastore | SecurableType::Catalog
                ),
                "{securable_type}"
            );
        }
    }
}
