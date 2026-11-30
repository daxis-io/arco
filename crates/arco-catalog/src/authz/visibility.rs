//! Visibility, field classes and response classification (ADR-045 section 10).
//!
//! For an admitted caller `c` and an object `o`:
//!
//! - `browse(c, o)`: `c` holds `BROWSE` on the metastore, or on `o`'s catalog;
//! - `gates(c, o)`: `c` holds `USE_CATALOG` on `o`'s catalog, and `USE_SCHEMA`
//!   on `o`'s schema when `o` is a table;
//! - `holds(c, o)`: some privilege that applies to `o` is held directly, by
//!   inheritance or through ownership;
//! - `visible(c, o) := browse(c, o) ∨ (gates(c, o) ∧ holds(c, o))`.
//!
//! `visible` is closed under ancestors, because each gate is itself a held
//! privilege that applies to the gated ancestor, and `BROWSE` is applicable
//! only on the metastore or a catalog. The metastore root is visible to every
//! admitted caller.
//!
//! Classification walks a resolved path top-down, and the first object that is
//! not visible decides the status. The public reason depends only on the
//! status, so it is always generic; the detailed reason is internal (D5).

use super::access::CatalogOperation;
use super::decision::ChainRule;
use super::privileges::Privilege;
use super::securable::{ChainError, SecurableChain, SecurableRef, SecurableType};

/// Verb classes (ADR-045 section 10.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerbClass {
    /// Reads: a hidden or missing object gets a uniform 404.
    Read,
    /// Mutations: a hidden or missing object gets a uniform 403.
    Mutation,
}

/// Operations by disclosure verb (ADR-045 section 10.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verb {
    /// `GET`.
    Get,
    /// `HEAD`.
    Head,
    /// A listing.
    List,
    /// Iceberg table load.
    IcebergLoad,
    /// Iceberg `loadCredentials`.
    IcebergLoadCredentials,
    /// UC `READ` credentials.
    UcReadCredentials,
    /// UC Delta preview commit list.
    UcDeltaPreviewCommitList,
    /// Browser URL minting.
    BrowserUrlMint,
    /// Transaction getters.
    TransactionGet,
    /// Lineage reads.
    LineageRead,
    /// Inventory.
    Inventory,
    /// Create.
    Create,
    /// Register.
    Register,
    /// Alter.
    Alter,
    /// Rename.
    Rename,
    /// Drop.
    Drop,
    /// Commit.
    Commit,
    /// Multi-table commit.
    MultiTableCommit,
    /// Grant changes.
    GrantChange,
    /// Ownership transfer.
    Transfer,
    /// `READ_WRITE` credentials.
    ReadWriteCredentials,
    /// Any replay of a mutation, including a missing-table commit replay.
    MutationReplay,
}

impl Verb {
    /// The verb's class.
    #[must_use]
    pub const fn class(self) -> VerbClass {
        match self {
            Self::Get
            | Self::Head
            | Self::List
            | Self::IcebergLoad
            | Self::IcebergLoadCredentials
            | Self::UcReadCredentials
            | Self::UcDeltaPreviewCommitList
            | Self::BrowserUrlMint
            | Self::TransactionGet
            | Self::LineageRead
            | Self::Inventory => VerbClass::Read,
            Self::Create
            | Self::Register
            | Self::Alter
            | Self::Rename
            | Self::Drop
            | Self::Commit
            | Self::MultiTableCommit
            | Self::GrantChange
            | Self::Transfer
            | Self::ReadWriteCredentials
            | Self::MutationReplay => VerbClass::Mutation,
        }
    }
}

/// Field classes (ADR-045 section 10.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum FieldClass {
    /// ID, name, type and format.
    Identity,
    /// Columns, comment, and properties that carry no location.
    Descriptive,
    /// Locations, roots, and location-bearing properties.
    Storage,
}

/// The field classes a point read may disclose.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FieldSet {
    /// Identity fields.
    pub identity: bool,
    /// Descriptive fields.
    pub descriptive: bool,
    /// Storage fields.
    pub storage: bool,
}

impl FieldSet {
    /// No fields: the object is not visible.
    pub const NONE: Self = Self {
        identity: false,
        descriptive: false,
        storage: false,
    };
    /// Identity and descriptive fields.
    pub const DESCRIPTIVE: Self = Self {
        identity: true,
        descriptive: true,
        storage: false,
    };
    /// Every field.
    pub const ALL: Self = Self {
        identity: true,
        descriptive: true,
        storage: true,
    };

    /// Whether the set discloses `class`.
    #[must_use]
    pub const fn includes(self, class: FieldClass) -> bool {
        match class {
            FieldClass::Identity => self.identity,
            FieldClass::Descriptive => self.descriptive,
            FieldClass::Storage => self.storage,
        }
    }
}

/// A request path resolved from the root: the deepest existing prefix and,
/// when resolution stopped early, the type of the first missing element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPath {
    existing: SecurableChain,
    missing: Option<SecurableType>,
}

impl ResolvedPath {
    /// Every element of the path exists.
    #[must_use]
    pub const fn found(chain: SecurableChain) -> Self {
        Self {
            existing: chain,
            missing: None,
        }
    }

    /// The path resolved to `parent`, and its next element, of type `kind`,
    /// does not exist.
    ///
    /// # Errors
    ///
    /// Returns an error unless `kind` is the typed child of `parent`'s target.
    pub fn missing_child(parent: SecurableChain, kind: SecurableType) -> Result<Self, ChainError> {
        if parent.target_type().child_type() == Some(kind) {
            Ok(Self {
                existing: parent,
                missing: Some(kind),
            })
        } else {
            Err(ChainError::InvalidChild {
                parent: parent.target_type(),
                child: kind,
            })
        }
    }

    /// The deepest existing prefix.
    #[must_use]
    pub const fn existing(&self) -> &SecurableChain {
        &self.existing
    }

    /// The type of the first missing element, if any.
    #[must_use]
    pub const fn missing(&self) -> Option<SecurableType> {
        self.missing
    }
}

/// Response status of a refused request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RefusalStatus {
    /// HTTP 404.
    NotFound,
    /// HTTP 403.
    Forbidden,
}

impl RefusalStatus {
    /// The HTTP status code.
    #[must_use]
    pub const fn http_status(self) -> u16 {
        match self {
            Self::NotFound => 404,
            Self::Forbidden => 403,
        }
    }

    /// The generic public reason for this status. It never depends on the
    /// object, the caller or the internal reason.
    #[must_use]
    pub const fn public_reason(self) -> PublicReason {
        match self {
            Self::NotFound => PublicReason {
                code: "not_found",
                message: "The requested resource was not found.",
            },
            Self::Forbidden => PublicReason {
                code: "permission_denied",
                message: "The caller is not authorized for this request.",
            },
        }
    }
}

/// The generic public body of a refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PublicReason {
    /// Stable code.
    pub code: &'static str,
    /// Message.
    pub message: &'static str,
}

/// A refusal. Its status and public reason go to the client; its internal
/// reason and the deciding securable go only to audit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    status: RefusalStatus,
    internal_reason: String,
    decided_at: Option<SecurableRef>,
}

impl Refusal {
    /// Creates a refusal.
    #[must_use]
    pub fn new(
        status: RefusalStatus,
        internal_reason: impl Into<String>,
        decided_at: Option<SecurableRef>,
    ) -> Self {
        Self {
            status,
            internal_reason: internal_reason.into(),
            decided_at,
        }
    }

    /// The uniform refusal for a verb class: 404 for reads, 403 for
    /// mutations.
    #[must_use]
    pub fn uniform(
        verb: VerbClass,
        internal_reason: impl Into<String>,
        decided_at: Option<SecurableRef>,
    ) -> Self {
        let status = match verb {
            VerbClass::Read => RefusalStatus::NotFound,
            VerbClass::Mutation => RefusalStatus::Forbidden,
        };
        Self::new(status, internal_reason, decided_at)
    }

    /// The response status.
    #[must_use]
    pub const fn status(&self) -> RefusalStatus {
        self.status
    }

    /// The generic public reason.
    #[must_use]
    pub const fn public_reason(&self) -> PublicReason {
        self.status.public_reason()
    }

    /// The internal (audit-only) reason.
    #[must_use]
    pub fn internal_reason(&self) -> &str {
        &self.internal_reason
    }

    /// The securable whose check decided the refusal, for audit only.
    #[must_use]
    pub const fn decided_at(&self) -> Option<&SecurableRef> {
        self.decided_at.as_ref()
    }
}

/// The visibility predicates for one admitted caller on one view.
#[derive(Debug, Clone, Copy)]
pub struct Visibility<'a> {
    rule: ChainRule<'a>,
}

impl<'a> Visibility<'a> {
    /// Creates the predicates over a chain rule.
    #[must_use]
    pub const fn new(rule: ChainRule<'a>) -> Self {
        Self { rule }
    }

    /// The chain rule.
    #[must_use]
    pub const fn rule(&self) -> &ChainRule<'a> {
        &self.rule
    }

    /// `browse(c, o)`.
    #[must_use]
    pub fn browse(&self, chain: &SecurableChain) -> bool {
        self.browse_at(&Locus::existing(chain))
    }

    /// `gates(c, o)`. `MANAGE` and ownership of the gated container imply
    /// the gates.
    #[must_use]
    pub fn gates(&self, chain: &SecurableChain) -> bool {
        self.gates_at(&Locus::existing(chain))
    }

    /// `holds(c, o)`.
    #[must_use]
    pub fn holds(&self, chain: &SecurableChain) -> bool {
        self.holds_any(&Locus::existing(chain))
    }

    /// `visible(c, o)`.
    #[must_use]
    pub fn visible(&self, chain: &SecurableChain) -> bool {
        self.visible_at(&Locus::existing(chain))
    }

    /// Whether every present and future child of `kind` under `parent` would
    /// be visible: the child-level grounds come only from `parent`'s chain.
    #[must_use]
    pub fn every_child_visible(&self, parent: &SecurableChain, kind: SecurableType) -> bool {
        parent.target_type().child_type() == Some(kind)
            && self.visible_at(&Locus::unnamed(parent, kind))
    }

    /// Whether the caller could create a child of `kind` under `parent`
    /// (server-managed placement, ADR-045 section 3.6).
    #[must_use]
    pub fn can_create_child(&self, parent: &SecurableChain, kind: SecurableType) -> bool {
        CatalogOperation::create_child(kind).is_some_and(|operation| {
            let requirements = operation.requirements();
            requirements.subject_matches(parent)
                && requirements.unmet(&self.rule, parent, None).is_none()
        })
    }

    /// `learn(c, P, kind)`: `P` is visible, and either every present and
    /// future child of that kind would be visible, or the caller could create
    /// one.
    #[must_use]
    pub fn learn(&self, parent: &SecurableChain, kind: SecurableType) -> bool {
        self.visible(parent)
            && (self.every_child_visible(parent, kind) || self.can_create_child(parent, kind))
    }

    /// The field classes a point read of the target may disclose.
    ///
    /// Storage fields go only to a caller with the gates and `SELECT` or
    /// `MODIFY`. For a container, `SELECT` or `MODIFY` must cover every table
    /// below it.
    #[must_use]
    pub fn fields(&self, chain: &SecurableChain) -> FieldSet {
        if !self.visible(chain) {
            return FieldSet::NONE;
        }
        let data = [Privilege::Select, Privilege::Modify]
            .into_iter()
            .any(|privilege| {
                self.rule
                    .holds_at(chain, SecurableType::Table, privilege)
                    .is_some()
            });
        if self.gates(chain) && data {
            FieldSet::ALL
        } else {
            FieldSet::DESCRIPTIVE
        }
    }

    /// Governed discovery shows an object's identity when it is visible and
    /// the profile admits it.
    #[must_use]
    pub fn discoverable(&self, chain: &SecurableChain, profile_admits: bool) -> bool {
        profile_admits && self.visible(chain)
    }

    /// Filters a listing of `parent`'s children with the same predicate as a
    /// point read. A child whose typed parent is not `parent` is dropped.
    ///
    /// # Errors
    ///
    /// Returns the uniform read refusal when the parent itself is not visible.
    pub fn list<'c>(
        &self,
        parent: &SecurableChain,
        children: impl IntoIterator<Item = &'c SecurableChain>,
    ) -> Result<Vec<&'c SecurableChain>, Refusal> {
        self.classify(&ResolvedPath::found(parent.clone()), VerbClass::Read)?;
        Ok(children
            .into_iter()
            .filter(|child| child.parent_ref() == Some(parent.target_ref()))
            .filter(|child| self.visible(child))
            .collect())
    }

    /// Classifies a resolved path for a verb class (ADR-045 section 10.3).
    ///
    /// Returns the visible target, or a refusal:
    ///
    /// 1. every element exists and is visible: `Ok(target)`, and the caller
    ///    evaluates the requirement next;
    /// 2. the first element that is hidden or missing has a parent for which
    ///    `learn` holds: 403 when it exists, 404 when it is missing;
    /// 3. otherwise the uniform refusal for the verb class.
    ///
    /// # Errors
    ///
    /// Returns the refusal.
    pub fn classify(
        &self,
        path: &ResolvedPath,
        verb: VerbClass,
    ) -> Result<SecurableChain, Refusal> {
        for prefix in path.existing().prefixes() {
            if self.visible(&prefix) {
                continue;
            }
            let decided_at = Some(prefix.target_ref().clone());
            let learnable = prefix
                .parent()
                .is_some_and(|parent| self.learn(&parent, prefix.target_type()));
            return Err(if learnable {
                Refusal::new(
                    RefusalStatus::Forbidden,
                    "not_visible_learnable",
                    decided_at,
                )
            } else {
                Refusal::uniform(verb, "not_visible", decided_at)
            });
        }
        if let Some(kind) = path.missing() {
            let decided_at = Some(path.existing().target_ref().clone());
            return Err(if self.learn(path.existing(), kind) {
                Refusal::new(RefusalStatus::NotFound, "missing_learnable", decided_at)
            } else {
                Refusal::uniform(verb, "missing", decided_at)
            });
        }
        Ok(path.existing().clone())
    }

    fn browse_at(&self, locus: &Locus<'_>) -> bool {
        let level = match locus.target_type() {
            SecurableType::Metastore => SecurableType::Metastore,
            kind if kind.is_catalog_hierarchy() => SecurableType::Catalog,
            _ => return false,
        };
        self.rule
            .holds_at(locus.chain, level, Privilege::Browse)
            .is_some()
    }

    fn gates_at(&self, locus: &Locus<'_>) -> bool {
        let use_catalog = || {
            self.rule
                .holds_at(locus.chain, SecurableType::Catalog, Privilege::UseCatalog)
                .is_some()
        };
        let use_schema = || {
            self.rule
                .holds_at(locus.chain, SecurableType::Schema, Privilege::UseSchema)
                .is_some()
        };
        match locus.target_type() {
            SecurableType::Catalog | SecurableType::Schema => use_catalog(),
            SecurableType::Table => use_catalog() && use_schema(),
            _ => true,
        }
    }

    fn holds_any(&self, locus: &Locus<'_>) -> bool {
        let kind = locus.target_type();
        Privilege::ALL
            .into_iter()
            .filter(|privilege| privilege.targets(kind))
            .any(|privilege| self.rule.holds_at(locus.chain, kind, privilege).is_some())
    }

    fn visible_at(&self, locus: &Locus<'_>) -> bool {
        locus.target_type() == SecurableType::Metastore
            || self.browse_at(locus)
            || (self.gates_at(locus) && self.holds_any(locus))
    }
}

/// An object to evaluate: an existing chain's target, or an unnamed (present
/// or future) child below it with no grant or owner of its own.
struct Locus<'c> {
    chain: &'c SecurableChain,
    unnamed: Option<SecurableType>,
}

impl<'c> Locus<'c> {
    const fn existing(chain: &'c SecurableChain) -> Self {
        Self {
            chain,
            unnamed: None,
        }
    }

    const fn unnamed(parent: &'c SecurableChain, kind: SecurableType) -> Self {
        Self {
            chain: parent,
            unnamed: Some(kind),
        }
    }

    fn target_type(&self) -> SecurableType {
        self.unnamed.unwrap_or_else(|| self.chain.target_type())
    }
}
