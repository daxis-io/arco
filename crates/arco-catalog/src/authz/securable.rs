//! Typed securable references and authority chains (ADR-045 section 2).
//!
//! A securable is named by its type *and* its ID. Object IDs are unique only
//! within one securable type: catalog objects, external locations, managed
//! roots and the metastore root are separate ID namespaces. Two
//! [`SecurableRef`]s are therefore equal only when both the type and the ID are.
//!
//! A [`SecurableChain`] is the typed authority chain of one securable. A
//! catalog object's chain starts at the metastore and descends through its
//! catalog and schema, and each element carries its owner of record. The chain
//! is built from authority records (`schema.catalog_id`, `table.schema_id`), so
//! every parent is typed and a bare parent ID can never be ambiguous. A
//! storage-governance securable is a chain of its own, so storage privileges
//! and their administration stay as they are today.

use std::fmt;
use std::str::FromStr;

/// Stable securable types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SecurableType {
    /// The scope's metastore root.
    Metastore,
    /// A catalog.
    Catalog,
    /// A schema.
    Schema,
    /// A table.
    Table,
    /// A view.
    View,
    /// A volume.
    Volume,
    /// A function.
    Function,
    /// A registered model.
    RegisteredModel,
    /// A model version.
    ModelVersion,
    /// A system table.
    SystemTable,
    /// An external location (storage governance).
    ExternalLocation,
    /// A managed root (storage governance).
    ManagedRoot,
    /// A storage credential (storage governance).
    StorageCredential,
}

impl SecurableType {
    /// Every securable type.
    pub const ALL: [Self; 13] = [
        Self::Metastore,
        Self::Catalog,
        Self::Schema,
        Self::Table,
        Self::View,
        Self::Volume,
        Self::Function,
        Self::RegisteredModel,
        Self::ModelVersion,
        Self::SystemTable,
        Self::ExternalLocation,
        Self::ManagedRoot,
        Self::StorageCredential,
    ];

    /// Returns the stable uppercase type name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Metastore => "METASTORE",
            Self::Catalog => "CATALOG",
            Self::Schema => "SCHEMA",
            Self::Table => "TABLE",
            Self::View => "VIEW",
            Self::Volume => "VOLUME",
            Self::Function => "FUNCTION",
            Self::RegisteredModel => "REGISTERED_MODEL",
            Self::ModelVersion => "MODEL_VERSION",
            Self::SystemTable => "SYSTEM_TABLE",
            Self::ExternalLocation => "EXTERNAL_LOCATION",
            Self::ManagedRoot => "MANAGED_ROOT",
            Self::StorageCredential => "STORAGE_CREDENTIAL",
        }
    }

    /// Parses a type name, ignoring ASCII case. Unknown names return `None`.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|securable_type| securable_type.as_str().eq_ignore_ascii_case(value))
    }

    /// Whether this type is part of the catalog hierarchy that the V2 model
    /// governs: the metastore, catalogs, schemas and tables.
    #[must_use]
    pub const fn is_catalog_hierarchy(self) -> bool {
        matches!(
            self,
            Self::Metastore | Self::Catalog | Self::Schema | Self::Table
        )
    }

    /// Whether this type is a storage-governance securable.
    #[must_use]
    pub const fn is_storage_governance(self) -> bool {
        matches!(
            self,
            Self::ExternalLocation | Self::ManagedRoot | Self::StorageCredential
        )
    }

    /// The type of this securable's parent in the typed authority chain, or
    /// `None` when the type has no typed parent.
    #[must_use]
    pub const fn parent_type(self) -> Option<Self> {
        match self {
            Self::Catalog => Some(Self::Metastore),
            Self::Schema => Some(Self::Catalog),
            Self::Table | Self::View | Self::Volume | Self::Function | Self::RegisteredModel => {
                Some(Self::Schema)
            }
            Self::ModelVersion => Some(Self::RegisteredModel),
            Self::Metastore
            | Self::SystemTable
            | Self::ExternalLocation
            | Self::ManagedRoot
            | Self::StorageCredential => None,
        }
    }

    /// Depth in the catalog hierarchy: the metastore is 0 and a table is 3.
    #[must_use]
    pub const fn hierarchy_depth(self) -> Option<u8> {
        match self {
            Self::Metastore => Some(0),
            Self::Catalog => Some(1),
            Self::Schema => Some(2),
            Self::Table => Some(3),
            _ => None,
        }
    }

    /// The catalog-hierarchy type of a direct child, if any.
    #[must_use]
    pub const fn child_type(self) -> Option<Self> {
        match self {
            Self::Metastore => Some(Self::Catalog),
            Self::Catalog => Some(Self::Schema),
            Self::Schema => Some(Self::Table),
            _ => None,
        }
    }
}

impl fmt::Display for SecurableType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for SecurableType {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::parse(value).ok_or_else(|| format!("unknown securable type '{value}'"))
    }
}

/// A typed securable reference: the securable's type and its stable ID.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SecurableRef {
    securable_type: SecurableType,
    id: String,
}

impl SecurableRef {
    /// Creates a typed reference.
    #[must_use]
    pub fn new(securable_type: SecurableType, id: impl Into<String>) -> Self {
        Self {
            securable_type,
            id: id.into(),
        }
    }

    /// The scope's metastore root. Its ID is synthesized from the scope.
    #[must_use]
    pub fn metastore(metastore_id: impl Into<String>) -> Self {
        Self::new(SecurableType::Metastore, metastore_id)
    }

    /// A catalog, by authority record ID.
    #[must_use]
    pub fn catalog(id: impl Into<String>) -> Self {
        Self::new(SecurableType::Catalog, id)
    }

    /// A schema, by authority record ID.
    #[must_use]
    pub fn schema(id: impl Into<String>) -> Self {
        Self::new(SecurableType::Schema, id)
    }

    /// A table, by authority record ID.
    #[must_use]
    pub fn table(id: impl Into<String>) -> Self {
        Self::new(SecurableType::Table, id)
    }

    /// The securable type.
    #[must_use]
    pub const fn securable_type(&self) -> SecurableType {
        self.securable_type
    }

    /// The stable ID.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Whether a record naming `(object_type, object_id)` names this
    /// securable. Both must match; the type compares ignoring ASCII case.
    #[must_use]
    pub fn is_named_by(&self, object_type: &str, object_id: &str) -> bool {
        self.id == object_id
            && self
                .securable_type
                .as_str()
                .eq_ignore_ascii_case(object_type)
    }
}

impl fmt::Display for SecurableRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.securable_type, self.id)
    }
}

/// One element of an authority chain: a securable and its owner of record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainElement {
    securable: SecurableRef,
    owner_principal_id: Option<String>,
}

impl ChainElement {
    /// Creates a chain element. An empty owner means the object is unowned.
    #[must_use]
    pub fn new(securable: SecurableRef, owner_principal_id: Option<&str>) -> Self {
        Self {
            securable,
            owner_principal_id: owner_principal_id
                .filter(|owner| !owner.is_empty())
                .map(str::to_string),
        }
    }

    /// Creates an unowned chain element.
    #[must_use]
    pub fn unowned(securable: SecurableRef) -> Self {
        Self::new(securable, None)
    }

    /// The securable.
    #[must_use]
    pub const fn securable(&self) -> &SecurableRef {
        &self.securable
    }

    /// The owner of record, if any.
    #[must_use]
    pub fn owner_principal_id(&self) -> Option<&str> {
        self.owner_principal_id.as_deref()
    }
}

/// An authority chain is malformed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChainError {
    /// A chain has no elements.
    #[error("an authority chain needs at least one element")]
    Empty,
    /// A chain starts with a type that is not a chain root.
    #[error("an authority chain cannot start at a {0} securable")]
    InvalidRoot(SecurableType),
    /// A child's type does not follow its parent's type.
    #[error("a {child} securable cannot be a child of a {parent} securable")]
    InvalidChild {
        /// The parent's type.
        parent: SecurableType,
        /// The child's type.
        child: SecurableType,
    },
}

/// The typed authority chain of one securable, from its root to the target.
///
/// A catalog-hierarchy chain is `metastore`, then optionally a catalog, a
/// schema and a table, each the typed child of the previous element. A
/// storage-governance securable is a chain of one element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurableChain {
    ancestors: Vec<ChainElement>,
    target: ChainElement,
}

impl SecurableChain {
    /// Starts a chain at a root: the metastore or a storage-governance
    /// securable.
    ///
    /// # Errors
    ///
    /// Returns [`ChainError::InvalidRoot`] for any other type.
    pub fn root(element: ChainElement) -> Result<Self, ChainError> {
        let root_type = element.securable.securable_type;
        if root_type == SecurableType::Metastore || root_type.is_storage_governance() {
            Ok(Self {
                ancestors: Vec::new(),
                target: element,
            })
        } else {
            Err(ChainError::InvalidRoot(root_type))
        }
    }

    /// Starts a chain at the scope's metastore root.
    #[must_use]
    pub fn metastore(metastore_id: impl Into<String>, owner_principal_id: Option<&str>) -> Self {
        Self {
            ancestors: Vec::new(),
            target: ChainElement::new(SecurableRef::metastore(metastore_id), owner_principal_id),
        }
    }

    /// Returns the chain extended by a typed child of the current target.
    ///
    /// # Errors
    ///
    /// Returns [`ChainError::InvalidChild`] unless the child is the next
    /// catalog-hierarchy type below the current target.
    pub fn child(&self, element: ChainElement) -> Result<Self, ChainError> {
        let parent = self.target.securable.securable_type;
        let child = element.securable.securable_type;
        if parent.child_type() != Some(child) {
            return Err(ChainError::InvalidChild { parent, child });
        }
        let mut ancestors = self.ancestors.clone();
        ancestors.push(self.target.clone());
        Ok(Self {
            ancestors,
            target: element,
        })
    }

    /// Builds a chain from its elements, root first.
    ///
    /// # Errors
    ///
    /// Returns an error when the elements do not form a typed chain.
    pub fn from_elements(
        elements: impl IntoIterator<Item = ChainElement>,
    ) -> Result<Self, ChainError> {
        let mut elements = elements.into_iter();
        let root = elements.next().ok_or(ChainError::Empty)?;
        elements.try_fold(Self::root(root)?, |chain, element| chain.child(element))
    }

    /// The securable this chain resolves.
    #[must_use]
    pub const fn target(&self) -> &ChainElement {
        &self.target
    }

    /// The target's typed reference.
    #[must_use]
    pub const fn target_ref(&self) -> &SecurableRef {
        &self.target.securable
    }

    /// The target's type.
    #[must_use]
    pub const fn target_type(&self) -> SecurableType {
        self.target.securable.securable_type
    }

    /// The elements above the target, root first.
    #[must_use]
    pub fn ancestors(&self) -> &[ChainElement] {
        &self.ancestors
    }

    /// Every element, root first, ending with the target.
    pub fn elements(&self) -> impl Iterator<Item = &ChainElement> {
        self.ancestors.iter().chain(std::iter::once(&self.target))
    }

    /// Number of elements, including the target.
    #[must_use]
    pub fn len(&self) -> usize {
        self.ancestors.len() + 1
    }

    /// A chain always has a target, so it is never empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        false
    }

    /// The typed parent of the target, if any.
    #[must_use]
    pub fn parent_ref(&self) -> Option<&SecurableRef> {
        self.ancestors.last().map(ChainElement::securable)
    }

    /// The chain of the target's parent, if any.
    #[must_use]
    pub fn parent(&self) -> Option<Self> {
        let (parent, rest) = self.ancestors.split_last()?;
        Some(Self {
            ancestors: rest.to_vec(),
            target: parent.clone(),
        })
    }

    /// The element of `securable_type` in this chain, if any.
    #[must_use]
    pub fn element(&self, securable_type: SecurableType) -> Option<&ChainElement> {
        self.elements()
            .find(|element| element.securable.securable_type == securable_type)
    }

    /// The prefix of this chain that ends at the element of `securable_type`.
    #[must_use]
    pub fn prefix_through(&self, securable_type: SecurableType) -> Option<Self> {
        let position = self
            .elements()
            .position(|element| element.securable.securable_type == securable_type)?;
        let mut elements = self
            .elements()
            .take(position + 1)
            .cloned()
            .collect::<Vec<_>>();
        let target = elements.pop()?;
        Some(Self {
            ancestors: elements,
            target,
        })
    }

    /// Every prefix of this chain, from the root alone to the whole chain.
    pub fn prefixes(&self) -> impl Iterator<Item = Self> + '_ {
        (1..=self.len()).filter_map(|len| {
            let mut elements = self.elements().take(len).cloned().collect::<Vec<_>>();
            let target = elements.pop()?;
            Some(Self {
                ancestors: elements,
                target,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refs_are_equal_only_when_type_and_id_are() {
        assert_eq!(SecurableRef::schema("x"), SecurableRef::schema("x"));
        assert_ne!(
            SecurableRef::schema("x"),
            SecurableRef::new(SecurableType::ExternalLocation, "x")
        );
        assert_ne!(SecurableRef::schema("x"), SecurableRef::schema("y"));
        assert!(SecurableRef::schema("x").is_named_by("schema", "x"));
        assert!(!SecurableRef::schema("x").is_named_by("EXTERNAL_LOCATION", "x"));
    }

    #[test]
    fn type_names_round_trip_and_ignore_case() {
        for securable_type in SecurableType::ALL {
            assert_eq!(
                SecurableType::parse(securable_type.as_str()),
                Some(securable_type)
            );
            assert_eq!(
                SecurableType::parse(&securable_type.as_str().to_ascii_lowercase()),
                Some(securable_type)
            );
        }
        assert_eq!(SecurableType::parse("CONNECTION"), None);
    }

    #[test]
    fn chains_follow_the_typed_hierarchy() {
        let chain = SecurableChain::metastore("ms", None)
            .child(ChainElement::new(SecurableRef::catalog("c"), Some("alice")))
            .and_then(|chain| chain.child(ChainElement::unowned(SecurableRef::schema("s"))))
            .and_then(|chain| chain.child(ChainElement::unowned(SecurableRef::table("t"))))
            .expect("typed chain");
        assert_eq!(chain.len(), 4);
        assert_eq!(chain.target_type(), SecurableType::Table);
        assert_eq!(chain.parent_ref(), Some(&SecurableRef::schema("s")));
        assert_eq!(
            chain
                .prefix_through(SecurableType::Catalog)
                .map(|prefix| prefix.target_ref().clone()),
            Some(SecurableRef::catalog("c"))
        );
        assert_eq!(chain.prefixes().count(), 4);
        assert_eq!(
            chain
                .element(SecurableType::Catalog)
                .and_then(ChainElement::owner_principal_id),
            Some("alice")
        );

        let skip = SecurableChain::metastore("ms", None)
            .child(ChainElement::unowned(SecurableRef::schema("s")));
        assert_eq!(
            skip,
            Err(ChainError::InvalidChild {
                parent: SecurableType::Metastore,
                child: SecurableType::Schema,
            })
        );
        assert_eq!(
            SecurableChain::root(ChainElement::unowned(SecurableRef::table("t"))),
            Err(ChainError::InvalidRoot(SecurableType::Table))
        );
        assert_eq!(
            SecurableChain::from_elements(Vec::new()),
            Err(ChainError::Empty)
        );
        let location = SecurableChain::root(ChainElement::unowned(SecurableRef::new(
            SecurableType::ExternalLocation,
            "loc",
        )))
        .expect("storage root");
        assert!(
            location
                .child(ChainElement::unowned(SecurableRef::table("t")))
                .is_err()
        );
    }

    #[test]
    fn empty_owner_is_unowned() {
        assert_eq!(
            ChainElement::new(SecurableRef::catalog("c"), Some("")).owner_principal_id(),
            None
        );
    }
}
