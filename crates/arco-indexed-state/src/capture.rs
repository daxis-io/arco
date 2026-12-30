//! Read-only frozen selections. Retention and admission belong to the catalog owner.
use super::*;

/// Reads of one inventory step. One page always fits, also in a cold cache.
const STEP_BUDGET: Budget = Budget {
    reads: 64,
    bytes: 2_621_440,
};

/// A bounded exact-read session with no publication or retention capability.
pub struct CapturedRevision {
    authority: Authority,
    session: Session,
    encoded: Bytes,
    selected: Token,
    /// Only identity retains pages across calls, bounded by this total key count.
    remaining_keys: Option<usize>,
}

/// In-process traversal of one frozen revision; no retention or deletion authority.
/// Progress survives bounded steps, but is not a durable restart checkpoint.
pub struct DependencyInventory {
    authority: Authority,
    encoded: Bytes,
    selected: Token,
    pending: Vec<Ref>,
    seen: BTreeSet<(u64, String)>,
    paths: BTreeSet<String>,
}

impl DependencyInventory {
    /// Reads at most eight new pages, within the normal range/byte session limits.
    /// Errors and cancellation leave progress unchanged. Each step uses cold caches.
    /// The owner admission check runs after reads, before any progress is committed.
    pub async fn advance<F>(&mut self, admit: impl FnOnce() -> F) -> Result<Work>
    where
        F: std::future::Future<Output = Result<()>>,
    {
        if self.pending.is_empty() {
            admit().await?;
            return Ok(Work::default());
        }
        let cold = self.authority.cold();
        let mut captured = cold.decode_capture_at(&self.encoded, Some(&self.selected))?;
        captured.session.read_paths = Some(Default::default());
        captured.session.budget = STEP_BUDGET;
        let token = captured.token().clone();
        cold.check_token(&token, &mut captured.session).await?;
        let mut pending = self.pending.clone();
        let mut added = BTreeSet::new();
        while added.len() < 8 {
            let Some(reference) = pending.pop() else {
                break;
            };
            // The same bytes created by two revisions are in two places.
            let place = (reference.revision, reference.digest.clone());
            if self.seen.contains(&place) || added.contains(&place) {
                continue;
            }
            if self.seen.len() + added.len() >= 100_000 {
                return Err(Error::Backpressure("capture inventory total page budget"));
            }
            let node = match cold.page(&reference, &mut captured.session).await {
                Ok(node) => node,
                Err(Error::Backpressure(READ_BUDGET)) if !added.is_empty() => {
                    pending.push(reference);
                    break;
                }
                Err(error) => return Err(error),
            };
            added.insert(place);
            if let Node::Branch(children) = node.as_ref() {
                pending.extend(children.iter().cloned());
            }
        }
        admit().await?;
        self.pending = pending;
        self.seen.extend(added);
        self.paths
            .extend(captured.session.read_paths.take().unwrap_or_default());
        Ok(captured.session.work)
    }

    /// Returns the complete conservative object inventory only after traversal ends.
    pub fn paths(&self) -> Option<Vec<String>> {
        self.pending
            .is_empty()
            .then(|| self.paths.iter().cloned().collect())
    }
}

/// Cold exact point-read results and the immutable objects consulted.
/// Object liveness and retention remain the catalog owner's responsibility.
pub struct ObservedRead {
    /// Results in requested order, including absence and duplicate keys.
    pub values: Vec<Option<Vec<u8>>>,
    /// Conservative sorted immutable object paths, including searched directories.
    pub paths: Vec<String>,
    /// Work for this cold request only.
    pub work: Work,
}

impl Authority {
    /// Selects one coherent current HEAD for an externally coordinated capture.
    /// This does not publish a retained root or protect any dependency.
    pub async fn capture_current(&self) -> Result<CapturedRevision> {
        let session = self.pin().await?;
        let selected = self.token(session.head.metadata.current.clone());
        self.freeze(session, selected)
    }

    /// Freezes an exact selected revision, including a packed or archived revision.
    /// This authenticates membership and the root page without protecting dependencies.
    pub async fn capture_at(&self, token: &Token) -> Result<CapturedRevision> {
        if token.scope != self.context.scope {
            return Err(invalid("token scope"));
        }
        let mut captured = self.freeze(self.pin().await?, token.clone())?;
        captured.verify_selected_root().await?;
        Ok(captured)
    }

    fn freeze(&self, session: Session, selected: Token) -> Result<CapturedRevision> {
        let encoded = session.head.encode()?;
        Ok(CapturedRevision::new(self, session, encoded, selected))
    }

    /// Decodes a frozen selection supplied by a trusted capture-record owner.
    /// The owner must validate provenance, deadline and protection independently.
    pub fn decode_capture(&self, bytes: &[u8]) -> Result<CapturedRevision> {
        self.decode_capture_at(bytes, None)
    }

    /// Reopens a frozen selection with its optional explicit revision.
    ///
    /// The capture owner must bind the revision to the record. Membership is
    /// checked by reads and inventories, or explicitly with `verify_selected_root`.
    pub fn decode_capture_at(
        &self,
        bytes: &[u8],
        token: Option<&Token>,
    ) -> Result<CapturedRevision> {
        let encoded = Bytes::copy_from_slice(bytes);
        let head = self.open_head(&encoded)?;
        let current = &head.metadata.current;
        let selected = token
            .cloned()
            .unwrap_or_else(|| self.token(current.clone()));
        if selected.scope != self.context.scope || selected.revision() > current.revision {
            return Err(invalid("captured token scope or sequence"));
        }
        Ok(CapturedRevision::new(
            self,
            Session::new(head, String::new(), Work::default()),
            encoded,
            selected,
        ))
    }
}

impl PointTxn {
    /// Freeze just the pinned tenant identity base for permanent setup proof.
    /// This opens a separate bounded read session on the same HEAD. It does
    /// not sample a newer selection or expose any changes staged by the caller.
    pub fn capture_base(&self) -> Result<CapturedRevision> {
        if !self.authority.is_identity() {
            return Err(Error::Unsupported("tenant identity proof on catalog root"));
        }
        let session = Session::new(
            self.session.head.clone(),
            self.session.version.clone(),
            Work::default(),
        );
        self.authority.freeze(session, self.base_token().clone())
    }
}

impl CapturedRevision {
    fn new(authority: &Authority, mut session: Session, encoded: Bytes, selected: Token) -> Self {
        let remaining_keys = authority.is_identity().then_some(MAX_LOOKUP_KEYS);
        if remaining_keys.is_some() {
            session.keep_pages();
        }
        Self {
            authority: authority.clone(),
            session,
            encoded,
            selected,
            remaining_keys,
        }
    }

    /// Starts a fresh point-read budget on this exact frozen selection.
    /// No live HEAD read, retention protection or new freshness evidence.
    #[must_use]
    pub fn new_session(&self) -> Self {
        Self::new(
            &self.authority,
            Session::new(
                self.session.head.clone(),
                self.session.version.clone(),
                Work::default(),
            ),
            self.encoded.clone(),
            self.selected.clone(),
        )
    }

    /// Inventories object paths needed to read this revision under a frozen HEAD.
    ///
    /// Traverses every current-state page using a fresh cache and the existing
    /// point-read budget and a 256-page traversal limit.
    /// Errors return no partial inventory.
    /// Paths can conservatively include directories searched during resolution.
    /// This neither registers protection nor inventories other historical tokens.
    pub async fn dependency_paths(&self) -> Result<(Vec<String>, Work)> {
        let cold = self.authority.cold();
        let mut captured = cold.decode_capture_at(&self.encoded, Some(&self.selected))?;
        captured.session.read_paths = Some(Default::default());
        let token = captured.token().clone();
        cold.check_token(&token, &mut captured.session).await?;
        let mut pending: Vec<Ref> = token.root.trees().into_iter().cloned().collect();
        let mut seen = BTreeSet::new();
        while let Some(reference) = pending.pop() {
            let place = (reference.revision, reference.digest.clone());
            if seen.contains(&place) {
                continue;
            }
            // Inline pages are bounded by HEAD; external pages by the read budget.
            if seen.len() >= 256 {
                return Err(Error::Backpressure("capture inventory page budget"));
            }
            let node = cold.page(&reference, &mut captured.session).await?;
            seen.insert(place);
            if let Node::Branch(children) = node.as_ref() {
                pending.extend(children.iter().cloned());
            }
        }
        Ok((
            captured
                .session
                .read_paths
                .take()
                .unwrap_or_default()
                .into_iter()
                .collect(),
            captured.session.work,
        ))
    }

    /// Starts a resumable cold traversal, off the foreground mutation path.
    /// Complete paths remain unavailable until every selected page is visited.
    pub fn inventory(&self) -> DependencyInventory {
        DependencyInventory {
            authority: self.authority.clone(),
            encoded: self.encoded.clone(),
            selected: self.selected.clone(),
            pending: self.selected.root.trees().into_iter().cloned().collect(),
            seen: BTreeSet::new(),
            paths: Default::default(),
        }
    }

    /// Reads requested keys through cold caches and reports every consulted object.
    /// The source remains frozen; no live HEAD selection or retention mutation occurs.
    pub async fn get_many_cold(&self, keys: &[&str]) -> Result<ObservedRead> {
        let cold = self.authority.cold();
        let mut captured = cold.decode_capture_at(&self.encoded, Some(&self.selected))?;
        captured.session.read_paths = Some(Default::default());
        captured.session.keep_pages();
        let values = captured.get_many(keys).await?;
        Ok(ObservedRead {
            values,
            paths: captured
                .session
                .read_paths
                .take()
                .unwrap_or_default()
                .into_iter()
                .collect(),
            work: captured.session.work,
        })
    }

    /// Returns the selected token. A decoded capture must prove its membership before use.
    pub fn token(&self) -> &Token {
        &self.selected
    }

    /// Verifies exact membership and authenticates the selected root page.
    pub async fn verify_selected_root(&mut self) -> Result<()> {
        self.authority
            .check_token(&self.selected, &mut self.session)
            .await?;
        for tree in self.selected.root.trees() {
            self.authority.page(tree, &mut self.session).await?;
        }
        Ok(())
    }

    /// Returns bounded canonical HEAD bytes for the capture-record owner.
    pub fn encoded(&self) -> &[u8] {
        &self.encoded
    }

    /// Returns cumulative engine work; capture-record I/O is accounted by its owner.
    pub fn work(&self) -> &Work {
        &self.session.work
    }

    fn start_lookup(&mut self, count: usize) -> Result<()> {
        if let Some(remaining) = &mut self.remaining_keys {
            // Charge before the first await. Failed or cancelled reads may have
            // populated the retained page, pack index and whole pack caches.
            *remaining = remaining
                .checked_sub(count)
                .ok_or(Error::Limit("keys of one identity session"))?;
        } else {
            // Whole packs serve one call in a long-lived catalog capture.
            self.session.forget_packs();
        }
        Ok(())
    }

    /// Returns a permanent identity record and its original commit ID.
    /// Proves both the original cell and its unchanged generation, bytes and
    /// absence of expiry at this selection, using only the captured history.
    /// Charges one key per distinct revision before any I/O.
    pub async fn permanent_identity_record(
        &mut self,
        key: &str,
        revision: u64,
    ) -> Result<(Vec<u8>, String)> {
        check_keys(&[key])?;
        if !self.authority.is_identity()
            || tree_of(key) != RECORDS
            || revision == 0
            || revision > self.selected.revision()
        {
            return Err(invalid("identity record scope or revision"));
        }
        let same = revision == self.selected.revision();
        self.start_lookup(if same { 1 } else { 2 })?;
        self.authority
            .check_token(&self.selected, &mut self.session)
            .await?;
        let source = self
            .authority
            .root_at(revision, Need::Pages, &mut self.session)
            .await?;
        let original = self
            .authority
            .cell(&source.records, key, &mut self.session)
            .await?
            .ok_or_else(|| invalid("missing original identity record"))?;
        if original.generation != revision || original.expires_at_ms.is_some() {
            return Err(invalid("identity record generation or expiry"));
        }
        if !same {
            let current = self
                .authority
                .cell(&self.selected.root.records, key, &mut self.session)
                .await?;
            if current.as_ref() != Some(&original) {
                return Err(invalid("permanent identity record changed"));
            }
        }
        Ok((inline(original)?, source.commit_id))
    }

    /// Reads 1..=32 keys in order under this frozen selection and session budget.
    /// Tenant identity counts 32 keys across all calls, including duplicates.
    /// Use [`Self::new_session`] for the next group on the same selection.
    /// It never consults live HEAD or creates retention protection.
    pub async fn get_many(&mut self, keys: &[&str]) -> Result<Vec<Option<Vec<u8>>>> {
        check_keys(keys)?;
        self.start_lookup(keys.len())?;
        let token = self.token().clone();
        self.authority
            .check_token(&token, &mut self.session)
            .await?;
        let mut values = Vec::with_capacity(keys.len());
        for key in keys {
            values.push(
                self.authority
                    .value(token.tree(key), key, &mut self.session)
                    .await?,
            );
        }
        Ok(values)
    }
}
