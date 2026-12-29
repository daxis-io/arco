//! Point transactions: one or more commands staged on one pinned HEAD.

use super::*;
use crate::format::{Cell, MAX_VALUE};

const MAX_COMMANDS: u8 = 64;
const MAX_UNITS: u32 = 16;
const MAX_KEYS: u32 = 32;
const MAX_CELLS: u64 = 16_000_000;
/// A further command joins only while the largest one still fits after it.
const JOIN_BYTES: usize = 950_272;
const JOIN_PAGES: usize = 670;

/// One pinned transaction. It authorizes nothing and keeps no retry receipt.
///
/// It starts with one open command. [`PointTxn::next_command`] opens another in
/// the same revision. After any error the open command cannot be published, but
/// [`PointTxn::exclude_command`] removes it and leaves nothing behind.
pub struct PointTxn {
    pub(super) authority: Authority,
    pub(super) session: Session,
    base: Token,
    pub(super) trees: [Ref; 2],
    /// Trees before the open command.
    start: [Ref; 2],
    pub(super) revision: u64,
    pub(super) attempt: String,
    pub(super) logical_id: String,
    pub(super) now_ms: i64,
    pub(super) restored: bool,
    restore_generation: u64,
    /// Commands before the open one.
    commands: u8,
    /// Cells that those commands wrote.
    written: BTreeSet<String>,
    /// Keys the open command used, and the most units of one change to each.
    keys: BTreeMap<String, u32>,
    /// Units of all changes of the open command, also repeated ones to one key.
    units: u32,
    /// Pages that the closed commands staged and still need.
    pub(super) accepted: StagedPages,
    failed: bool,
}

/// Consumed preparation state from a successful versioned HEAD write.
/// This is speculative write input, never a current read or an authorization.
pub struct Successor {
    pub(super) owner: Arc<Context>,
    pub(super) head: Head,
    pub(super) version: String,
}

impl Authority {
    /// Pins one revision and opens the first command on it.
    pub async fn begin_points(&self) -> Result<PointTxn> {
        let session = self.pin().await?;
        self.points_session(session)
    }

    /// Pins through the authority backend and reads immutable objects through a
    /// second handle to the same physical root. Publication uses the authority
    /// backend and its exact pinned version.
    ///
    /// The caller owns the physical binding and must recheck its admission before
    /// releasing any read-only result. Scope equality alone does not prove the
    /// handles name the same physical store.
    pub async fn begin_points_with_immutable_reads(
        &self,
        reads: ScopedAuthorityStore,
    ) -> Result<PointTxn> {
        if reads.scope() != self.context.storage.scope() {
            return Err(invalid("immutable read scope"));
        }
        let mut session = self.pin().await?;
        session.immutable_reads = Some(reads);
        self.points_session(session)
    }

    /// Prepares against the last successful publication without a new HEAD read.
    /// Reads and errors are speculative until the HEAD write; pin again before
    /// reporting validation or a replay.
    pub fn begin_successor(&self, successor: Successor) -> Result<PointTxn> {
        if !Arc::ptr_eq(&self.context, &successor.owner) {
            return Err(invalid("successor belongs to another authority"));
        }
        self.points_session(Session::new(
            successor.head,
            successor.version,
            Work::default(),
        ))
    }

    /// Opens the commit that puts the catalog tree of `source` back.
    ///
    /// The records tree stays current and `restore_generation` rises. The caller
    /// adds the records of the restore itself. It must have fenced the owners of
    /// affected tables before, which this engine cannot check.
    pub async fn begin_restore(&self, source: &Token) -> Result<PointTxn> {
        if self.is_identity() {
            return Err(Error::Unsupported("tenant identity restore"));
        }
        let mut session = self.pin().await?;
        self.check_token(source, &mut session).await?;
        let mut txn = self.points_session(session)?;
        txn.trees[CATALOG] = source.root.catalog.clone();
        txn.start = txn.trees.clone();
        txn.restored = true;
        txn.restore_generation = txn
            .restore_generation
            .checked_add(1)
            .ok_or_else(|| invalid("restore generation overflow"))?;
        Ok(txn)
    }

    /// Samples the clock here, after the previous revision is proved published.
    fn points_session(&self, mut session: Session) -> Result<PointTxn> {
        let head = &session.head.metadata;
        let revision = head
            .current
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("revision overflow"))?;
        let attempt = new_id();
        let logical_id = format::commit_id(self.scope(), &head.allocation, revision, &attempt)?;
        let trees = [head.current.catalog.clone(), head.current.records.clone()];
        session.staging = Some(revision);
        session.keep_pages();
        Ok(PointTxn {
            authority: self.clone(),
            base: self.token(session.head.metadata.current.clone()),
            restore_generation: session.head.metadata.restore_generation,
            session,
            start: trees.clone(),
            trees,
            revision,
            attempt,
            logical_id,
            now_ms: now_ms()?,
            restored: false,
            commands: 0,
            written: BTreeSet::new(),
            keys: BTreeMap::new(),
            units: 0,
            accepted: StagedPages::new(),
            failed: false,
        })
    }

    /// Replaces one cell, or removes it for `None`. Returns the new page or the two
    /// pages it was cut into, and `None` if there was nothing to remove.
    async fn rewrite(
        &self,
        page: &Ref,
        key: &str,
        cell: Option<Cell>,
        session: &mut Session,
    ) -> Result<Option<Vec<Node>>> {
        let node = self.page(page, session).await?;
        match node.as_ref() {
            Node::Leaf(cells) => {
                session.work.rows_examined += cells.len() as u64;
                let mut cells = cells.clone();
                let place = cells.binary_search_by(|(candidate, _)| candidate.as_str().cmp(key));
                match (place, cell) {
                    (Ok(at), Some(cell)) => cells[at].1 = cell,
                    (Err(at), Some(cell)) => cells.insert(at, (key.to_owned(), cell)),
                    (Ok(at), None) => {
                        cells.remove(at);
                    }
                    (Err(_), None) => return Ok(None),
                }
                Ok(Some(tree::cut(Node::Leaf(cells))?))
            }
            Node::Branch(children) => {
                let mut children = children.clone();
                let at = tree::child_for(&children, key);
                let child = children[at].clone();
                let change = Box::pin(self.rewrite(&child, key, cell, session));
                let Some(mut parts) = change.await? else {
                    return Ok(None);
                };
                let mut replaced = at..at + 1;
                if children.len() > 1
                    && parts.len() == 1
                    && let Some(small) = parts.pop_if(|part| tree::underfull(part))
                {
                    let right = at + 1 < children.len();
                    let other = if right { at + 1 } else { at - 1 };
                    let sibling = self.page(&children[other], session).await?;
                    let sibling = sibling.as_ref().clone();
                    let union = if right {
                        tree::join(small, sibling)?
                    } else {
                        tree::join(sibling, small)?
                    };
                    parts = tree::cut(union)?;
                    replaced = at.min(other)..at.max(other) + 1;
                }
                let parts = parts
                    .into_iter()
                    .map(|part| self.stage(part, session))
                    .collect::<Result<Vec<_>>>()?;
                children.splice(replaced, parts);
                Ok(Some(tree::cut(Node::Branch(children))?))
            }
        }
    }

    fn stage(&self, node: Node, session: &mut Session) -> Result<Ref> {
        let revision = session
            .staging
            .ok_or_else(|| invalid("nothing is being staged"))?;
        let (page, bytes) = format::encode_page(self.scope(), &node, revision)?;
        session.work.nodes_hashed += 1;
        session.work.bytes_hashed += page.bytes;
        session.pending.insert(
            page.digest.clone(),
            Arc::new(StagedPage {
                reference: page.clone(),
                node: Arc::new(node),
                bytes,
            }),
        );
        Ok(page)
    }

    /// Applies one change to a whole tree and returns its new root page.
    async fn change(
        &self,
        root: &Ref,
        key: &str,
        cell: Option<Cell>,
        session: &mut Session,
    ) -> Result<Option<Ref>> {
        let Some(mut parts) = self.rewrite(root, key, cell, session).await? else {
            return Ok(None);
        };
        if parts.len() == 2 {
            let children = parts
                .into_iter()
                .map(|part| self.stage(part, session))
                .collect::<Result<Vec<_>>>()?;
            return self.stage(Node::Branch(children), session).map(Some);
        }
        let node = parts.pop().ok_or_else(|| invalid("empty change"))?;
        // A root with one child is replaced by that child, on every level.
        let mut only = match node {
            Node::Branch(mut children) if children.len() == 1 => children.remove(0),
            node => return self.stage(node, session).map(Some),
        };
        loop {
            match self.page(&only, session).await?.as_ref() {
                Node::Branch(children) if children.len() == 1 => only = children[0].clone(),
                _ => return Ok(Some(only)),
            }
        }
    }

    /// Recheck the final bytes before publishing, even for pages reused by
    /// several commands. The checked node must describe the edges we followed.
    pub(super) fn staged_pages(&self, trees: &[Ref; 2], session: &Session) -> Result<Pages> {
        session.collect_staged(trees, |page| {
            let node = format::decode_page(self.scope(), &page.reference, &page.bytes)?;
            if node != *page.node {
                return Err(invalid("staged node differs from its bytes"));
            }
            Ok(page.bytes.clone())
        })
    }
}

impl Session {
    pub(super) fn staged_page(&self, page: &Ref) -> Result<&Arc<StagedPage>> {
        let staged = self
            .pending
            .get(&page.digest)
            .ok_or_else(|| invalid("staged page is missing"))?;
        if staged.reference != *page {
            return Err(invalid("staged page differs from its reference"));
        }
        Ok(staged)
    }

    /// Follow only the two roots' reachable pages from the open revision.
    /// Between commands use the immutable nodes checked at encoding, avoiding
    /// a decode of every page in every prefix of a group.
    fn collect_staged<T>(
        &self,
        trees: &[Ref; 2],
        mut collect: impl FnMut(&Arc<StagedPage>) -> Result<T>,
    ) -> Result<BTreeMap<String, T>> {
        let mut pages = BTreeMap::new();
        let mut open = Vec::from(trees.each_ref());
        while let Some(page) = open.pop() {
            if self.staging != Some(page.revision) {
                continue;
            }
            let staged = self.staged_page(page)?;
            if pages.contains_key(&page.digest) {
                continue;
            }
            if let Node::Branch(children) = staged.node.as_ref() {
                open.extend(children);
            }
            pages.insert(page.digest.clone(), collect(staged)?);
        }
        Ok(pages)
    }
}

impl PointTxn {
    /// The exact revision pinned for reads and validation before publication.
    pub fn base_token(&self) -> &Token {
        &self.base
    }

    /// Compares the physical binding, storage version and complete pinned HEAD.
    /// A permission advance or maintenance write changes the base even when the
    /// revision and both tree roots stay the same. Staged changes do not count.
    pub fn same_base(&self, other: &Self) -> bool {
        self.authority
            .matches_root(&other.authority.context.storage)
            && self.same_selection(&other.session)
    }

    fn same_selection(&self, other: &Session) -> bool {
        self.session.version == other.version && self.session.head == other.head
    }

    /// Authenticates both pinned roots without consulting cached pages or
    /// indexes. Uses the bound immutable reader and keeps the checked pages
    /// for this command. No additional HEAD read is needed.
    pub async fn verify_pinned_roots(&mut self) -> Result<()> {
        self.session.forget_reads();
        let result = self
            .authority
            .fresh_reader()
            .verify_roots(&mut self.session, RootCheck::All)
            .await;
        self.failed |= result.is_err();
        result.map(|_| ())
    }

    /// Pins HEAD again after reading and authenticates the roots if it still
    /// selects the exact base. On movement the caller must reconsider the
    /// decision from a new pin. An error leaves the check unresolved.
    pub async fn base_is_current(&self) -> Result<(bool, Work)> {
        let reader = self.authority.fresh_reader();
        let mut current = reader.pin().await?;
        let same = self.same_selection(&current);
        if same {
            current.immutable_reads = self.session.immutable_reads.clone();
            reader.verify_roots(&mut current, RootCheck::All).await?;
        }
        Ok((same, current.work))
    }

    /// The permission position of the pinned HEAD. Without one nobody may be
    /// admitted.
    pub fn permissions(&self) -> Option<&Permissions> {
        self.session.head.metadata.permissions.as_ref()
    }

    /// The immutable permission checkpoint selected by this pin, if any.
    pub fn permission_checkpoint(&self) -> Option<&PermissionCheckpoint> {
        self.session.head.metadata.permission_checkpoint.as_ref()
    }

    /// The allocation that the pinned HEAD belongs to.
    pub fn allocation(&self) -> Allocation {
        self.session.head.metadata.allocation
    }

    /// Stable identity that receipts and audit rows store before the state is hashed.
    pub fn logical_id(&self) -> &str {
        &self.logical_id
    }

    /// Candidate revision, which is selected only if publication succeeds.
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Restore generation of the candidate revision.
    pub fn restore_generation(&self) -> u64 {
        self.restore_generation
    }

    /// Number of the open command inside its revision.
    pub fn command(&self) -> u8 {
        self.commands
    }

    /// Everything needed to resolve this attempt after a lost reply.
    pub fn attempt(&self) -> Attempt {
        Attempt {
            scope: self.authority.scope().to_owned(),
            allocation: self.authority.context.allocation,
            revision: self.revision,
            commit_id: self.logical_id.clone(),
            base: self.session.version.clone(),
            base_sequence: self.session.head.metadata.write.sequence,
        }
    }

    /// Resolves a retained source identity in this pinned history.
    pub async fn source_token(&mut self, id: &str, revision: u64) -> Result<Token> {
        let root = self
            .authority
            .root_at(revision, Need::Root, &mut self.session)
            .await;
        let result = root.and_then(|root| {
            if root.commit_id == id {
                Ok(self.authority.token(root))
            } else {
                Err(invalid("receipt source is not selected"))
            }
        });
        self.failed |= result.is_err();
        result
    }

    /// Charges one key to the open command. Nothing is read or staged if it fails.
    fn charge(&mut self, key: &str, units: u32) -> Result<()> {
        if self.failed {
            return Err(invalid("poisoned transaction"));
        }
        if !format::is_key(key) {
            return Err(Error::Limit("key"));
        }
        if self.authority.is_identity() && tree_of(key) == CATALOG {
            return Err(Error::Unsupported("catalog key in tenant identity"));
        }
        if units > 0 && self.written.contains(key) {
            return Err(Error::NextRevision);
        }
        let before = self.keys.get(key).copied();
        let after = before.unwrap_or(0).max(units);
        // Each change rewrites a path, so a second one to the same key costs again.
        let units = self.units + units;
        // A removal may also read a sibling on every level, so it counts twice.
        let count = |units: u32| units.max(1);
        let keys = self.keys.values().map(|units| count(*units)).sum::<u32>() + count(after)
            - before.map_or(0, count);
        if units > MAX_UNITS || keys > MAX_KEYS {
            return Err(Error::Limit("keys of one command"));
        }
        self.keys.insert(key.to_owned(), after);
        self.units = units;
        Ok(())
    }

    /// Reads bytes and committed generation. A staged cell has no generation yet.
    pub async fn get(&mut self, key: &str) -> Result<Option<(Vec<u8>, Option<u64>)>> {
        Ok(self
            .get_with_expiry(key)
            .await?
            .map(|(value, generation, _)| (value, generation)))
    }

    /// Reads the stored expiry hint without filtering expired values.
    pub async fn get_with_expiry(
        &mut self,
        key: &str,
    ) -> Result<Option<(Vec<u8>, Option<u64>, Option<i64>)>> {
        let result = async {
            self.charge(key, 0)?;
            let tree = self.trees[tree_of(key)].clone();
            let Some(cell) = self.authority.cell(&tree, key, &mut self.session).await? else {
                return Ok(None);
            };
            let generation = (cell.generation != self.revision).then_some(cell.generation);
            let expiry = cell.expires_at_ms;
            Ok(Some((inline(cell)?, generation, expiry)))
        }
        .await;
        self.failed |= result.is_err();
        result
    }

    /// Stages one value. Nothing is published.
    pub async fn put(&mut self, key: &str, value: Vec<u8>) -> Result<()> {
        self.put_cell(key, value, None).await
    }

    /// Stages a value with the time from which cleaning may remove it.
    /// The time does not change what reads return.
    pub async fn put_with_expiry(&mut self, key: &str, value: Vec<u8>, expiry: i64) -> Result<()> {
        if expiry <= 0 {
            self.failed = true;
            return Err(invalid("expiry must be positive"));
        }
        self.put_cell(key, value, Some(expiry)).await
    }

    async fn put_cell(&mut self, key: &str, value: Vec<u8>, expiry: Option<i64>) -> Result<()> {
        if value.len() > MAX_VALUE {
            self.failed = true;
            return Err(Error::Limit("value"));
        }
        // The node can now outlive this call. Never retain arbitrary spare
        // capacity from a caller's scratch buffer in a staged page.
        let value = if value.capacity() > MAX_VALUE {
            value.into_boxed_slice().into_vec()
        } else {
            value
        };
        let cell = Cell {
            generation: self.revision,
            expires_at_ms: expiry,
            value,
            object: None,
        };
        self.change(key, Some(cell)).await.map(|_| ())
    }

    /// Stages the removal of one cell and returns whether it was there.
    /// Older revisions keep it.
    pub async fn remove(&mut self, key: &str) -> Result<bool> {
        self.change(key, None).await
    }

    async fn change(&mut self, key: &str, cell: Option<Cell>) -> Result<bool> {
        let result = async {
            self.charge(key, if cell.is_some() { 1 } else { 2 })?;
            let at = tree_of(key);
            let tree = self.trees[at].clone();
            let changed = self
                .authority
                .change(&tree, key, cell, &mut self.session)
                .await?;
            let Some(changed) = changed else {
                return Ok(false);
            };
            if changed.count > tree.count && changed.count > MAX_CELLS {
                return Err(Error::Backpressure("the tree is full"));
            }
            self.trees[at] = changed;
            Ok(true)
        }
        .await;
        self.failed |= result.is_err();
        result
    }

    /// Checks absence before the open command. The HEAD write fences the result.
    pub async fn assert_absent(&mut self, key: &str) -> Result<()> {
        let result = async {
            self.charge(key, 0)?;
            let tree = self.start[tree_of(key)].clone();
            match self.authority.cell(&tree, key, &mut self.session).await? {
                Some(_) => Err(invalid("point absence precondition")),
                None => Ok(()),
            }
        }
        .await;
        self.failed |= result.is_err();
        result
    }

    /// Closes the open command and opens another one in the same revision.
    ///
    /// `NextRevision` means that the revision has no room for a largest command.
    /// Tenant identity always takes one command per revision.
    /// The closed commands can still be published.
    pub fn next_command(&mut self) -> Result<u8> {
        if self.failed {
            return Err(invalid("poisoned transaction"));
        }
        if self.trees == self.start && !(self.restored && self.commands == 0) {
            return Err(invalid("empty command"));
        }
        if self.authority.is_identity() {
            return Err(Error::NextRevision);
        }
        let staged = self
            .session
            .collect_staged(&self.trees, |page| Ok(page.clone()))?;
        let recent = self.session.head.pages();
        let bytes: usize = staged
            .values()
            .map(|page| &page.bytes)
            .chain(recent.values())
            .map(Bytes::len)
            .sum();
        if self.commands + 1 >= MAX_COMMANDS
            || bytes > JOIN_BYTES
            || staged.len() + recent.len() > JOIN_PAGES
        {
            return Err(Error::NextRevision);
        }
        self.commands += 1;
        self.start = self.trees.clone();
        // Pages that a later page of the same command replaced are dropped here.
        self.session.pending = staged.clone();
        self.accepted = staged;
        self.units = 0;
        self.session.next_command();
        let keys = std::mem::take(&mut self.keys);
        self.written.extend(
            keys.into_iter()
                .filter(|(_, units)| *units > 0)
                .map(|(key, _)| key),
        );
        Ok(self.commands)
    }

    /// Drops everything the open command did, also after an error.
    pub fn exclude_command(&mut self) {
        self.trees = self.start.clone();
        self.keys.clear();
        self.units = 0;
        self.session.pending = self.accepted.clone();
        self.session.next_command();
        self.failed = false;
    }

    /// Did the pinned operation depend on a packed page or revision?
    /// This includes cache hits and earlier commands on the same selection.
    pub fn used_pack(&self) -> bool {
        self.session.used_pack
    }

    /// Work so far, without fixture setup.
    pub fn work(&self) -> &Work {
        &self.session.work
    }

    /// Whether a publication would select the pinned trees again.
    pub(super) fn unchanged(&self) -> bool {
        let current = &self.session.head.metadata.current;
        self.trees[CATALOG] == current.catalog
            && self.trees[RECORDS] == current.records
            && !self.restored
    }

    /// Whether the open command may be published.
    pub(super) fn ready(&self) -> Result<()> {
        if self.failed {
            Err(invalid("poisoned transaction"))
        } else if self.unchanged() {
            Err(invalid("empty point transaction"))
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::test_support::Backend;

    #[tokio::test]
    async fn staging_shares_only_exact_references_and_keeps_reachable_children() {
        let backend = Arc::new(Backend::default());
        let authority = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
        authority.initialize_empty().await.unwrap();
        let mut txn = authority.begin_points().await.unwrap();
        for i in 0..16 {
            txn.put(&format!("kv/{i:02}"), vec![i]).await.unwrap();
        }
        txn.next_command().unwrap();
        txn.put("kv/16", vec![16]).await.unwrap();
        txn.put("receipt/a", vec![17]).await.unwrap();
        txn.next_command().unwrap();

        let root = txn.trees[CATALOG].clone();
        assert!(root.level > 0);
        let node = authority.page(&root, &mut txn.session).await.unwrap();
        assert!(Arc::ptr_eq(&node, &txn.accepted[&root.digest].node));
        let mut wrong = root;
        wrong.count += 1;
        assert!(authority.page(&wrong, &mut txn.session).await.is_err());
        assert!(
            txn.session
                .collect_staged(&[wrong, txn.trees[RECORDS].clone()], |_| Ok(()))
                .is_err()
        );

        txn.put("kv/17", vec![18]).await.unwrap();
        txn.exclude_command();
        let (token, _) = txn.publish().await.unwrap();
        let reader = authority.cold();
        for i in 0..17 {
            let (value, _) = reader.get_at(&token, &format!("kv/{i:02}")).await.unwrap();
            assert_eq!(value, Some(vec![i]));
        }
        assert_eq!(
            reader.get_at(&token, "receipt/a").await.unwrap().0,
            Some(vec![17])
        );
        assert_eq!(reader.get_at(&token, "kv/17").await.unwrap().0, None);
    }

    #[tokio::test]
    async fn a_staged_leaf_does_not_retain_unbounded_spare_capacity() {
        let backend = Arc::new(Backend::default());
        let authority = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
        authority.initialize_empty().await.unwrap();
        let mut txn = authority.begin_points().await.unwrap();
        let mut value = Vec::with_capacity(4 * MAX_VALUE);
        value.push(1);
        txn.put("kv/a", value).await.unwrap();
        let staged = txn.session.staged_page(&txn.trees[CATALOG]).unwrap();
        assert!(
            matches!(staged.node.as_ref(), Node::Leaf(cells) if cells[0].1.value.capacity() <= MAX_VALUE)
        );
    }

    #[tokio::test]
    async fn publication_still_checks_staged_bytes_before_writing() {
        let backend = Arc::new(Backend::default());
        let authority = Authority::new(backend.storage("workspace"), FIXTURE_ALLOCATION);
        authority.initialize_empty().await.unwrap();
        backend.counts.reset();
        let mut txn = authority.begin_points().await.unwrap();
        txn.put("kv/a", vec![1]).await.unwrap();
        let staged = txn
            .session
            .pending
            .get_mut(&txn.trees[CATALOG].digest)
            .unwrap();
        Arc::get_mut(staged).unwrap().bytes = Bytes::new();
        assert!(matches!(
            txn.publish().await,
            Err(Error::Invalid("page digest"))
        ));
        assert_eq!(backend.counts.snapshot()[4], 0);
    }
}
