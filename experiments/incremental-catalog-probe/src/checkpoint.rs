//! Authenticated history and page locations; changed metadata shares one upload.
use super::*;

const HEAD_FORMAT: &str = "arco-indexed-journal-probe-v4";
const PREFIX: &str = "experiments/indexed-journal-v3/checkpoints/";
const MAX_READS: u64 = 128;
const MAX_READ_BYTES: u64 = 8 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pointer {
    page: Ref,
    path: String,
    offset: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Archive {
    root: Pointer,
    pub through: u64,
}

#[derive(Clone, Serialize, Deserialize)]
pub(super) enum Page {
    Leaf(Vec<(String, Cell)>),
    Branch(Vec<Pointer>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Location {
    pack: PackRef,
    span: Span,
}

pub(super) type Pages = BTreeMap<String, (Ref, Arc<Page>)>;
pub(super) type CachedPages = BTreeMap<String, (Ref, Arc<Page>, usize, u64)>;

struct Candidate {
    retired_path: String,
    path: String,
    bytes: Vec<u8>,
    archive: Archive,
    emitted: BTreeMap<String, Pointer>,
}

fn path_valid(path: &str) -> bool {
    path.strip_prefix(PREFIX)
        .and_then(|p| p.strip_suffix(".bin"))
        .is_some_and(hex_hash)
}

fn validate(pointer: &Pointer) -> Result<()> {
    index::validate_ref(&pointer.page)?;
    if !path_valid(&pointer.path)
        || pointer
            .offset
            .checked_add(pointer.page.bytes as u64)
            .is_none_or(|end| end > MAX_PACK_BYTES as u64)
    {
        return Err(invalid("checkpoint pointer extent or path"));
    }
    Ok(())
}

pub(super) fn validate_archive(archive: &Archive) -> Result<()> {
    validate(&archive.root)?;
    if archive.root.page.count == 0 || archive.through == u64::MAX {
        return Err(invalid("checkpoint history bound"));
    }
    Ok(())
}

pub(super) fn valid_format(head: &Head) -> bool {
    head.format
        == if head.archive.is_some() {
            HEAD_FORMAT
        } else {
            FORMAT
        }
}

// Reuse ordered-page width/depth/count/key/value validation, with a distinct codec domain.
fn describe(scope: &str, page: &Page) -> Result<(Ref, Vec<u8>)> {
    let logical = match page {
        Page::Leaf(rows) => Node::Leaf(rows.clone()),
        Page::Branch(children) => Node::Branch(children.iter().map(|p| p.page.clone()).collect()),
    };
    let (mut reference, _) = index::reference(scope, &logical)?;
    let bytes = encode(page)?;
    if bytes.len() > MAX_NODE_BYTES {
        return Err(Error::Backpressure("checkpoint node byte limit"));
    }
    reference.digest = index::commitment(scope, b"checkpoint-node-v1", &bytes);
    reference.bytes = bytes.len();
    Ok((reference, bytes))
}

fn stage(scope: &str, page: Page, pending: &mut BTreeMap<String, Page>) -> Result<Pointer> {
    let (reference, _) = describe(scope, &page)?;
    pending.insert(reference.digest.clone(), page);
    // Staged pointers never leave memory; render binds paths and offsets before upload.
    Ok(Pointer {
        page: reference,
        path: String::new(),
        offset: 0,
    })
}

fn render(
    scope: &str,
    root: &Pointer,
    path: &str,
    pending: &BTreeMap<String, Page>,
    emitted: &mut BTreeMap<String, Pointer>,
    bytes: &mut Vec<u8>,
) -> Result<Pointer> {
    let Some(page) = pending.get(&root.page.digest) else {
        validate(root)?;
        return Ok(root.clone());
    };
    if let Some(pointer) = emitted.get(&root.page.digest) {
        return Ok(pointer.clone());
    }
    let page = match page {
        Page::Leaf(rows) => Page::Leaf(rows.clone()),
        Page::Branch(children) => Page::Branch(
            children
                .iter()
                .map(|child| render(scope, child, path, pending, emitted, bytes))
                .collect::<Result<_>>()?,
        ),
    };
    let (reference, body) = describe(scope, &page)?;
    if bytes.len() + body.len() > MAX_PACK_BYTES || emitted.len() >= 2048 {
        return Err(Error::Backpressure("checkpoint bundle byte or page limit"));
    }
    let pointer = Pointer {
        page: reference,
        path: path.into(),
        offset: bytes.len() as u64,
    };
    validate(&pointer)?;
    bytes.extend(body);
    emitted.insert(root.page.digest.clone(), pointer.clone());
    Ok(pointer)
}

impl Authority {
    async fn checkpoint_page(
        &self,
        pointer: &Pointer,
        pending: &BTreeMap<String, Page>,
        session: &mut Session,
        maintenance: bool,
    ) -> Result<Arc<Page>> {
        if let Some(page) = pending.get(&pointer.page.digest) {
            return Ok(Arc::new(page.clone()));
        }
        validate(pointer)?;
        if let Some((owner, page)) = session.checkpoints.get(&pointer.page.digest) {
            if owner != &pointer.page {
                return Err(invalid("checkpoint cached reference"));
            }
            return Ok(page.clone());
        }
        {
            let mut cache = self
                .context
                .cache
                .lock()
                .map_err(|_| invalid("cache lock"))?;
            let stamp = cache.tick();
            if let Some((owner, page, _, touched)) = cache.checkpoints.get_mut(&pointer.page.digest)
            {
                if owner != &pointer.page {
                    return Err(invalid("checkpoint cache owner"));
                }
                *touched = stamp;
                session.work.cache_hits += 1;
                session
                    .checkpoints
                    .insert(pointer.page.digest.clone(), (owner.clone(), page.clone()));
                return Ok(page.clone());
            }
        }
        let range = pointer.offset..pointer.offset + pointer.page.bytes as u64;
        let bytes = if maintenance {
            if session.work.range_reads >= MAX_READS
                || session
                    .work
                    .bytes_read
                    .saturating_add(pointer.page.bytes as u64)
                    > MAX_READ_BYTES
            {
                return Err(Error::Backpressure("checkpoint read budget"));
            }
            session.work.range_reads += 1;
            let bytes = self.context.store.get_range(&pointer.path, range).await?;
            session.work.bytes_read += bytes.len() as u64;
            bytes
        } else {
            self.range(&pointer.path, range, session).await?
        };
        if bytes.len() != pointer.page.bytes
            || index::commitment(&self.context.scope, b"checkpoint-node-v1", &bytes)
                != pointer.page.digest
        {
            return Err(invalid("checkpoint node digest or extent"));
        }
        let page: Page = serde_json::from_slice(&bytes)?;
        if let Page::Branch(children) = &page {
            for child in children {
                validate(child)?;
            }
        }
        let (actual, canonical) = describe(&self.context.scope, &page)?;
        if actual != pointer.page || canonical.as_slice() != bytes.as_ref() {
            return Err(invalid("checkpoint node digest, extent or parent binding"));
        }
        session.work.nodes_authenticated += 1;
        let page = Arc::new(page);
        self.cache_checkpoint(&pointer.page, page.clone())?;
        session.checkpoints.insert(
            pointer.page.digest.clone(),
            (pointer.page.clone(), page.clone()),
        );
        Ok(page)
    }

    fn cache_checkpoint(&self, reference: &Ref, page: Arc<Page>) -> Result<()> {
        let charge = reference.bytes + reference.first.len() + reference.last.len() + 256;
        let mut cache = self
            .context
            .cache
            .lock()
            .map_err(|_| invalid("cache lock"))?;
        if !cache.checkpoints.contains_key(&reference.digest) && cache.reserve(charge) {
            let stamp = cache.tick();
            cache.checkpoints.insert(
                reference.digest.clone(),
                (reference.clone(), page, charge, stamp),
            );
        }
        Ok(())
    }

    async fn archive_value(&self, key: &str, session: &mut Session) -> Result<Option<Vec<u8>>> {
        let Some(archive) = &session.head.archive else {
            return Ok(None);
        };
        let mut pointer = archive.root.clone();
        loop {
            if key < pointer.page.first.as_str() || key > pointer.page.last.as_str() {
                return Ok(None);
            }
            match self
                .checkpoint_page(&pointer, &BTreeMap::new(), session, false)
                .await?
                .as_ref()
            {
                Page::Leaf(rows) => {
                    return Ok(rows
                        .binary_search_by(|(k, _)| k.as_str().cmp(key))
                        .ok()
                        .and_then(|i| rows[i].1.value.clone()));
                }
                Page::Branch(children) => {
                    pointer = children
                        .iter()
                        .find(|p| key <= p.page.last.as_str())
                        .ok_or_else(|| invalid("checkpoint lookup child"))?
                        .clone();
                }
            }
        }
    }

    pub(super) async fn archived_token(
        &self,
        revision: u64,
        session: &mut Session,
    ) -> Result<Option<Token>> {
        if session
            .head
            .archive
            .as_ref()
            .is_none_or(|a| revision > a.through)
        {
            return Ok(None);
        }
        let bytes = self
            .archive_value(&format!("r/{revision:020}"), session)
            .await?
            .ok_or_else(|| invalid("checkpoint revision missing"))?;
        let token: Token = serde_json::from_slice(&bytes)?;
        index::validate_ref(&token.state)?;
        if token.scope != self.context.scope
            || token.revision != revision
            || !hex_hash(&token.logical_id)
        {
            return Err(invalid("checkpoint token identity"));
        }
        Ok(Some(token))
    }

    pub(super) async fn archived_page(
        &self,
        reference: &Ref,
        session: &mut Session,
    ) -> Result<Option<Bytes>> {
        let Some(bytes) = self
            .archive_value(&format!("p/{}", reference.digest), session)
            .await?
        else {
            return Ok(None);
        };
        let location: Location = serde_json::from_slice(&bytes)?;
        validate_pack_reference(&location.pack)?;
        let span = location.span;
        if span.bytes != reference.bytes
            || span.bytes == 0
            || span.bytes > MAX_NODE_BYTES
            || span
                .offset
                .checked_add(span.bytes as u64)
                .is_none_or(|end| end > location.pack.bytes - location.pack.index_bytes as u64)
        {
            return Err(invalid("checkpoint page span"));
        }
        let offset = location.pack.index_bytes as u64 + span.offset;
        Ok(Some(
            self.range(
                &location.pack.path,
                offset..offset + span.bytes as u64,
                session,
            )
            .await?,
        ))
    }

    async fn checkpoint_insert(
        &self,
        root: &Pointer,
        key: String,
        cell: Cell,
        pending: &mut BTreeMap<String, Page>,
        session: &mut Session,
    ) -> Result<Vec<Pointer>> {
        let page = self.checkpoint_page(root, pending, session, true).await?;
        let pages = match page.as_ref() {
            Page::Leaf(rows) => {
                let mut rows = rows.clone();
                match rows.binary_search_by(|(k, _)| k.cmp(&key)) {
                    Ok(i) => rows[i].1 = cell,
                    Err(i) => rows.insert(i, (key, cell)),
                }
                let right = (rows.len() > WIDTH).then(|| rows.split_off(rows.len() / 2));
                let mut pages = vec![Page::Leaf(rows)];
                if let Some(right) = right {
                    pages.push(Page::Leaf(right));
                }
                pages
            }
            Page::Branch(children) => {
                let mut children = children.clone();
                let position = children
                    .iter()
                    .position(|p| key <= p.page.last)
                    .unwrap_or(children.len() - 1);
                let replacement = Box::pin(self.checkpoint_insert(
                    &children[position],
                    key,
                    cell,
                    pending,
                    session,
                ))
                .await?;
                children.splice(position..position + 1, replacement);
                let right =
                    (children.len() > WIDTH).then(|| children.split_off(children.len() / 2));
                let mut pages = vec![Page::Branch(children)];
                if let Some(right) = right {
                    pages.push(Page::Branch(right));
                }
                pages
            }
        };
        pages
            .into_iter()
            .map(|page| stage(&self.context.scope, page, pending))
            .collect()
    }

    async fn stage_checkpoint(&self, session: &mut Session) -> Result<Candidate> {
        let pack = session
            .head
            .packs
            .first()
            .cloned()
            .ok_or(Error::Backpressure("no packed history to checkpoint"))?;
        let index = self.pack_index(&pack, session).await?;
        let mut pending = BTreeMap::new();
        let mut root = if let Some(archive) = &session.head.archive {
            archive.root.clone()
        } else {
            stage(&self.context.scope, Page::Leaf(Vec::new()), &mut pending)?
        };
        let mut rows = BTreeMap::new();
        for token in &index.roots {
            rows.insert(format!("r/{:020}", token.revision), encode(token)?);
        }
        for (digest, span) in &index.nodes {
            rows.insert(
                format!("p/{digest}"),
                encode(&Location {
                    pack: pack.clone(),
                    span: span.clone(),
                })?,
            );
        }
        for (key, value) in rows {
            let mut roots = self
                .checkpoint_insert(
                    &root,
                    key,
                    Cell {
                        generation: 0,
                        expires_at_ms: None,
                        value: Some(value),
                    },
                    &mut pending,
                    session,
                )
                .await?;
            root = if roots.len() == 1 {
                roots.remove(0)
            } else {
                stage(&self.context.scope, Page::Branch(roots), &mut pending)?
            };
        }
        let id = index::commitment(
            &self.context.scope,
            b"checkpoint-write-v1",
            &encode(&(&session.version, &pack))?,
        );
        let path = format!("{PREFIX}{id}.bin");
        let mut bytes = Vec::new();
        let mut emitted = BTreeMap::new();
        let root = render(
            &self.context.scope,
            &root,
            &path,
            &pending,
            &mut emitted,
            &mut bytes,
        )?;
        let archive = Archive {
            root,
            through: pack.last,
        };
        session.head.archive = Some(archive.clone());
        session.head.format = HEAD_FORMAT.into();
        session.head.packs.remove(0);
        Ok(Candidate {
            retired_path: pack.path,
            path,
            bytes,
            archive,
            emitted,
        })
    }

    async fn upload_checkpoint(&self, candidate: &Candidate, session: &mut Session) -> Result<()> {
        session.work.add(
            &self
                .immutable(&candidate.path, candidate.bytes.clone())
                .await?,
        );
        for pointer in candidate.emitted.values() {
            let start = pointer.offset as usize;
            let page = serde_json::from_slice(&candidate.bytes[start..start + pointer.page.bytes])?;
            self.cache_checkpoint(&pointer.page, Arc::new(page))?;
        }
        Ok(())
    }

    /// Packs recent revisions and, when necessary, checkpoints the oldest active pack.
    /// Explicitly opts into V4 on checkpointing; selects the entire layout in one CAS.
    /// Preflights both outputs before upload and retains all previous data objects.
    pub async fn pack_with_checkpoint(&self) -> Result<Work> {
        self.pack_with_checkpoint_successor()
            .await
            .map(|(work, _)| work)
    }

    /// Packs/checkpoints and returns speculative preparation state after a versioned CAS.
    /// The continuation is consumed by `begin_successor` on this authority only.
    /// A no-op, missing returned version or recovered lost response returns no continuation;
    /// the next mutation must pin fresh. Validation/replay still requires fresh execution.
    pub async fn pack_with_checkpoint_successor(&self) -> Result<(Work, Option<Successor>)> {
        let mut session = self.pin().await?;
        if session.head.recent.is_empty() {
            return Ok((session.work, None));
        }
        let checkpoint = if session.head.packs.len() == MAX_PACKS {
            Some(self.stage_checkpoint(&mut session).await?)
        } else {
            None
        };
        let (reference, bytes, index) = self.stage_pack(&mut session.head)?;
        self.head_bytes(&session.head)?;
        if let Some(candidate) = &checkpoint {
            self.upload_checkpoint(candidate, &mut session).await?;
        }
        session
            .work
            .add(&self.immutable(&reference.path, bytes).await?);
        self.cache_index(&reference, Arc::new(index))?;
        self.select_pack(
            session,
            reference,
            checkpoint.map(|c| (c.archive, c.retired_path)),
        )
        .await
    }

    /// Archives the oldest pack's metadata with an explicit V4 HEAD selection.
    /// Retains all tokens and objects; no deletion or production activation.
    pub async fn checkpoint(&self) -> Result<Work> {
        let mut session = self.pin().await?;
        let candidate = self.stage_checkpoint(&mut session).await?;
        let head = self.head_bytes(&session.head)?;
        self.upload_checkpoint(&candidate, &mut session).await?;
        session.work.put_attempts += 1;
        session.work.put_bytes += head.len() as u64;
        match self
            .context
            .store
            .put(
                HEAD,
                head,
                AuthorityWritePrecondition::MatchesVersion(session.version),
            )
            .await
        {
            Ok(WriteResult::Success { .. }) => Ok(session.work),
            Ok(WriteResult::PreconditionFailed { .. }) => Err(Error::Conflict),
            Err(_) => {
                let selected = self.pin().await?;
                session.work.add(&selected.work);
                if selected.head.archive.as_ref() == Some(&candidate.archive) {
                    Ok(session.work)
                } else {
                    Err(Error::Ambiguous)
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]
    use super::*;

    #[test]
    fn independent_vectors_bind_scope_and_physical_children() {
        let vectors: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("../vectors/checkpoint-v1.json")).unwrap();
        for vector in vectors {
            let scope = vector["scope"].as_str().unwrap();
            let page: Page = serde_json::from_value(vector["node"].clone()).unwrap();
            let (reference, wire) = describe(scope, &page).unwrap();
            assert_eq!(String::from_utf8(wire.clone()).unwrap(), vector["wire"]);
            assert_eq!(
                serde_json::to_value(&reference).unwrap(),
                vector["reference"]
            );
            assert_ne!(reference.digest, index::digest(scope, &wire));
            if let Page::Branch(mut children) = page {
                for child in &children {
                    validate(child).unwrap();
                }
                children[0].offset += 1;
                assert_ne!(
                    describe(scope, &Page::Branch(children)).unwrap().0.digest,
                    reference.digest
                );
            }
        }
    }

    #[test]
    fn metadata_bundle_limit_is_checked_before_publication() {
        let mut pending = BTreeMap::new();
        let scope = "fixture";
        let mut branches = Vec::new();
        for b in 0..7 {
            let mut leaves = Vec::new();
            for l in 0..16 {
                let rows = (0..16)
                    .map(|r| {
                        (
                            format!("{b:02}/{l:02}/{r:02}"),
                            Cell {
                                generation: 0,
                                expires_at_ms: None,
                                value: Some(vec![1; index::MAX_VALUE_BYTES]),
                            },
                        )
                    })
                    .collect();
                leaves.push(stage(scope, Page::Leaf(rows), &mut pending).unwrap());
            }
            branches.push(stage(scope, Page::Branch(leaves), &mut pending).unwrap());
        }
        let root = stage(scope, Page::Branch(branches), &mut pending).unwrap();
        let path = format!("{PREFIX}{}.bin", "1".repeat(64));
        let mut bytes = Vec::new();
        assert!(matches!(
            render(
                scope,
                &root,
                &path,
                &pending,
                &mut BTreeMap::new(),
                &mut bytes
            ),
            Err(Error::Backpressure(_))
        ));
        assert!(bytes.len() <= MAX_PACK_BYTES);
    }
}
