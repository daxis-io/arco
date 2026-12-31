//! Packing, checkpoints and consolidation (section 6 of the format).
//!
//! None of them changes a page, reference, commit ID, revision or token.

use super::*;
use crate::format::{CheckpointWriter, MAX_CHECKPOINT_ENTRIES, MAX_PACKS};
use crate::publish::HeadWrite;

/// What proves that a maintenance write took effect.
enum Proof {
    Pack(PackRef),
    Checkpoint(Pointer),
}

/// Checkpoint pages with their place.
type CheckpointPages = Vec<(Pointer, Arc<CheckpointPage>)>;
/// Immutable objects of one maintenance write, uploaded before HEAD.
type Uploads = Vec<(String, Bytes)>;

impl Authority {
    /// Moves the recent roots and their pages from HEAD into one new pack.
    ///
    /// One of the 16 places in HEAD stays free for a commit that needs it. When
    /// only that place is left, a checkpoint must run first.
    pub async fn pack(&self) -> Result<Work> {
        self.maintain(true, false).await.map(|(work, _)| work)
    }

    /// Moves every pack that HEAD lists into the checkpoint.
    pub async fn checkpoint(&self) -> Result<Work> {
        self.maintain(false, true).await.map(|(work, _)| work)
    }

    /// Packs the recent roots, and moves the older packs into the checkpoint when
    /// HEAD has no place left. One HEAD write selects both.
    pub async fn pack_with_checkpoint(&self) -> Result<Work> {
        self.pack_with_checkpoint_successor()
            .await
            .map(|(work, _)| work)
    }

    /// [`Authority::pack_with_checkpoint`] with a continuation for the next command.
    /// There is none after a no-op, a missing version or a recovered lost reply.
    pub async fn pack_with_checkpoint_successor(&self) -> Result<(Work, Option<Successor>)> {
        self.maintain(true, true).await
    }

    async fn maintain(&self, pack: bool, checkpoint: bool) -> Result<(Work, Option<Successor>)> {
        let mut session = self.pin().await?;
        session.budget = CHECKPOINT_BUDGET;
        session.keep_pages();
        let mut head = session.head.clone();
        let full = head.metadata.packs.len() >= MAX_PACKS - 1;
        // Together with a pack, a checkpoint runs only when HEAD has no place left.
        let checkpoint = checkpoint && !head.metadata.packs.is_empty() && (full || !pack);
        let pack = pack && !head.metadata.recent.is_empty();
        if !pack && !checkpoint {
            return Ok((session.work, None));
        }
        if pack && full && !checkpoint {
            return Err(Error::Backpressure("checkpoint before the next pack"));
        }
        let base = session.head.metadata.write.sequence;
        let mut uploads = Uploads::new();
        let mut proof = None;
        let mut written = CheckpointPages::new();
        if pack {
            self.reserve_pack(&mut session).await?;
        }
        if checkpoint {
            let (pointer, object) = self
                .stage_checkpoint(&mut head, &mut session, &mut written)
                .await?;
            uploads.push((format::checkpoint_path(&pointer.object), object));
            proof = Some(Proof::Checkpoint(pointer));
        }
        let mut packed = None;
        if pack {
            let pages = head.pages().clone();
            let (pack, index, object) = self.stage_pack(&mut head, &pages, base)?;
            session.work.count_hashed(&pages);
            uploads.push((format::pack_path(&pack.object), object));
            packed = Some((pack.clone(), index));
            proof = Some(Proof::Pack(pack));
        }
        let proof = proof.ok_or_else(|| invalid("maintenance without work"))?;
        let done = self.select(session, head, uploads, proof).await?;
        for (pointer, page) in written {
            let digest = pointer.digest.clone();
            self.remember(&digest, pointer.bytes, Item::Checkpoint(pointer, page));
        }
        if let Some((pack, index)) = packed {
            self.remember_pack(&pack, index);
        }
        Ok(done)
    }

    /// Appends all packs of `head` to the checkpoint. Only its right edge changes.
    async fn stage_checkpoint(
        &self,
        head: &mut Head,
        session: &mut Session,
        written: &mut CheckpointPages,
    ) -> Result<(Pointer, Bytes)> {
        let mut edge = Vec::new();
        let mut next = head.metadata.checkpoint.clone();
        while let Some(pointer) = next.take() {
            let page = self.checkpoint_page(&pointer, session).await?;
            if let CheckpointPage::Branch(children) = page.as_ref() {
                next = children.last().cloned();
            }
            edge.push((pointer, page));
        }
        let object = new_id();
        let base = session.head.metadata.write.sequence;
        let mut writer = CheckpointWriter::new(self.scope(), &object, base);

        let packs = std::mem::take(&mut head.metadata.packs);
        let old = edge.pop();
        let mut entries = match old.as_ref().map(|(_, page)| page.as_ref()) {
            Some(CheckpointPage::Leaf(entries)) => entries.clone(),
            None => Vec::new(),
            Some(CheckpointPage::Branch(_)) => return Err(invalid("checkpoint level")),
        };
        entries.extend(packs);
        let mut level = write_level(
            &mut writer,
            written,
            old.as_ref(),
            entries
                .chunks(MAX_CHECKPOINT_ENTRIES)
                .map(|chunk| CheckpointPage::Leaf(chunk.to_vec())),
        )?;
        while let Some(old) = edge.pop() {
            let CheckpointPage::Branch(entries) = old.1.as_ref() else {
                return Err(invalid("checkpoint level"));
            };
            let mut entries = entries.clone();
            entries.pop();
            entries.extend(level);
            level = write_level(
                &mut writer,
                written,
                Some(&old),
                entries
                    .chunks(MAX_CHECKPOINT_ENTRIES)
                    .map(|chunk| CheckpointPage::Branch(chunk.to_vec())),
            )?;
        }
        if level.len() > 1 {
            let top = [CheckpointPage::Branch(level)].into_iter();
            level = write_level(&mut writer, written, None, top)?;
        }
        let pointer = level
            .pop()
            .ok_or_else(|| invalid("checkpoint without packs"))?;
        head.metadata.checkpoint = Some(pointer.clone());
        Ok((pointer, writer.finish()?))
    }

    /// Replaces the first two neighbouring packs in HEAD that fit into one.
    ///
    /// The union keeps every root and page. Both old packs stay in storage.
    pub async fn consolidate(&self) -> Result<Work> {
        let mut session = self.pin().await?;
        session.budget = CHOICE_BUDGET;
        let mut head = session.head.clone();
        let base = head.metadata.write.sequence;
        let at = self
            .neighbours(&head.metadata.packs, base, &mut session)
            .await?
            .ok_or(Error::Backpressure("no neighbouring packs fit together"))?;
        session.budget = INPUT_BUDGET;
        let mut roots = Vec::new();
        let mut pages = Pages::new();
        let pair = head.metadata.packs[at..at + 2].to_vec();
        for pack in &pair {
            if !session.packs.contains_key(pack) {
                self.whole_pack(pack, &mut session).await?;
            }
            let index = self.pack_index(pack, Need::Pages, &mut session).await?;
            roots.extend(index.roots.iter().cloned());
            pages.extend(session.packs.remove(pack).unwrap_or_default());
        }
        let covered = (pair[0].first, pair[1].last);
        let (pack, index, object) =
            format::encode_pack(self.scope(), &new_id(), base, covered, roots, &pages)?;
        session.work.count_hashed(&pages);
        head.metadata.packs.splice(at..at + 2, [pack.clone()]);
        let uploads = vec![(format::pack_path(&pack.object), object)];
        let (work, _) = self
            .select(session, head, uploads, Proof::Pack(pack.clone()))
            .await?;
        self.remember_pack(&pack, Arc::new(index));
        Ok(work)
    }

    /// Place of the first pair whose union meets every limit of a pack. Neighbours
    /// can share pages, so only their indexes tell the size. At most 16 are read.
    async fn neighbours(
        &self,
        packs: &[PackRef],
        base: u64,
        session: &mut Session,
    ) -> Result<Option<usize>> {
        for (at, pair) in packs.windows(2).enumerate() {
            let left = self.pack_index(&pair[0], Need::Pages, session).await?;
            let right = self.pack_index(&pair[1], Need::Pages, session).await?;
            if left.joins(&right, base)? {
                return Ok(Some(at));
            }
        }
        Ok(None)
    }

    /// Uploads the new objects, writes HEAD once and settles the outcome.
    async fn select(
        &self,
        mut session: Session,
        mut head: Head,
        uploads: Uploads,
        proof: Proof,
    ) -> Result<(Work, Option<Successor>)> {
        let attempt = new_id();
        head.begin_write(&attempt)?;
        let bytes = head.encode()?;
        for (path, object) in &uploads {
            self.upload(path, object, &mut session.work).await?;
        }
        match self
            .write_head(
                bytes,
                arco_core::AuthorityWritePrecondition::MatchesVersion(session.version.clone()),
                &mut session.work,
            )
            .await?
        {
            HeadWrite::Selected(version) => {
                self.wrote(&head, &mut session.work).await?;
                let successor = (!version.is_empty()).then(|| Successor {
                    owner: self.context.clone(),
                    head,
                    version,
                });
                return Ok((session.work, successor));
            }
            HeadWrite::Refused => return Err(Error::Conflict),
            HeadWrite::Unknown => {}
        }
        // From here on only a proof gives another answer than `Ambiguous`.
        let mut now = self.pin().await.map_err(|_| Error::Ambiguous)?;
        let write = now.head.metadata.write.clone();
        let own = head.metadata.write.sequence;
        let selected = if write.attempt == attempt {
            true
        } else if write.sequence == own {
            return Err(Error::Conflict);
        } else {
            // A later HEAD may still select the new object. If it does not, or if
            // this cannot be read, plan again: catalog state is unchanged.
            write.sequence > own && self.selects(&proof, &mut now).await.unwrap_or(false)
        };
        session.work.add(&now.work);
        if selected {
            Ok((session.work, None))
        } else {
            Err(Error::Ambiguous)
        }
    }

    /// Whether current history selects the object that a maintenance write created.
    async fn selects(&self, proof: &Proof, session: &mut Session) -> Result<bool> {
        match proof {
            Proof::Pack(pack) => {
                let recent = session.head.metadata.recent.first();
                if recent.is_some_and(|first| pack.last >= first.revision) {
                    return Ok(false);
                }
                Ok(self.pack_for(pack.last, session).await? == *pack)
            }
            // A full page stays where it is when a new root is put above it.
            Proof::Checkpoint(wanted) => {
                let mut next = session.head.metadata.checkpoint.clone();
                while let Some(pointer) = next.take() {
                    if pointer == *wanted {
                        return Ok(true);
                    }
                    if pointer.level <= wanted.level {
                        break;
                    }
                    if let CheckpointPage::Branch(children) =
                        self.checkpoint_page(&pointer, session).await?.as_ref()
                    {
                        next = children
                            .iter()
                            .find(|child| child.first <= wanted.first && wanted.last <= child.last)
                            .cloned();
                    }
                }
                Ok(false)
            }
        }
    }
}

/// Writes the pages of one level. A full page that did not change keeps its place.
fn write_level(
    writer: &mut CheckpointWriter,
    written: &mut CheckpointPages,
    old: Option<&(Pointer, Arc<CheckpointPage>)>,
    pages: impl Iterator<Item = CheckpointPage>,
) -> Result<Vec<Pointer>> {
    pages
        .map(|page| match old {
            Some((pointer, old)) if **old == page => Ok(pointer.clone()),
            _ => {
                let pointer = writer.push(&page)?;
                written.push((pointer.clone(), Arc::new(page)));
                Ok(pointer)
            }
        })
        .collect()
}
