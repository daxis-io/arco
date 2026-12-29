//! Uploads, HEAD writes and the outcome of each (section 8 of the format).

use arco_core::storage::PutPreparation;
use arco_core::{AuthorityWritePrecondition, WriteResult};

use super::*;
use crate::format::{MAX_CHECKPOINT_PACKS, MAX_PACKS};

/// Identity of one commit attempt, for resolving a lost reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attempt {
    pub(super) scope: String,
    pub(super) allocation: Allocation,
    pub(super) revision: u64,
    pub(super) commit_id: String,
    /// Version of the HEAD that the attempt had pinned.
    pub(super) base: String,
    /// Reject a proof pinned before the base, even if its version differs.
    pub(super) base_sequence: u64,
}

/// What current history proves about one attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resolution {
    /// The attempt was published as this revision.
    Published(Box<Token>),
    /// The attempt was not published and never will be.
    NotPublished,
    /// Nothing is proved. A delayed write may still land, or the attempt belongs
    /// to another root.
    Unclear,
}

pub(super) enum HeadWrite {
    Selected(String),
    Refused,
    Unknown,
}

impl Authority {
    /// Publishes the first HEAD of the expected allocation, with two empty trees.
    ///
    /// Existing state is never adopted or overwritten. After a lost reply the
    /// result is `Ambiguous`, and the owner of the allocation resolves it under its
    /// own fence.
    pub async fn initialize_empty(&self) -> Result<Token> {
        let head = Head::genesis(
            self.scope(),
            self.context.allocation,
            &new_id(),
            RETENTION_MS,
            now_ms()?,
        )?;
        self.create_head(&head).await?;
        Ok(self.token(head.metadata.current))
    }

    pub(super) async fn create_head(&self, head: &Head) -> Result<()> {
        let mut work = Work::default();
        match self
            .write_head(
                head.encode()?,
                AuthorityWritePrecondition::DoesNotExist,
                &mut work,
            )
            .await?
        {
            HeadWrite::Selected(_) => self.wrote(head, &mut work).await,
            HeadWrite::Refused => Err(Error::Conflict),
            HeadWrite::Unknown => Err(Error::Ambiguous),
        }
    }

    /// Creates one immutable object and proves that it holds exactly `bytes`.
    /// An error means that nothing selects the object, so nothing was published.
    pub(super) async fn upload(&self, path: &str, bytes: &Bytes, work: &mut Work) -> Result<()> {
        let store = &self.context.store;
        let mut retried = false;
        loop {
            work.put_attempts += 1;
            work.put_bytes += bytes.len() as u64;
            let reply = store
                .put(
                    path,
                    bytes.clone(),
                    AuthorityWritePrecondition::DoesNotExist,
                )
                .await;
            if matches!(reply, Ok(WriteResult::Success { .. })) && store.verifies_put_body() {
                return Ok(());
            }
            work.range_reads += 1;
            match store.get_range(path, 0..bytes.len() as u64 + 1).await {
                Ok(stored) => {
                    work.bytes_read += stored.len() as u64;
                    if stored != *bytes {
                        return Err(invalid("stored object differs from its upload"));
                    }
                    return Ok(());
                }
                // The first request may never have arrived.
                Err(arco_core::Error::NotFound(_)) if !retried => retried = true,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Preflight errors prove that no HEAD request was sent. From submission
    /// onwards every error needs settlement, regardless of its storage type.
    pub(super) async fn write_head(
        &self,
        bytes: Bytes,
        condition: AuthorityWritePrecondition,
        work: &mut Work,
    ) -> Result<HeadWrite> {
        let size = bytes.len() as u64;
        let prepared = self
            .context
            .store
            .prepare_put(HEAD, bytes, condition)
            .await?;
        let PutPreparation::Ready(request) = prepared else {
            return Ok(HeadWrite::Refused);
        };
        work.put_attempts += 1;
        work.put_bytes += size;
        Ok(match request.await {
            Ok(WriteResult::Success { version }) => HeadWrite::Selected(version),
            Ok(WriteResult::PreconditionFailed { .. }) => HeadWrite::Refused,
            Err(_) => HeadWrite::Unknown,
        })
    }

    /// Checks that one more pack will also have a place in the checkpoint.
    /// Its count is used only after the page that it describes was checked.
    pub(super) async fn reserve_pack(&self, session: &mut Session) -> Result<()> {
        let packs = session.head.metadata.packs.len() as u64;
        if let Some(checkpoint) = session.head.metadata.checkpoint.clone() {
            self.checkpoint_page(&checkpoint, session).await?;
            if checkpoint.count.saturating_add(packs) >= MAX_CHECKPOINT_PACKS {
                return Err(Error::Backpressure("the checkpoint is full"));
            }
        }
        Ok(())
    }

    /// Moves the recent roots and `pages` of `head` into a new pack that it selects.
    pub(super) fn stage_pack(
        &self,
        head: &mut Head,
        pages: &Pages,
        base: u64,
    ) -> Result<(PackRef, Arc<PackIndex>, Bytes)> {
        let metadata = &mut head.metadata;
        if metadata.packs.len() >= MAX_PACKS {
            return Err(Error::Backpressure("HEAD has no room for a pack"));
        }
        let roots = std::mem::take(&mut metadata.recent);
        let (Some(first), Some(last)) = (roots.first(), roots.last()) else {
            return Err(invalid("no recent roots to pack"));
        };
        let covered = (first.revision, last.revision);
        let (pack, index, bytes) =
            format::encode_pack(self.scope(), &new_id(), base, covered, roots, pages)?;
        metadata.packs.push(pack.clone());
        head.set_pages(Pages::new());
        Ok((pack, Arc::new(index), bytes))
    }

    pub(super) fn remember_pack(&self, pack: &PackRef, index: Arc<PackIndex>) {
        self.remember(
            &pack.index_digest,
            pack.index_bytes,
            Item::Index(pack.clone(), index),
        );
    }

    /// Answers from current history whether an attempt was published.
    ///
    /// Retain the attempt on error or [`Resolution::Unclear`] and repeat this
    /// read without resubmitting the write. This does not authorize the caller.
    /// Pin again after proof for disclosure or before considering a retry.
    pub async fn resolve(&self, attempt: &Attempt) -> Result<(Resolution, Work)> {
        let mut session = self.pin().await?;
        let resolution = self.resolve_in(attempt, &mut session).await?;
        Ok((resolution, session.work))
    }

    async fn resolve_in(&self, attempt: &Attempt, session: &mut Session) -> Result<Resolution> {
        if attempt.scope != self.scope() || attempt.allocation != self.context.allocation {
            // The history of one root proves nothing about a write to another.
            return Ok(Resolution::Unclear);
        }
        let head = &session.head.metadata;
        if session.version == attempt.base
            || head.write.sequence <= attempt.base_sequence
            || head.current.revision < attempt.revision.saturating_sub(1)
            || attempt.revision < head.history.oldest
        {
            return Ok(Resolution::Unclear);
        }
        if attempt.revision > head.current.revision {
            // Another write consumed the only condition this attempt could match.
            return Ok(Resolution::NotPublished);
        }
        let root = self.root_at(attempt.revision, Need::Root, session).await?;
        Ok(if root.commit_id == attempt.commit_id {
            Resolution::Published(Box::new(self.token(root)))
        } else {
            Resolution::NotPublished
        })
    }
}

#[cfg(feature = "qualification-publication")]
type PublicationObserver = fn(u64, usize, u8, &'static str);

#[cfg(feature = "qualification-publication")]
static PUBLICATION_OBSERVER: std::sync::OnceLock<PublicationObserver> = std::sync::OnceLock::new();

impl PointTxn {
    /// Installs one process-wide qualification hook for tracked publication
    /// backpressure. Returns false if the actor already installed a hook.
    /// Supplies the exact pinned HEAD sequence, pack count, number of command
    /// slots through the open command and the engine's static refusal reason.
    /// Does not inspect the current HEAD or expose a storage key or caller.
    #[cfg(feature = "qualification-publication")]
    pub fn observe_publication_backpressure(observer: fn(u64, usize, u8, &'static str)) -> bool {
        PUBLICATION_OBSERVER.set(observer).is_ok()
    }

    /// [`Authority::resolve`] on the HEAD that this transaction pinned. A pin
    /// that predates the attempt proves nothing. A receipt can be consulted
    /// privately here, but permission to disclose it needs a pin after proof.
    pub async fn resolve(&mut self, attempt: &Attempt) -> Result<Resolution> {
        self.authority.resolve_in(attempt, &mut self.session).await
    }

    /// Publishes with one conditional HEAD write, after one pack upload if needed.
    /// After `Ambiguous`, use [`Authority::resolve`] with [`PointTxn::attempt`].
    pub async fn publish(self) -> Result<(Token, Work)> {
        let (result, work) = self.publish_tracked().await;
        Ok((result?, work))
    }

    /// Returns all attempted work even if publication fails.
    pub async fn publish_tracked(mut self) -> (Result<Token>, Work) {
        let result = self.publish_inner().await.map(|(token, _, _)| token);
        #[cfg(feature = "qualification-publication")]
        if let Err(Error::Backpressure(reason)) = &result
            && let Some(observe) = PUBLICATION_OBSERVER.get()
        {
            let base = &self.session.head.metadata;
            observe(
                base.write.sequence,
                base.packs.len(),
                self.command() + 1,
                reason,
            );
        }
        (result, self.session.work)
    }

    /// Uses a given writer time instead of the sample taken after pinning.
    /// The caller must have sampled it after the transaction began.
    pub async fn publish_tracked_at(mut self, now_ms: i64) -> (Result<Token>, Work) {
        self.now_ms = now_ms;
        self.publish_tracked().await
    }

    /// Publishes and returns a continuation for the next command.
    ///
    /// There is none if the success reply had no version. The commit is published
    /// all the same, and the next command pins HEAD again.
    pub async fn publish_successor(mut self) -> Result<(Token, Work, Option<Successor>)> {
        let (token, head, version) = self.publish_inner().await?;
        let successor = (!version.is_empty()).then_some(Successor {
            owner: self.authority.context,
            head,
            version,
        });
        Ok((token, self.session.work, successor))
    }

    /// [`PointTxn::publish_successor`] with the time of [`PointTxn::publish_tracked_at`].
    pub async fn publish_successor_at(
        mut self,
        now_ms: i64,
    ) -> Result<(Token, Work, Option<Successor>)> {
        self.now_ms = now_ms;
        self.publish_successor().await
    }

    /// Publishes a later permission position in the pinned HEAD, and nothing else.
    ///
    /// The revision and its time stay. Every other writer that pinned the same
    /// HEAD gets a conflict and must authorize again. The caller proved that the
    /// ledger holds this prefix and that the pinned position is in it. After
    /// `Ambiguous`, pin again: HEAD tells which position it names.
    ///
    /// # Errors
    /// Refuses staged changes, a non-advancing position or loss of a checkpoint.
    pub async fn publish_permissions(mut self, position: Permissions) -> (Result<()>, Work) {
        let result = self.publish_position(position, None).await;
        (result, self.session.work)
    }

    /// Selects a permission prefix and its immutable checkpoint in one HEAD CAS.
    /// The caller must first durably store and verify the checkpoint for this
    /// allocation, and prove the prefix as for [`Self::publish_permissions`].
    ///
    /// # Errors
    /// Refuses staged changes, an inconsistent checkpoint or a non-advancing
    /// position, except for a first checkpoint at the exact pinned position.
    pub async fn publish_checkpointed_permissions(
        mut self,
        position: Permissions,
        checkpoint: PermissionCheckpoint,
    ) -> (Result<()>, Work) {
        let result = self.publish_position(position, Some(checkpoint)).await;
        (result, self.session.work)
    }

    async fn publish_position(
        &mut self,
        position: Permissions,
        checkpoint: Option<PermissionCheckpoint>,
    ) -> Result<()> {
        if self.authority.is_identity() {
            return Err(Error::Unsupported("tenant identity permission position"));
        }
        if !self.unchanged() {
            return Err(invalid("a permission position is published alone"));
        }
        let mut head = self.session.head.clone();
        head.begin_write(&self.attempt)?;
        head.metadata.permissions = Some(position);
        head.metadata.permission_checkpoint = checkpoint;
        let pinned = &self.session.head.metadata;
        if !head.metadata.keeps_permissions(pinned)
            || (head.metadata.permissions == pinned.permissions
                && head.metadata.permission_checkpoint == pinned.permission_checkpoint)
        {
            return Err(invalid(
                "the permission position or checkpoint must advance",
            ));
        }
        let bytes = head.encode()?;
        let authority = self.authority.clone();
        match authority
            .write_head(
                bytes,
                AuthorityWritePrecondition::MatchesVersion(self.session.version.clone()),
                &mut self.session.work,
            )
            .await?
        {
            HeadWrite::Selected(_) => authority.wrote(&head, &mut self.session.work).await,
            HeadWrite::Refused => Err(Error::Conflict),
            HeadWrite::Unknown => Err(Error::Ambiguous),
        }
    }

    async fn publish_inner(&mut self) -> Result<(Token, Head, String)> {
        self.ready()?;
        let authority = self.authority.clone();
        // Publication consumes the transaction. Drop the rollback snapshot
        // before validation and release all local nodes before encoding HEAD
        // or waiting for storage. Only the final checked bytes are needed.
        self.accepted.clear();
        let staged = authority.staged_pages(&self.trees, &self.session)?;
        self.session.pending.clear();
        let [catalog, records] = self.trees.clone();
        let mut head = self.session.head.clone();
        let previous = head.metadata.current.committed_at_ms;
        let root = Root {
            revision: self.revision,
            commit_id: self.logical_id.clone(),
            committed_at_ms: self.now_ms.max(previous),
            catalog,
            records,
        };
        head.begin_write(&self.attempt)?;
        head.metadata.restore_generation = self.restore_generation();
        head.metadata.current = root.clone();
        head.metadata.recent.push(root.clone());
        let mut pages = head.pages().clone();
        pages.extend(
            staged
                .iter()
                .map(|(digest, bytes)| (digest.clone(), bytes.clone())),
        );
        head.set_pages(pages.clone());

        let work = &mut Work::default();
        let bytes = match head.encode() {
            Ok(bytes) => bytes,
            Err(Error::Backpressure(_)) => {
                let base = self.session.head.metadata.write.sequence;
                let (pack, index, object) = authority.stage_pack(&mut head, &pages, base)?;
                self.session.work.count_hashed(&pages);
                authority.reserve_pack(&mut self.session).await?;
                // Every output is complete and checked before the first upload.
                let bytes = head.encode()?;
                let path = format::pack_path(&pack.object);
                let uploaded = authority.upload(&path, &object, work).await;
                self.session.work.add(work);
                uploaded?;
                authority.remember_pack(&pack, index);
                bytes
            }
            Err(error) => return Err(error),
        };
        let version = match authority
            .write_head(
                bytes,
                AuthorityWritePrecondition::MatchesVersion(self.session.version.clone()),
                &mut self.session.work,
            )
            .await?
        {
            HeadWrite::Selected(version) => version,
            HeadWrite::Refused => return Err(Error::Conflict),
            HeadWrite::Unknown => return Err(Error::Ambiguous),
        };
        authority.wrote(&head, &mut self.session.work).await?;
        authority.remember_pages(&root, &staged);
        Ok((authority.token(root), head, version))
    }
}

impl Authority {
    /// Keeps the pages of a published revision, which the next command reads.
    fn remember_pages(&self, root: &Root, staged: &Pages) {
        let mut open: Vec<Ref> = root.trees().into_iter().cloned().collect();
        while let Some(page) = open.pop() {
            let Some(bytes) = staged.get(&page.digest) else {
                continue;
            };
            if page.revision != root.revision {
                continue;
            }
            let Ok(node) = format::decode_page(self.scope(), &page, bytes) else {
                continue;
            };
            if let Node::Branch(children) = &node {
                open.extend(children.iter().cloned());
            }
            self.remember(
                &page.digest.clone(),
                page.bytes,
                Item::Page(page, Arc::new(node)),
            );
        }
    }
}
