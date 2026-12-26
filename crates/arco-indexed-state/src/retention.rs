//! Advisory report of stored objects that nothing selects.
//!
//! It deletes nothing and authorizes no deletion. A listed object passes the first
//! two rules of section 8 of the format. The third, that no admitted reader, pin or
//! capture still needs it, belongs to the owner of reclamation.

use super::*;

const PREFIX: &str = "indexed";
const PAGE: usize = 128;
const MAX_OBJECTS: usize = 4_096;

/// Why a report names no object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// HEAD is missing, unreadable, or of an unknown version or mode.
    HeadUnreadable,
    /// The listing or the walk over selected objects was not complete.
    InventoryIncomplete,
    /// An object under `indexed/` has a name or version that this build does not know.
    UnknownObject,
}

/// Result of one report. It never writes.
#[derive(Clone, Debug, Default)]
pub struct RetentionPlan {
    /// Set when no object may be named. The lists are then empty.
    pub refusal: Option<Refusal>,
    /// Unselected objects that no attempt can still select.
    pub unselected: Vec<String>,
    /// Unselected objects that a pending attempt may still select.
    pub pending: Vec<String>,
    /// Reads performed, without listing requests.
    pub work: Work,
}

impl Authority {
    /// Lists packs and checkpoint objects that current history does not select.
    pub async fn plan_retention(&self) -> RetentionPlan {
        let mut plan = RetentionPlan::default();
        if let Err(refusal) = self.find_unselected(&mut plan).await {
            plan = RetentionPlan {
                refusal: Some(refusal),
                work: plan.work,
                ..RetentionPlan::default()
            };
        }
        plan
    }

    async fn find_unselected(&self, plan: &mut RetentionPlan) -> std::result::Result<(), Refusal> {
        let listed = self.inventory().await?;
        let mut objects = Vec::new();
        for path in listed {
            let object = ["packs", "checkpoints"].iter().find_map(|kind| {
                path.strip_prefix(&format!("{PREFIX}/{kind}/"))
                    .filter(|id| format::is_id(id))
            });
            // Records of the capture owner, which protects and removes them itself.
            let owned = ["captures", "protected"].iter().any(|kind| {
                path.strip_prefix(&format!("{PREFIX}/{kind}/"))
                    .is_some_and(format::is_digest)
            });
            if object.is_some() {
                objects.push(path);
            } else if path != HEAD && !owned {
                return Err(Refusal::UnknownObject);
            }
        }
        // The base of every object is read before HEAD, so a HEAD that is past it
        // was written after the object's attempt had pinned.
        let mut found = Vec::new();
        for path in objects {
            plan.work.range_reads += 1;
            let bytes = self
                .context
                .store
                .get_range(&path, 0..format::MAX_PACK_INDEX as u64)
                .await
                .map_err(|_| Refusal::InventoryIncomplete)?;
            plan.work.bytes_read += bytes.len() as u64;
            let base =
                format::object_base(self.scope(), &bytes).map_err(|_| Refusal::UnknownObject)?;
            found.push((path, base));
        }
        let mut session = self.pin().await.map_err(|_| Refusal::HeadUnreadable)?;
        let selected = self.selected_objects(&mut session).await;
        plan.work.add(&session.work);
        let selected = selected.map_err(|_| Refusal::InventoryIncomplete)?;
        for (path, base) in found {
            if selected.contains(&path) {
                continue;
            }
            if session.head.metadata.write.sequence > base {
                plan.unselected.push(path);
            } else {
                plan.pending.push(path);
            }
        }
        Ok(())
    }

    /// Every pack and checkpoint object that HEAD reaches. Coverage starts at
    /// revision 0, so this includes every page of every readable revision.
    async fn selected_objects(&self, session: &mut Session) -> Result<BTreeSet<String>> {
        let head = &session.head.metadata;
        let mut paths: BTreeSet<String> = head
            .packs
            .iter()
            .map(|pack| format::pack_path(&pack.object))
            .collect();
        let mut open: Vec<Pointer> = head.checkpoint.iter().cloned().collect();
        while let Some(pointer) = open.pop() {
            paths.insert(format::checkpoint_path(&pointer.object));
            match self.checkpoint_page(&pointer, session).await?.as_ref() {
                CheckpointPage::Leaf(packs) => {
                    paths.extend(packs.iter().map(|pack| format::pack_path(&pack.object)));
                }
                CheckpointPage::Branch(children) => open.extend(children.iter().cloned()),
            }
        }
        Ok(paths)
    }

    async fn inventory(&self) -> std::result::Result<Vec<String>, Refusal> {
        let mut found = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let page = self
                .context
                .storage
                .list_page_meta(PREFIX, after.as_deref(), PAGE)
                .await
                .map_err(|_| Refusal::InventoryIncomplete)?;
            found.extend(
                page.objects
                    .iter()
                    .map(|object| object.path.as_str().to_owned()),
            );
            if found.len() > MAX_OBJECTS {
                return Err(Refusal::InventoryIncomplete);
            }
            match page.next_start_after {
                None => return Ok(found),
                Some(next) if after.as_ref().is_none_or(|after| next > *after) => {
                    after = Some(next);
                }
                Some(_) => return Err(Refusal::InventoryIncomplete),
            }
        }
    }
}
