//! Advisory, read-only reachability proof for pack-consolidation inputs.
//!
//! Nothing here deletes, writes or grants authority to reclaim. A plan names the
//! objects a future collector could examine only if every precondition held while
//! the plan was determined. Durable publisher/pin registries do not exist in this
//! experiment: pins and in-flight folds are explicit, caller-supplied fixture
//! state (see [`FoldIntent`]) and no other in-flight publisher is modelled.
//!
//! Checkpoint archive objects are never reported reclaimable: they are not packs,
//! so they remain in `unverified`. The planner lives inside the engine only so it
//! can reuse the authenticated HEAD, pack-index and page walkers.

use std::collections::{BTreeMap, BTreeSet};

use super::*;

const INVENTORY_PREFIX: &str = "experiments/indexed-journal-v3";
const INVENTORY_PAGE: usize = 128;
const MAX_INVENTORY: usize = 512;
const MAX_LIST_REQUESTS: usize = MAX_INVENTORY / INVENTORY_PAGE + 2;
const MAX_WALK_PAGES: usize = 4096;
const PACK_PREFIX: &str = "experiments/indexed-journal-v3/packs/";

/// Why an object is protected from the advisory report.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Protection {
    /// The authority HEAD object or a pack/page it selects.
    SelectedHead,
    /// Reachable from a recent root or a root of a selected pack.
    DurableRoot,
    /// Reachable from an explicitly supplied fixture pin.
    FixturePin,
}

/// Why a plan produced no reclaimable keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refusal {
    /// The selected root is missing, unreadable or fails validation.
    RootUnreadable,
    /// Object inventory or reachable-page resolution was incomplete.
    InventoryIncomplete,
    /// HEAD changed between the first pin and the final confirmation.
    AuthorityChanged,
    /// A fixture fold intent is open (in flight or unresolved).
    FoldInFlight,
    /// A fixture pin is not retained by the selected root.
    PinNotRetained,
}

/// HEAD version, selected input pair and intended output of one fold attempt.
#[derive(Clone, Debug)]
pub(crate) struct Base {
    pub(crate) version: String,
    pub(crate) inputs: Vec<String>,
    pub(crate) output: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Attempt {
    Applied,
    Lost,
    Unresolved,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Unclaimed,
    Running,
    Recorded,
}

struct IntentState {
    open: bool,
    phase: Phase,
    authority: Option<Arc<Context>>,
    base: Option<Base>,
    attempt: Option<Attempt>,
}

/// Fixture-local, single-use record that one fold may be in flight or unresolved.
///
/// All clones share one state machine `Unclaimed -> Running -> Recorded`. The one
/// invocation of [`FoldIntent::consolidate`] atomically claims `Running` before its
/// first await and binds the calling authority; overlap and every later call
/// (ambiguous, resolved or closed) is rejected without storage effects. The original
/// evidence (HEAD version, input pair, intended output, outcome) is written once and
/// never replaced. A cancelled or faulted invocation stays `Running`: open forever.
///
/// [`FoldIntent::release`] closes only for the bound authority, only after the
/// attempt is `Recorded`, and only on read-only HEAD evidence for that attempt: a
/// definite `Conflict` after HEAD moved, or an `Ok` (including replay-acknowledged)
/// attempt whose exact intended output is now selected with its inputs unselected.
/// An unresolved (`Ambiguous`/failed) attempt has no attempt-specific evidence in
/// this fixture and never closes. A fresh attempt needs a fresh intent and never
/// clears an earlier one. Not a registry: in-process only.
#[derive(Clone)]
pub struct FoldIntent {
    state: Arc<Mutex<IntentState>>,
}

impl std::fmt::Debug for FoldIntent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FoldIntent")
            .field("open", &self.is_open())
            .finish()
    }
}

impl FoldIntent {
    /// Opens an unclaimed, single-use fold intent; it protects until released.
    pub fn begin() -> Self {
        Self {
            state: Arc::new(Mutex::new(IntentState {
                open: true,
                phase: Phase::Unclaimed,
                authority: None,
                base: None,
                attempt: None,
            })),
        }
    }
    /// Whether the fold remains in flight or unresolved.
    pub fn is_open(&self) -> bool {
        self.state.lock().map(|s| s.open).unwrap_or(true)
    }
    /// Runs this intent's only consolidation attempt and records its result once.
    pub async fn consolidate(&self, authority: &Authority) -> Result<Work> {
        {
            let mut state = self.state.lock().map_err(|_| invalid("fold intent lock"))?;
            if state.phase != Phase::Unclaimed {
                return Err(invalid("fold intent is single-use"));
            }
            state.phase = Phase::Running;
            state.authority = Some(authority.context.clone());
        }
        let seen = Mutex::new(None);
        let result = authority.consolidate_observed(Some(&seen)).await;
        let attempt = match &result {
            Ok(_) => Attempt::Applied,
            Err(Error::Conflict) => Attempt::Lost,
            Err(_) => Attempt::Unresolved,
        };
        let base = seen.into_inner().ok().flatten();
        if let Ok(mut state) = self.state.lock() {
            state.base = base;
            state.attempt = Some(attempt);
            state.phase = Phase::Recorded;
        }
        result
    }
    /// Closes the intent only on read-only authority evidence for its own attempt.
    pub async fn release(&self, authority: &Authority) -> bool {
        let (base, attempt, bound) = match self.state.lock() {
            // A closed intent is idempotently true only for its bound authority.
            Ok(state) if !state.open => {
                return state
                    .authority
                    .as_ref()
                    .is_some_and(|bound| Arc::ptr_eq(bound, &authority.context));
            }
            Ok(state) if state.phase != Phase::Recorded => return false,
            Ok(state) => (state.base.clone(), state.attempt, state.authority.clone()),
            Err(_) => return false,
        };
        let (Some(base), Some(attempt), Some(bound)) = (base, attempt, bound) else {
            return false;
        };
        if !Arc::ptr_eq(&bound, &authority.context) {
            return false;
        }
        let Ok(now) = authority.pin().await else {
            return false;
        };
        let inputs_selected = now
            .head
            .packs
            .iter()
            .filter(|pack| base.inputs.contains(&pack.path))
            .count();
        let output_selected = base
            .output
            .as_ref()
            .is_some_and(|out| now.head.packs.iter().any(|pack| &pack.path == out));
        let moved = now.version != base.version;
        let released = match attempt {
            // Definite results the attempt itself returned, corroborated by HEAD.
            Attempt::Lost => moved,
            Attempt::Applied => moved && inputs_selected == 0 && output_selected,
            // The same content-addressed output can be selected by a different fold;
            // that shows reachability only, not whether this CAS applied or lost.
            // Without attempt-specific evidence an unresolved intent never closes.
            Attempt::Unresolved => false,
        };
        // Evidence is immutable after `Recorded`; closing is the only transition left.
        if released && let Ok(mut state) = self.state.lock() {
            state.open = false;
        }
        released
    }
}

/// Result of one advisory determination. Reporting a key is never deletion authority.
#[derive(Clone, Debug, Default)]
pub struct RetentionPlan {
    /// Set when no key may be reclaimed; `reclaimable` is then empty.
    pub refusal: Option<Refusal>,
    /// Orphan packs fully covered by the selection, advisory only.
    pub reclaimable: Vec<String>,
    /// Unselected objects that could not be proven covered; always retained.
    pub unverified: Vec<String>,
    /// Physical objects protected, with every reason.
    pub protected: BTreeMap<String, BTreeSet<Protection>>,
    /// Reads performed; a plan never writes.
    pub work: Work,
}

fn spend(plan: &mut RetentionPlan, session: &mut Session) {
    plan.work.add(&session.work);
    session.work = Work::default();
}

impl Authority {
    /// Determines advisory reclaimability without writes or deletes.
    ///
    /// Candidates are unselected packs whose roots and pages are all retained by
    /// the selection. Pins and open intents are fixture state. The plan is
    /// invalidated if HEAD changes while it is determined.
    pub async fn plan_fold_retention(
        &self,
        pins: &[Token],
        intents: &[FoldIntent],
    ) -> RetentionPlan {
        let mut plan = RetentionPlan::default();
        let outcome = self.determine(pins, intents, &mut plan).await;
        if let Err(refusal) = outcome {
            plan.refusal = Some(refusal);
            plan.reclaimable.clear();
        }
        plan
    }

    async fn inventory(&self) -> std::result::Result<BTreeMap<String, u64>, Refusal> {
        let mut found = BTreeMap::new();
        let mut after: Option<String> = None;
        for _ in 0..MAX_LIST_REQUESTS {
            let page = self
                .context
                .storage
                .list_page_meta(INVENTORY_PREFIX, after.as_deref(), INVENTORY_PAGE)
                .await
                .map_err(|_| Refusal::InventoryIncomplete)?;
            for object in page.objects {
                found.insert(object.path.as_str().to_string(), object.size);
            }
            if found.len() > MAX_INVENTORY {
                return Err(Refusal::InventoryIncomplete);
            }
            match page.next_start_after {
                Some(cursor) if after.as_deref().is_none_or(|prev| cursor.as_str() > prev) => {
                    after = Some(cursor);
                }
                Some(_) => return Err(Refusal::InventoryIncomplete),
                None => return Ok(found),
            }
        }
        Err(Refusal::InventoryIncomplete)
    }

    async fn determine(
        &self,
        pins: &[Token],
        intents: &[FoldIntent],
        plan: &mut RetentionPlan,
    ) -> std::result::Result<(), Refusal> {
        let mut session = self.pin().await.map_err(|_| Refusal::RootUnreadable)?;
        let first_version = session.version.clone();
        spend(plan, &mut session);
        if intents.iter().any(FoldIntent::is_open) {
            return Err(Refusal::FoldInFlight);
        }
        for pin in pins {
            self.token(pin, &mut session)
                .await
                .map_err(|_| Refusal::PinNotRetained)?;
            spend(plan, &mut session);
        }
        let inventory = self.inventory().await?;
        // Listing must contain HEAD and every selected pack before anything is classified.
        if !inventory.contains_key(HEAD)
            || session
                .head
                .packs
                .iter()
                .any(|pack| !inventory.contains_key(&pack.path))
        {
            return Err(Refusal::InventoryIncomplete);
        }
        mark(plan, HEAD, Protection::SelectedHead);
        let mut roots: Vec<Token> = session.head.recent.clone();
        for pack in session.head.packs.clone() {
            mark(plan, &pack.path, Protection::SelectedHead);
            let index = self
                .pack_index(&pack, &mut session)
                .await
                .map_err(|_| Refusal::InventoryIncomplete)?;
            spend(plan, &mut session);
            roots.extend(index.roots.iter().cloned());
        }
        let mut reachable = BTreeSet::new();
        for root in &roots {
            self.walk(
                &root.state,
                Protection::DurableRoot,
                &inventory,
                &mut session,
                plan,
                &mut reachable,
            )
            .await?;
        }
        // `token` above established exact equality with a retained root, so walking
        // the pin's state walks authenticated, selected state.
        for pin in pins {
            self.walk(
                &pin.state,
                Protection::FixturePin,
                &inventory,
                &mut session,
                plan,
                &mut BTreeSet::new(),
            )
            .await?;
        }
        let mut orphans = Vec::new();
        for path in inventory.keys() {
            if !plan.protected.contains_key(path) {
                orphans.push(path.clone());
            }
        }
        for path in orphans {
            let covered = if path.starts_with(PACK_PREFIX) {
                self.covered_pack(&path, &roots, &reachable, plan).await
            } else {
                false
            };
            if covered {
                plan.reclaimable.push(path);
            } else {
                plan.unverified.push(path);
            }
        }
        // The determination holds only if the authority did not move underneath it.
        let last = self.pin().await.map_err(|_| Refusal::RootUnreadable)?;
        plan.work.add(&last.work);
        if last.version != first_version {
            return Err(Refusal::AuthorityChanged);
        }
        Ok(())
    }

    /// Resolves every page below `root`, protecting its physical objects.
    async fn walk(
        &self,
        root: &Ref,
        label: Protection,
        inventory: &BTreeMap<String, u64>,
        session: &mut Session,
        plan: &mut RetentionPlan,
        seen: &mut BTreeSet<String>,
    ) -> std::result::Result<(), Refusal> {
        let mut stack = vec![root.clone()];
        let mut walked = BTreeSet::new();
        while let Some(page) = stack.pop() {
            if page.count == 0 || !walked.insert(page.digest.clone()) {
                continue;
            }
            if walked.len() > MAX_WALK_PAGES {
                return Err(Refusal::InventoryIncomplete);
            }
            let mut location = Some(page_path(&page.digest));
            if session.head.inline.contains_key(&page.digest) {
                location = None;
            } else {
                for pack in session.head.packs.clone().iter().rev() {
                    let index = self
                        .pack_index(pack, session)
                        .await
                        .map_err(|_| Refusal::InventoryIncomplete)?;
                    if index.nodes.contains_key(&page.digest) {
                        location = Some(pack.path.clone());
                        break;
                    }
                }
            }
            if let Some(path) = location {
                if !inventory.contains_key(&path) {
                    return Err(Refusal::InventoryIncomplete);
                }
                mark(plan, &path, label);
            }
            let node = self
                .node(&page, session)
                .await
                .map_err(|_| Refusal::InventoryIncomplete)?;
            spend(plan, session);
            seen.insert(page.digest.clone());
            if let Node::Branch(children) = node.as_ref() {
                stack.extend(children.iter().cloned());
            }
        }
        Ok(())
    }

    /// Authenticates an unselected pack and proves the selection already retains
    /// every root and page it holds.
    async fn covered_pack(
        &self,
        path: &str,
        roots: &[Token],
        reachable: &BTreeSet<String>,
        plan: &mut RetentionPlan,
    ) -> bool {
        let Ok(bytes) = self
            .context
            .store
            .get_range(path, 0..MAX_PACK_BYTES as u64 + 1)
            .await
        else {
            return false;
        };
        plan.work.range_reads += 1;
        plan.work.bytes_read += bytes.len() as u64;
        if bytes.len() > MAX_PACK_BYTES
            || format!(
                "{PACK_PREFIX}{}.bin",
                index::commitment(&self.context.scope, b"pack", &bytes)
            ) != path
        {
            return false;
        }
        let mut stream = serde_json::Deserializer::from_slice(&bytes).into_iter::<PackIndex>();
        let Some(Ok(index)) = stream.next() else {
            return false;
        };
        let header = stream.byte_offset();
        if index.format != FORMAT
            || index.scope != self.context.scope
            || index.roots.is_empty()
            || index.roots.iter().any(|root| !roots.contains(root))
        {
            return false;
        }
        index.nodes.iter().all(|(digest, span)| {
            let start = header.saturating_add(span.offset as usize);
            bytes
                .get(start..start.saturating_add(span.bytes))
                .is_some_and(|page| index::digest(&self.context.scope, page) == *digest)
                && reachable.contains(digest)
        })
    }
}

fn mark(plan: &mut RetentionPlan, path: &str, label: Protection) {
    plan.protected
        .entry(path.to_string())
        .or_default()
        .insert(label);
}
