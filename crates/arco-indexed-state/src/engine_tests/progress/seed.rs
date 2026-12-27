//! Crafted roots at the edge of the format.
//!
//! A tree of 8 levels has at least 2,097,152 cells, too many to store in a test. So
//! these trees are written in part:
//!
//! - Every page that a largest command can read or change is stored, with each sibling
//!   that a removal joins, in a pack of the revision that its reference names.
//! - Each other subtree is only a reference. It has the fewest cells of its level, or a
//!   given number, and a revision in the [`ABSENT_REVISIONS`] oldest ones. There are
//!   enough of these for all its pages at [`PAGES_PER_REVISION`] pages in each pack.
//!   The checkpoint lists their packs, but the objects do not exist.
//!
//! The names of absent objects contain [`ABSENT`], and the tests check that no read
//! asks for one. Nothing here claims that such a root is stored completely. A case with
//! `stored` has no absent page or object, on trees of 5 levels.

use super::*;
use crate::format::{
    Cell, CheckpointWriter, MAX_CHECKPOINT_ENTRIES, MAX_HEAD_PAGES, MAX_PACK, MAX_PACK_INDEX,
    MAX_PACK_PAGES, WRITE_PAGE,
};

/// Cells that one tree may have.
pub(super) const MAX_CELLS: u64 = 16_000_000;
/// Oldest revisions, each in an absent pack: 120 full pages of the checkpoint.
pub(super) const ABSENT_REVISIONS: u64 = 120 * MAX_CHECKPOINT_ENTRIES as u64;
/// So many pages with the longest keys and small values fit in one pack.
const PAGES_PER_REVISION: u64 = 800;
/// Part of the path of every absent object. Real names are random.
pub(super) const ABSENT: &str = "/0000000000000000";

/// A key of the greatest length that starts with `prefix`.
pub(super) fn pad(prefix: &str, fill: &str) -> String {
    format!("{prefix}{}", fill.repeat(MAX_KEY - prefix.len()))
}

/// A pack of one old revision that is not stored.
pub(super) fn absent_pack(scope: &str, revision: u64) -> PackRef {
    let name = revision.to_be_bytes();
    PackRef {
        object: format!("{revision:032x}"),
        bytes: 3_200_000,
        digest: format::digest(scope, "pack", &name),
        index_bytes: 60_000,
        index_digest: format::digest(scope, "pack-index", &name),
        first: revision,
        last: revision,
    }
}

/// A full checkpoint page over such packs that is not stored either.
pub(super) fn absent_pointer(scope: &str, level: u8, at: u64) -> Pointer {
    let count = (MAX_CHECKPOINT_ENTRIES as u64).pow(u32::from(level) + 1);
    Pointer {
        object: format!("{:032x}", at * count),
        offset: 100,
        bytes: 37_000,
        digest: format::digest(scope, "checkpoint-page", &[level, at as u8]),
        level,
        count,
        first: at * count,
        last: (at + 1) * count - 1,
    }
}

/// How one removal changes its path from the leaf up.
#[derive(Clone, Copy, Debug)]
pub(super) struct Removal {
    /// The level where the two siblings are too large for one page and share their
    /// entries. Below it, or everywhere without one, they are joined.
    pub share: Option<u8>,
    /// The path goes through the last child of each page, whose sibling is the left one.
    pub last: bool,
}

/// Key prefixes of the stored leaves that a command changes.
#[derive(Default)]
pub(super) struct Leaves {
    /// Leaves with no room, on paths of full pages.
    pub full: Vec<String>,
    /// Leaves with 4 cells.
    pub thin: Vec<(String, Removal)>,
    /// One more full path in each tree, for the earlier commands of a revision.
    pub extra: Vec<String>,
}

/// The limit of HEAD that the recent roots reach.
#[derive(Clone, Copy, Debug)]
pub(super) enum Fill {
    Bytes,
    Roots,
    Pages,
}

/// A root at the edge.
#[derive(Clone, Copy)]
pub(super) struct Case {
    pub name: &'static str,
    /// Level of both roots before and after the command.
    pub level: u8,
    pub after: u8,
    /// Children of both roots. The first `full` are full pages with `paths` paths of
    /// full pages below each. Then come two for each removal, then distant ones.
    pub width: usize,
    pub full: usize,
    pub paths: usize,
    pub removals: &'static [Removal],
    pub extra: bool,
    /// Both trees have the most cells that are allowed.
    pub most_cells: bool,
    /// All pages and objects exist, and all commits after the trees are real. Then
    /// `fill` is not used.
    pub stored: bool,
    pub fill: Fill,
    /// Packs in HEAD and in the last page of the checkpoint.
    pub packs: usize,
    pub tail: usize,
    /// Least bytes of the new pack, so that the command cannot become a small one.
    pub least: u64,
}

/// Writes pages in order, children first, and packs of one revision each.
struct Seed<'a> {
    scope: &'a str,
    revision: u64,
    pages: Pages,
    bytes: usize,
    packs: Vec<(PackRef, Bytes)>,
    leaves: Leaves,
    stored: bool,
    /// Pages of the absent subtrees so far.
    absent: u64,
}

impl<'a> Seed<'a> {
    fn new(scope: &'a str, revision: u64, stored: bool) -> Self {
        Self {
            scope,
            revision,
            pages: Pages::new(),
            bytes: 0,
            packs: Vec::new(),
            leaves: Leaves::default(),
            stored,
            absent: 0,
        }
    }

    fn page(&mut self, node: &Node) -> Ref {
        let (mut page, bytes) = format::encode_page(self.scope, node, self.revision).unwrap();
        if self.pages.len() == MAX_PACK_PAGES
            || self.bytes + bytes.len() > MAX_PACK - MAX_PACK_INDEX
        {
            self.flush(Vec::new());
            page.revision = self.revision;
        }
        self.bytes += bytes.len();
        self.pages.insert(page.digest.clone(), bytes);
        page
    }

    fn flush(&mut self, roots: Vec<Root>) {
        let pages = std::mem::take(&mut self.pages);
        let covered = (self.revision, self.revision);
        let (pack, _, object) =
            format::encode_pack(self.scope, &new_id(), 0, covered, roots, &pages).unwrap();
        self.packs.push((pack, object));
        self.bytes = 0;
        self.revision += 1;
    }

    fn cell(&self, value: usize) -> Cell {
        Cell {
            generation: self.revision,
            expires_at_ms: None,
            value: vec![7; value],
            object: None,
        }
    }

    fn leaf(&mut self, prefix: &str, cells: usize, value: usize) -> Ref {
        let cells = (0..cells)
            .map(|at| (pad(&format!("{prefix}{at:x}"), "m"), self.cell(value)))
            .collect();
        self.page(&Node::Leaf(cells))
    }

    /// A branch whose children come from `child`, which gets their place and prefix.
    fn branch(
        &mut self,
        prefix: &str,
        width: usize,
        mut child: impl FnMut(&mut Self, usize, &str) -> Ref,
    ) -> Ref {
        let children = (0..width)
            .map(|at| child(self, at, &format!("{prefix}{at:x}")))
            .collect();
        self.page(&Node::Branch(children))
    }

    /// A subtree that no command here reads, with the fewest cells of its level.
    fn distant(&mut self, prefix: &str, level: u8) -> Ref {
        if !self.stored {
            return self.absent(prefix, level, 4 * 8_u64.pow(u32::from(level)));
        }
        if level == 0 {
            return self.leaf(prefix, 4, 1);
        }
        self.branch(prefix, 8, |seed, _, child| seed.distant(child, level - 1))
    }

    fn absent(&mut self, prefix: &str, level: u8, count: u64) -> Ref {
        // Leaves of 4 cells, and at most a seventh as many branches of 8 children.
        let leaves = count.div_ceil(4);
        self.absent += leaves + leaves / 7 + u64::from(level);
        let revision = self.absent / PAGES_PER_REVISION;
        assert!(revision < ABSENT_REVISIONS, "no pack has room for them");
        let depth = usize::from(level);
        Ref {
            digest: format::digest(self.scope, "page", prefix.as_bytes()),
            bytes: if level == 0 { 2_840 } else { 11_600 },
            level,
            count,
            revision,
            first: pad(&format!("{prefix}{}0", "0".repeat(depth)), "m"),
            last: pad(&format!("{prefix}{}3", "7".repeat(depth)), "m"),
        }
    }

    /// A leaf of 16 cells that has no room for another byte or cell.
    fn full_leaf(&mut self, prefix: &str) -> Ref {
        let cells: Vec<_> = (0..WIDTH)
            .map(|at| (pad(&format!("{prefix}{at:x}"), "m"), self.cell(0)))
            .collect();
        let room = WRITE_PAGE - encode(&Node::Leaf(cells)).unwrap().len();
        self.leaf(prefix, WIDTH, room / WIDTH / 4 * 3)
    }

    /// A page with no room, so that an insert below it cuts every level. `paths` of its
    /// children are full pages too, and each of them has one path.
    fn full(&mut self, prefix: &str, level: u8, paths: usize) -> Ref {
        if level == 0 {
            self.leaves.full.push(prefix.to_owned());
            return self.full_leaf(prefix);
        }
        self.branch(prefix, WIDTH, |seed, at, child| {
            if at < paths {
                seed.full(child, level - 1, 1)
            } else {
                seed.distant(child, level - 1)
            }
        })
    }

    /// A page with the fewest entries on the path of a removal.
    fn thin(&mut self, prefix: &str, level: u8, removal: Removal) -> Ref {
        if level == 0 {
            self.leaves.thin.push((prefix.to_owned(), removal));
            return self.leaf(prefix, 4, MAX_VALUE);
        }
        let (path, sibling) = if removal.last { (7, 6) } else { (0, 1) };
        self.branch(prefix, 8, |seed, at, child| {
            if at == path {
                seed.thin(child, level - 1, removal)
            } else if at == sibling {
                seed.sibling(child, level - 1, removal)
            } else {
                seed.distant(child, level - 1)
            }
        })
    }

    /// The page that is joined with a page of `removal`, or shares entries with it.
    fn sibling(&mut self, prefix: &str, level: u8, removal: Removal) -> Ref {
        let width = match removal.share {
            // The page beside it keeps its size, so nothing reads this one.
            Some(share) if share < level => return self.distant(prefix, level),
            Some(share) if share == level => WIDTH,
            _ => 8,
        };
        match (level, width) {
            (0, WIDTH) => self.full_leaf(prefix),
            (0, _) => self.leaf(prefix, 4, MAX_VALUE),
            _ => self.branch(prefix, width, |seed, _, child| {
                seed.distant(child, level - 1)
            }),
        }
    }

    fn tree(&mut self, prefix: &str, case: &Case) -> Ref {
        let level = case.level - 1;
        let pairs = case.full + 2 * case.removals.len();
        let mut count = 0;
        let root = self.branch(prefix, case.width, |seed, at, child| {
            let page = if at < case.full {
                seed.full(child, level, case.paths)
            } else if at < pairs {
                let removal = case.removals[(at - case.full) / 2];
                // Only the last pair can have its path in the last child of the root.
                let second = (at - case.full) % 2 == 1;
                let swapped = removal.last && pairs == case.width && at + 2 >= pairs;
                if second == swapped {
                    seed.thin(child, level, removal)
                } else {
                    seed.sibling(child, level, removal)
                }
            } else if case.extra && at == pairs {
                let page = seed.full(child, level, 1);
                let leaf = seed.leaves.full.pop().unwrap();
                seed.leaves.extra.push(leaf);
                page
            } else if case.most_cells && at + 1 == case.width {
                seed.absent(child, level, MAX_CELLS - count)
            } else {
                seed.distant(child, level)
            };
            count += page.count;
            page
        });
        let more = (case.full * case.paths) as u64;
        assert!(root.count + more <= MAX_CELLS, "{} cells", root.count);
        root
    }

    /// One leaf with short keys.
    fn filler(&mut self, prefix: &str, cells: usize, value: usize) -> Ref {
        let cells = (0..cells)
            .map(|at| (format!("{prefix}fill{at:02}"), self.cell(value)))
            .collect();
        self.page(&Node::Leaf(cells))
    }

    /// A tree of 511 small pages.
    fn many_pages(&mut self) -> Ref {
        let mut level: Vec<Ref> = (0..478)
            .map(|leaf| {
                let cells = (0..4)
                    .map(|at| {
                        let mut cell = self.cell(0);
                        cell.generation = 0;
                        (format!("kv/{:04x}", leaf * 4 + at), cell)
                    })
                    .collect();
                self.page(&Node::Leaf(cells))
            })
            .collect();
        while level.len() > 1 {
            level = level
                .chunks(WIDTH)
                .map(|children| self.page(&Node::Branch(children.to_vec())))
                .collect();
        }
        level.remove(0)
    }
}

fn next_root(scope: &str, before: &Root, catalog: &Ref, records: &Ref) -> Root {
    let revision = before.revision + 1;
    Root {
        revision,
        commit_id: format::digest(scope, "commit", &revision.to_be_bytes()),
        committed_at_ms: before.committed_at_ms,
        catalog: catalog.clone(),
        records: records.clone(),
    }
}

/// Adds recent roots until HEAD is at the limit. The last one selects the deep trees
/// again, whose pages are in a pack. `tuned` sets the bytes of one page.
fn fill_head(scope: &str, head: &mut Head, fill: Fill, tuned: usize) {
    let deep = head.metadata.current.clone();
    let mut last = deep.clone();
    let mut roots = Vec::new();
    let mut pages = Pages::new();
    let fillers = match fill {
        Fill::Bytes | Fill::Roots => MAX_RECENT - 1,
        Fill::Pages => 1,
    };
    for number in 0..fillers {
        let mut seed = Seed::new(scope, last.revision + 1, true);
        let (catalog, records) = match fill {
            Fill::Roots => (seed.filler("kv/", 1, 1), deep.records.clone()),
            Fill::Pages => (seed.many_pages(), seed.filler("zz/", 1, 1)),
            Fill::Bytes if number == 0 => {
                (seed.filler("kv/", 11, 2_046), seed.filler("zz/", 11, tuned))
            }
            Fill::Bytes => (seed.filler("kv/", 11, 2_046), deep.records.clone()),
        };
        last = next_root(scope, &last, &catalog, &records);
        roots.push(last.clone());
        pages.extend(seed.pages);
    }
    last = next_root(scope, &last, &deep.catalog, &deep.records);
    roots.push(last.clone());
    head.metadata.recent = roots;
    head.metadata.current = last;
    head.set_pages(pages);
}

async fn store(storage: &ScopedStorage, path: &str, object: Bytes) {
    storage
        .put_raw(path, object, WritePrecondition::DoesNotExist)
        .await
        .unwrap();
}

/// Starts again with two empty trees as the first revision after a crafted checkpoint.
/// Its pages are written children first, and the last one is the root. All older
/// history has expired.
pub(super) async fn start_after(
    storage: &ScopedStorage,
    authority: &Authority,
    pages: impl FnOnce(&mut dyn FnMut(CheckpointPage) -> Pointer) -> Pointer,
) {
    let object = new_id();
    let mut writer = CheckpointWriter::new(authority.scope(), &object, 0);
    let top = pages(&mut |page: CheckpointPage| writer.push(&page).unwrap());
    let path = format::checkpoint_path(&object);
    store(storage, &path, writer.finish().unwrap()).await;
    let mut head = authority.pin().await.unwrap().head;
    let root = &mut head.metadata.current;
    root.revision = top.last + 1;
    root.catalog.revision = root.revision;
    root.records.revision = root.revision;
    head.metadata.history.oldest = root.revision;
    head.metadata.recent = vec![head.metadata.current.clone()];
    head.metadata.checkpoint = Some(top);
    replace_head(storage, head.encode().unwrap().to_vec()).await;
}

/// Commits and packs `count` small revisions.
async fn small_packs(authority: &Authority, key: &str, count: usize) {
    for number in 1..=count {
        put(authority, key, &number.to_string()).await;
        authority.pack().await.unwrap();
        if number.is_multiple_of(8) && count > MAX_PACKS {
            authority.checkpoint().await.unwrap();
        }
    }
}

/// Builds the root of `case`.
pub(super) async fn edge(case: &Case) -> (Arc<Backend>, Authority, Leaves) {
    let (backend, storage, authority) = open().await;
    let scope = authority.scope();
    if case.stored {
        small_packs(&authority, "kv/a", case.tail).await;
    } else {
        start_after(&storage, &authority, |push| {
            let packs = (0..case.tail as u64).map(|at| absent_pack(scope, ABSENT_REVISIONS + at));
            let leaf = push(CheckpointPage::Leaf(packs.collect()));
            let full = ABSENT_REVISIONS / MAX_CHECKPOINT_ENTRIES as u64;
            let mut children: Vec<_> = (0..full).map(|at| absent_pointer(scope, 0, at)).collect();
            children.push(leaf);
            push(CheckpointPage::Branch(children))
        })
        .await;
        small_packs(&authority, "kv/a", case.packs - 1).await;
    }

    let mut head = authority.pin().await.unwrap().head;
    let mut before = head.metadata.current.clone();
    let mut seed = Seed::new(scope, before.revision + 1, case.stored);
    let catalog = seed.tree("kv/", case);
    let records = seed.tree("zz/", case);
    before.revision = seed.revision - 1;
    let root = next_root(scope, &before, &catalog, &records);
    seed.flush(vec![root.clone()]);
    for (pack, object) in seed.packs {
        store(&storage, &format::pack_path(&pack.object), object).await;
        head.metadata.packs.push(pack);
    }
    let leaves = seed.leaves;
    head.metadata.history.oldest = root.revision;
    head.metadata.current = root;
    head.begin_write(&new_id()).unwrap();

    if case.stored {
        replace_head(&storage, head.encode().unwrap().to_vec()).await;
        // A cell of the first tree that is on no path of the command.
        let key = pad("kv/0f000", "m");
        small_packs(&authority, &key, MAX_PACKS - 1 - head.metadata.packs.len()).await;
        // The engine packs into the last place by itself when HEAD is full.
        let mut number = 0;
        while authority.pin().await.unwrap().head.metadata.packs.len() < MAX_PACKS {
            put(&authority, &key, &number.to_string()).await;
            number += 1;
            assert!(number <= MAX_RECENT + 1);
        }
        for number in 0..4 {
            put(&authority, &key, &number.to_string()).await;
        }
        return (backend, authority, leaves);
    }

    let mut full = head.clone();
    fill_head(scope, &mut full, case.fill, 0);
    let mut bytes = full.encode().unwrap();
    if matches!(case.fill, Fill::Bytes) {
        // The page length has two more digits in its reference and in the directory.
        let room = MAX_HEAD - bytes.len() - 8;
        full = head;
        fill_head(scope, &mut full, case.fill, room / 11 / 4 * 3);
        bytes = full.encode().unwrap();
    }
    assert_eq!(full.metadata.packs.len(), case.packs);
    match case.fill {
        Fill::Bytes => assert!(MAX_HEAD - bytes.len() < 64, "{} bytes", bytes.len()),
        Fill::Roots => assert_eq!(full.metadata.recent.len(), MAX_RECENT),
        Fill::Pages => assert_eq!(full.pages().len(), MAX_HEAD_PAGES),
    }
    replace_head(&storage, bytes.to_vec()).await;
    (backend, authority, leaves)
}
