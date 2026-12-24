//! What is really below each page, against what its parent says about it.

use super::*;
use crate::format::Cell;

/// The least entries of a page that is not a root (section 5 of the format).
const LEAST_CELLS: usize = 4;
const LEAST_CHILDREN: usize = 8;

type Known = BTreeMap<(String, u64), (Ref, Arc<Node>)>;

/// Pages read or staged so far. It has its own copies, so that looking at a tree
/// changes neither the cache nor the read budget of the operation under test.
#[derive(Default)]
pub(super) struct PageStore {
    stored: Known,
    staged: Known,
}

fn name(page: &Ref) -> (String, u64) {
    (page.digest.clone(), page.revision)
}

pub(super) fn children(node: &Node) -> &[Ref] {
    match node {
        Node::Leaf(_) => &[],
        Node::Branch(children) => children,
    }
}

fn is_known(known: &Known, page: &Ref) -> bool {
    known.get(&name(page)).is_some_and(|(owner, _)| {
        assert_eq!(owner, page, "two references to one page differ");
        true
    })
}

impl PageStore {
    pub(super) fn node(&self, page: &Ref) -> &Node {
        let known = [&self.staged, &self.stored];
        let known = known.into_iter().find(|known| is_known(known, page));
        &known.expect("every selected page was read")[&name(page)].1
    }

    /// Reads the pages of a published revision that are not known yet.
    pub(super) async fn read(&mut self, authority: &Authority, token: &Token) {
        let mut session = authority.pin().await.unwrap();
        session.budget = Budget {
            reads: u64::MAX,
            bytes: u64::MAX,
        };
        let mut open: Vec<Ref> = token.root.trees().into_iter().cloned().collect();
        while let Some(page) = open.pop() {
            if !is_known(&self.stored, &page) {
                let node = authority.page(&page, &mut session).await.unwrap();
                open.extend_from_slice(children(&node));
                self.stored.insert(name(&page), (page, node));
            }
        }
    }

    /// Takes over the staged pages that the trees of a transaction reach.
    pub(super) fn stage(&mut self, txn: &PointTxn) {
        let mut open = txn.trees.to_vec();
        while let Some(page) = open.pop() {
            if page.revision == txn.revision && !is_known(&self.staged, &page) {
                let bytes = &txn.session.pending[&page.digest];
                let node = format::decode_page(txn.authority.scope(), &page, bytes).unwrap();
                open.extend_from_slice(children(&node));
                self.staged.insert(name(&page), (page, Arc::new(node)));
            }
        }
    }

    pub(super) fn forget_staged(&mut self) {
        self.staged.clear();
    }

    /// Checks every page of a tree, and that its leaves in order are exactly `rows`.
    /// Returns the first and the last key of every leaf.
    pub(super) fn check(&self, tree: &Ref, rows: &Rows) -> Vec<String> {
        let mut found = Vec::new();
        let mut edges = Vec::new();
        self.walk(tree, true, &mut found, &mut edges);
        for ((key, cell), (expected, row)) in found.iter().zip(rows) {
            assert_eq!(
                (*key, &cell.value, cell.generation, cell.expires_at_ms),
                (expected.as_str(), &row.value, row.generation, row.expiry),
                "the leaves differ from the model"
            );
        }
        assert_eq!(found.len(), rows.len(), "rows in the leaves");
        edges
    }

    fn walk<'a>(
        &'a self,
        page: &Ref,
        is_root: bool,
        rows: &mut Vec<(&'a str, &'a Cell)>,
        edges: &mut Vec<String>,
    ) {
        let start = rows.len();
        match self.node(page) {
            Node::Leaf(cells) => {
                assert_eq!(page.level, 0, "a leaf has level 0");
                assert!(is_root || cells.len() >= LEAST_CELLS, "a leaf is too small");
                rows.extend(cells.iter().map(|(key, cell)| (key.as_str(), cell)));
                edges.extend(cells.first().map(|(key, _)| key.clone()));
                edges.extend(cells.last().map(|(key, _)| key.clone()));
            }
            Node::Branch(children) => {
                let least = if is_root { 2 } else { LEAST_CHILDREN };
                assert!(children.len() >= least, "a branch is too small");
                for child in children {
                    assert_eq!(child.level + 1, page.level, "the level of a child");
                    assert!(child.revision <= page.revision, "a child is newer");
                    self.walk(child, false, rows, edges);
                }
                let mut pairs = children.windows(2);
                assert!(
                    pairs.all(|pair| pair[0].last < pair[1].first),
                    "siblings overlap or are out of order"
                );
            }
        }
        let below = &rows[start..];
        assert!(
            below.windows(2).all(|pair| pair[0].0 < pair[1].0),
            "keys are out of order"
        );
        let edge = |row: Option<&(&'a str, &'a Cell)>| row.map_or("", |(key, _)| *key);
        assert_eq!(
            (page.count, page.first.as_str(), page.last.as_str()),
            (below.len() as u64, edge(below.first()), edge(below.last())),
            "a reference differs from what is below it"
        );
    }

    /// The pages that one change took out of a tree and put into it, by level.
    pub(super) fn replaced(&self, old: &Ref, new: &Ref) -> BTreeMap<u8, [Vec<Ref>; 2]> {
        let mut open = [vec![old.clone()], vec![new.clone()]];
        let mut levels = BTreeMap::new();
        for level in (0..=old.level.max(new.level)).rev() {
            let here = open.each_ref().map(|pages| {
                let pages = pages.iter().filter(|page| page.level == level);
                pages.cloned().collect::<Vec<_>>()
            });
            let missing_in = |other: &[Ref], pages: &[Ref]| {
                let known: BTreeSet<_> = other.iter().map(|page| &page.digest).collect();
                let pages = pages.iter().filter(|page| !known.contains(&page.digest));
                pages.cloned().collect::<Vec<_>>()
            };
            let changed = [
                missing_in(&here[1], &here[0]),
                missing_in(&here[0], &here[1]),
            ];
            for (open, changed) in open.iter_mut().zip(&changed) {
                open.retain(|page| page.level < level);
                for page in changed {
                    open.extend_from_slice(children(self.node(page)));
                }
            }
            levels.insert(level, changed);
        }
        levels
    }
}
