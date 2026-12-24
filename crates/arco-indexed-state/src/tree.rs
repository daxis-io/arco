//! Size rules for tree pages (section 5 of the format).
//!
//! Writers keep every page within [`WRITE_PAGE`] bytes and [`WIDTH`] entries, and
//! every page except a root at or above a minimum. The minimum bounds the depth.

use crate::format::{Cell, Node, Ref, WIDTH, WRITE_PAGE};
use crate::{Result, encode, invalid};

const MIN_CELLS: usize = 4;
const MIN_CHILDREN: usize = 8;

/// A page below its minimum must be joined with a sibling, unless it is a root.
pub(crate) fn underfull(node: &Node) -> bool {
    match node {
        Node::Leaf(cells) => cells.len() < MIN_CELLS,
        Node::Branch(children) => children.len() < MIN_CHILDREN,
    }
}

/// Appends the right sibling's entries. Both pages must have the same type.
pub(crate) fn join(left: Node, right: Node) -> Result<Node> {
    match (left, right) {
        (Node::Leaf(mut left), Node::Leaf(right)) => {
            left.extend(right);
            Ok(Node::Leaf(left))
        }
        (Node::Branch(mut left), Node::Branch(right)) => {
            left.extend(right);
            Ok(Node::Branch(left))
        }
        _ => Err(invalid("siblings differ in level")),
    }
}

/// Cuts a page that is too large into two, and returns any other page unchanged.
pub(crate) fn cut(node: Node) -> Result<Vec<Node>> {
    let bytes = encode(&node)?.len();
    Ok(match node {
        Node::Leaf(mut cells) if bytes > WRITE_PAGE => {
            let right = cells.split_off(middle(&cells)?);
            vec![Node::Leaf(cells), Node::Leaf(right)]
        }
        Node::Leaf(mut cells) if cells.len() > WIDTH => {
            let right = cells.split_off(cells.len() / 2);
            vec![Node::Leaf(cells), Node::Leaf(right)]
        }
        // Sixteen children always fit, so branches are cut by count only.
        Node::Branch(mut children) if children.len() > WIDTH => {
            let right = children.split_off(children.len() / 2);
            vec![Node::Branch(children), Node::Branch(right)]
        }
        whole => vec![whole],
    })
}

/// The position where the two halves are closest in encoded bytes.
fn middle(cells: &[(String, Cell)]) -> Result<usize> {
    let sizes = cells
        .iter()
        .map(|cell| Ok(encode(cell)?.len()))
        .collect::<Result<Vec<_>>>()?;
    let total: usize = sizes.iter().sum();
    let mut left = 0;
    let mut best = (usize::MAX, 1);
    for (at, size) in sizes.iter().enumerate().take(sizes.len() - 1) {
        left += size;
        best = best.min((left.abs_diff(total - left), at + 1));
    }
    Ok(best.1)
}

/// Position of the only child that can hold `key`. A key beyond the end belongs
/// to the last child, which is where an insert puts it.
pub(crate) fn child_for(children: &[Ref], key: &str) -> usize {
    children
        .partition_point(|child| child.last.as_str() < key)
        .min(children.len().saturating_sub(1))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;
    use crate::format::{MAX_KEY, MAX_VALUE, ValueRef, encode_page};

    fn entry(number: usize, key: usize, value: usize) -> (String, Cell) {
        (
            format!("{number:0>width$}", width = key),
            Cell {
                generation: u64::MAX,
                expires_at_ms: Some(i64::MAX),
                value: vec![255; value],
                object: (value == MAX_VALUE).then(|| ValueRef {
                    id: "f".repeat(32),
                    kind: "t".repeat(32),
                    bytes: 4_194_304,
                    digest: "f".repeat(64),
                }),
            },
        )
    }

    fn check(parts: &[Node], expected: usize) {
        let mut total = 0;
        for part in parts {
            let (page, _) = encode_page("scope", part, u64::MAX).unwrap();
            assert!(page.bytes <= WRITE_PAGE as u64);
            assert!(parts.len() == 1 || !underfull(part));
            total += match part {
                Node::Leaf(cells) => cells.len(),
                Node::Branch(children) => children.len(),
            };
        }
        assert_eq!(total, expected);
        // Order is kept across the cut.
        if let [Node::Leaf(left), Node::Leaf(right)] = parts {
            assert!(left.last().unwrap().0 < right.first().unwrap().0);
        }
    }

    /// Fills a page in a repeatable mixed order until one more cell must cut it.
    #[test]
    fn every_cut_leaves_two_pages_within_both_limits() {
        for seed in 0..500_usize {
            let mut state = seed.wrapping_mul(0x9e37_79b9) + 1;
            let mut cells = Vec::new();
            loop {
                state = state.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                let big = (state >> 16) % 3 != 0;
                let (key, value) = if big { (MAX_KEY, MAX_VALUE) } else { (24, 8) };
                cells.push(entry(cells.len(), key, value));
                cells.sort_by(|a, b| a.0.cmp(&b.0));
                cells.dedup_by(|a, b| a.0 == b.0);
                let parts = cut(Node::Leaf(cells.clone())).unwrap();
                check(&parts, cells.len());
                if parts.len() == 2 {
                    break;
                }
            }
        }
    }

    #[test]
    fn joined_siblings_share_entries_when_the_union_is_too_large() {
        let small: Vec<_> = (0..3).map(|n| entry(n, 24, 8)).collect();
        let full: Vec<_> = (3..19).map(|n| entry(n, 24, 8)).collect();
        assert!(underfull(&Node::Leaf(small.clone())));
        let union = join(Node::Leaf(small.clone()), Node::Leaf(full)).unwrap();
        let parts = cut(union).unwrap();
        assert_eq!(parts.len(), 2);
        check(&parts, 19);
        let union = join(
            Node::Leaf(small),
            Node::Leaf((3..7).map(|n| entry(n, 24, 8)).collect()),
        );
        assert_eq!(cut(union.unwrap()).unwrap().len(), 1);
        assert!(join(Node::Leaf(Vec::new()), Node::Branch(Vec::new())).is_err());
    }

    #[test]
    fn branches_are_cut_into_halves_that_both_keep_the_minimum() {
        let children: Vec<Ref> = (0..=WIDTH)
            .map(|n| {
                let leaf = Node::Leaf(vec![entry(n, MAX_KEY, 1)]);
                encode_page("scope", &leaf, u64::MAX).unwrap().0
            })
            .collect();
        for (at, child) in children.iter().enumerate() {
            assert_eq!(child_for(&children, &child.first), at);
        }
        assert_eq!(child_for(&children, "~"), WIDTH);
        assert_eq!(child_for(&children, "!"), 0);
        let whole = cut(Node::Branch(children[..WIDTH].to_vec())).unwrap();
        check(&whole, WIDTH);
        assert_eq!(whole.len(), 1);
        let parts = cut(Node::Branch(children)).unwrap();
        assert_eq!(parts.len(), 2);
        check(&parts, WIDTH + 1);
    }
}
