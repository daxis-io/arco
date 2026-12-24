"""Applies one named fault to the engine. Every pattern must match exactly once."""
import sys
from pathlib import Path

SRC = Path("crates/arco-indexed-state/src")
CASES = {
    "child_for_off_by_one": ("tree.rs", "child.last.as_str() < key)", "child.last.as_str() <= key)"),
    "join_wrong_order": ("points.rs", """                    let union = if right {
                        tree::join(small, sibling)?
                    } else {""", """                    let union = if !right {
                        tree::join(small, sibling)?
                    } else {"""),
    "skip_page_reference_check": ("format.rs", """    if describe(scope, &node, bytes, expected.revision)? != *expected {
        return Err(invalid("page differs from its reference"));
    }
    Ok(node)""", """    describe(scope, &node, bytes, expected.revision)?;
    Ok(node)"""),
    "publish_without_page_check": ("points.rs", "if let Node::Branch(children) = format::decode_page(self.scope(), &page, bytes)? {",
        "if let Node::Branch(children) = serde_json::from_slice::<Node>(bytes)? {"),
    "leaf_range_misses_last_key": ("format.rs", """                key(entries.first()),
                key(entries.last()),""", """                key(entries.first()),
                key(entries.get(entries.len().saturating_sub(2))),"""),
    "lookup_excludes_last_key": ("lib.rs", "key > page.last.as_str()", "key >= page.last.as_str()"),
    "scan_skips_last_key": ("lib.rs", "child.last.as_str() < start ||", "child.last.as_str() <= start ||"),
    "cut_loses_a_cell": ("tree.rs", """        Node::Leaf(mut cells) if cells.len() > WIDTH => {
            let right = cells.split_off(cells.len() / 2);""", """        Node::Leaf(mut cells) if cells.len() > WIDTH => {
            let right = cells.split_off(cells.len() / 2);
            cells.pop();"""),
    "no_leaf_join": ("tree.rs", "const MIN_CELLS: usize = 4;", "const MIN_CELLS: usize = 2;"),
    "no_root_collapse": ("points.rs", "Node::Branch(mut children) if children.len() == 1 => children.remove(0),",
        "Node::Branch(mut children) if children.is_empty() => children.remove(0),"),
    "restore_also_moves_records": ("points.rs", "        txn.start = txn.trees.clone();\n        txn.restored = true;",
        "        txn.trees[RECORDS] = source.root.records.clone();\n        txn.start = txn.trees.clone();\n        txn.restored = true;"),
    "exclude_keeps_changes": ("points.rs", "        self.trees = self.start.clone();\n        self.keys.clear();", "        self.keys.clear();"),
}
file, old, new = CASES[sys.argv[1]]
path = SRC / file
text = path.read_text()
assert text.count(old) == 1, (sys.argv[1], text.count(old))
path.write_text(text.replace(old, new))
