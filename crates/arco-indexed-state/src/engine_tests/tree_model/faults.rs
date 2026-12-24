//! Correctly hashed pages whose parent describes a child wrongly.
//!
//! | Fault | A lookup of a stored key | Publication, if this revision wrote the child |
//! |---|---|---|
//! | range too narrow or shifted | refused inside the range, a false absence outside | refused |
//! | range too wide, or two children swapped | refused | refused |
//! | wrong count | refused | refused |
//! | child left out | a false absence | not refused |
//!
//! So no single lookup can detect a range that hides a key, and publication is the
//! last place that can. The ignored tests at the end are the cases that it lets pass.
//! No known writer makes them: they need a parent page that was put together wrongly.

use super::pages::children;
use super::*;

/// The only place that builds a page, for the next page format to replace.
fn forge(scope: &str, children: Vec<Ref>, revision: u64) -> Result<(Ref, Bytes)> {
    format::encode_page(scope, &Node::Branch(children), revision)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Fault {
    Narrow,
    Wide,
    Shifted,
    Swapped,
    Miscounted,
    Omitted,
}
const FAULTS: [Fault; 6] = [
    Fault::Narrow,
    Fault::Wide,
    Fault::Shifted,
    Fault::Swapped,
    Fault::Miscounted,
    Fault::Omitted,
];
/// The child that gets a wrong description. `Swapped` also takes the next one.
const CHILD: usize = 1;

impl Fault {
    /// Changes what a parent says. `keys` are the stored keys below the child.
    fn apply(self, children: &mut Vec<Ref>, keys: &[String]) {
        let child = &mut children[CHILD];
        match self {
            Self::Narrow => child.last = keys[keys.len() - 2].clone(),
            Self::Wide => child.last = after(&child.last).unwrap(),
            Self::Shifted => {
                child.first = after(&child.first).unwrap();
                child.last = after(&child.last).unwrap();
            }
            Self::Swapped => {
                let (left, right) = (child.clone(), children[CHILD + 1].clone());
                let under = |page: &Ref, range: &Ref| Ref {
                    first: range.first.clone(),
                    last: range.last.clone(),
                    ..page.clone()
                };
                children[CHILD] = under(&right, &left);
                children[CHILD + 1] = under(&left, &right);
            }
            Self::Miscounted => child.count += 1,
            Self::Omitted => {
                children.remove(CHILD);
            }
        }
    }

    /// The stored keys that a lookup then calls absent.
    fn hides(self, keys: &[String]) -> &[String] {
        match self {
            Self::Narrow => &keys[keys.len() - 1..],
            Self::Shifted => &keys[..1],
            Self::Omitted => keys,
            Self::Wide | Self::Swapped | Self::Miscounted => &[],
        }
    }
}

/// A catalog of `rows` keys whose root has at least three children. Its last commit
/// is the only revision in HEAD and changed one key below the first child.
async fn catalog(rows: usize) -> (Arc<Backend>, ScopedStorage, Authority, Vec<String>) {
    let (backend, storage, authority) = open().await;
    let keys: Vec<_> = (0..rows).map(|number| format!("kv/{number:04}")).collect();
    let mut txn = authority.begin_points().await.unwrap();
    for (at, command) in keys.chunks(16).enumerate() {
        if at > 0 {
            txn.next_command().unwrap();
        }
        for key in command {
            txn.put(key, b"stored".to_vec()).await.unwrap();
        }
    }
    txn.publish().await.unwrap();
    authority.pack().await.unwrap();
    put(&authority, &keys[0], "changed").await;
    (backend, storage, authority, keys)
}

/// The children of a page that is staged by `txn` or published.
async fn children_of(txn: &mut PointTxn, page: &Ref) -> Vec<Ref> {
    let authority = txn.authority.clone();
    let node = authority.page(page, &mut txn.session).await.unwrap();
    let children = children(&node).to_vec();
    assert!(children.len() > CHILD + 1);
    children
}

fn below(child: &Ref, keys: &[String]) -> Vec<String> {
    let range = child.first.clone()..=child.last.clone();
    let keys = keys.iter().filter(|key| range.contains(*key));
    keys.cloned().collect()
}

/// Replaces the staged catalog root by one that describes `children`.
fn stage_root(txn: &mut PointTxn, children: Vec<Ref>) {
    let (page, bytes) = forge(txn.authority.scope(), children, txn.revision).unwrap();
    txn.session.pending.insert(page.digest.clone(), bytes);
    txn.trees[CATALOG] = page;
}

/// Trees of two and of three levels: the wrong child is a leaf or a branch.
const SIZES: [(usize, u8); 2] = [(48, 1), (300, 2)];

#[tokio::test]
async fn a_lookup_refuses_a_wrong_range_but_cannot_see_a_key_that_it_hides() {
    for (rows, level) in SIZES {
        let (_, storage, authority, keys) = catalog(rows).await;
        let good = authority.pin().await.unwrap().head;
        let root = good.metadata.current.catalog.clone();
        assert_eq!(root.level, level);
        let mut txn = authority.begin_points().await.unwrap();
        let children = children_of(&mut txn, &root).await;
        let inside = below(&children[CHILD], &keys);
        for fault in FAULTS {
            let mut wrong = children.clone();
            fault.apply(&mut wrong, &inside);
            let (page, bytes) = forge(authority.scope(), wrong, root.revision).unwrap();
            let mut head = good.clone();
            let mut pages = head.pages().clone();
            pages.insert(page.digest.clone(), bytes);
            head.set_pages(pages);
            head.metadata.current.catalog = page;
            *head.metadata.recent.last_mut().unwrap() = head.metadata.current.clone();
            replace_head(&storage, head.encode().unwrap().to_vec()).await;

            let cold = authority.cold();
            let token = cold.token(head.metadata.current);
            let hidden = fault.hides(&inside);
            for key in &inside {
                let found = cold.get_at(&token, key).await;
                if hidden.contains(key) {
                    assert!(matches!(found, Ok((None, _))), "{fault:?} hides {key}");
                } else {
                    let refused = matches!(found, Err(Error::Invalid(_)));
                    assert!(refused, "{fault:?} is refused at {key}");
                }
            }
            // A new object could now take the name, so this must never be published.
            if let Some(key) = hidden.first() {
                let mut txn = cold.begin_points().await.unwrap();
                txn.assert_absent(key).await.unwrap();
            }
            // The added end of a wide range is refused and not taken for absent.
            if fault == Fault::Wide {
                let beyond = after(inside.last().unwrap()).unwrap();
                let found = cold.get_at(&token, &beyond).await;
                assert!(matches!(found, Err(Error::Invalid(_))));
            }
            // A scan reads every child, so only a child that is not listed escapes it.
            let scan = cold.scan_at(&token, "kv/", &children[CHILD + 1].first, 128);
            let scan = scan.await;
            if fault == Fault::Omitted {
                assert!(scan.unwrap().complete);
            } else {
                assert!(matches!(scan, Err(Error::Invalid(_))), "{fault:?}");
            }
            // Other children are still found.
            for key in [&keys[0], &keys[rows - 1]] {
                assert!(cold.get_at(&token, key).await.unwrap().0.is_some());
            }
        }
    }
}

#[tokio::test]
async fn a_wrong_range_of_a_page_of_this_revision_is_refused_before_any_write() {
    for (rows, level) in SIZES {
        let (backend, _, authority, keys) = catalog(rows).await;
        let before = authority.pin().await.unwrap().head;
        assert_eq!(before.metadata.current.catalog.level, level);
        for fault in FAULTS {
            if fault == Fault::Omitted {
                continue;
            }
            let mut txn = authority.begin_points().await.unwrap();
            let root = txn.trees[CATALOG].clone();
            let children = children_of(&mut txn, &root).await;
            // This revision writes the wrong child and the one after it.
            for child in &children[CHILD..CHILD + 2] {
                txn.put(&child.first, b"new".to_vec()).await.unwrap();
            }
            let root = txn.trees[CATALOG].clone();
            let mut children = children_of(&mut txn, &root).await;
            assert_eq!(children[CHILD].revision, txn.revision);
            let inside = below(&children[CHILD], &keys);
            fault.apply(&mut children, &inside);
            stage_root(&mut txn, children);
            let refused = matches!(txn.next_command(), Err(Error::Invalid(_)));
            assert!(refused, "{fault:?} is refused in a closed command");
            backend.counts.reset();
            let result = txn.publish().await;
            assert!(matches!(result, Err(Error::Invalid(_))), "{fault:?}");
            assert_eq!(backend.counts.snapshot()[4], 0, "nothing was written");
        }
        assert_eq!(authority.pin().await.unwrap().head, before);
    }
}

#[tokio::test]
async fn children_that_overlap_or_are_out_of_order_are_never_encoded() {
    let (_, _, authority, _) = catalog(48).await;
    let mut txn = authority.begin_points().await.unwrap();
    let root = txn.trees[CATALOG].clone();
    let good = children_of(&mut txn, &root).await;
    let refused = |spoil: &dyn Fn(&mut Vec<Ref>)| {
        let mut children = good.clone();
        spoil(&mut children);
        matches!(
            forge(authority.scope(), children, root.revision),
            Err(Error::Invalid(_))
        )
    };
    assert!(!refused(&|_| {}));
    assert!(refused(&|all| all[1].last = all[2].first.clone()));
    assert!(refused(&|all| all[1].first = all[0].last.clone()));
    assert!(refused(&|all| all[1].last = before(&all[1].first).unwrap()));
    assert!(refused(&|all| all.swap(1, 2)));
    assert!(refused(&|all| all[1].revision = root.revision + 1));
    assert!(refused(&Vec::clear));
}

/// Publishes a root made of `children`, and fails with what a reader then gets for a
/// stored `key`.
async fn must_be_refused(mut txn: PointTxn, children: Vec<Ref>, key: &str) {
    let authority = txn.authority.clone();
    stage_root(&mut txn, children);
    if let Ok((token, _)) = txn.publish().await {
        let found = authority.cold().get_at(&token, key).await;
        let found = found.map(|(value, _)| value);
        panic!("published, and the stored key {key} then reads as {found:?}");
    }
}

/// Publication compares only pages of its own revision with their parent. Here the
/// wrong range belongs to an older page that the new root takes over.
#[tokio::test]
#[ignore = "open gap: publication does not check references to older pages"]
async fn a_wrong_range_of_an_older_page_is_refused() {
    let (_, _, authority, keys) = catalog(48).await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put(&keys[0], b"new".to_vec()).await.unwrap();
    let root = txn.trees[CATALOG].clone();
    let mut children = children_of(&mut txn, &root).await;
    assert!(children[CHILD].revision < txn.revision);
    let inside = below(&children[CHILD], &keys);
    Fault::Narrow.apply(&mut children, &inside);
    must_be_refused(txn, children, inside.last().unwrap()).await;
}

/// The count of a parent is the sum over the children it lists, so it agrees.
#[tokio::test]
#[ignore = "open gap: publication does not compare the count with the changes"]
async fn a_child_that_was_left_out_is_refused() {
    let (_, _, authority, keys) = catalog(48).await;
    let mut txn = authority.begin_points().await.unwrap();
    txn.put(&keys[0], b"new".to_vec()).await.unwrap();
    let root = txn.trees[CATALOG].clone();
    let mut children = children_of(&mut txn, &root).await;
    let inside = below(&children[CHILD], &keys);
    Fault::Omitted.apply(&mut children, &inside);
    must_be_refused(txn, children, &inside[0]).await;
}

/// Publication checks a digest once. A second reference to it with another range is
/// passed over, also when this revision wrote the page.
#[tokio::test]
#[ignore = "open gap: publication checks only one reference to each digest"]
async fn a_second_reference_to_one_page_with_another_range_is_refused() {
    let (_, _, authority, keys) = catalog(48).await;
    let mut txn = authority.begin_points().await.unwrap();
    let root = txn.trees[CATALOG].clone();
    let children = children_of(&mut txn, &root).await;
    let (hidden, next) = (children[CHILD].clone(), children[CHILD + 1].clone());
    txn.put(&next.first, b"new".to_vec()).await.unwrap();
    let root = txn.trees[CATALOG].clone();
    let mut children = children_of(&mut txn, &root).await;
    let inside = below(&hidden, &keys);
    children[CHILD] = Ref {
        first: hidden.first,
        last: inside[inside.len() - 2].clone(),
        ..children[CHILD + 1].clone()
    };
    must_be_refused(txn, children, inside.last().unwrap()).await;
}
