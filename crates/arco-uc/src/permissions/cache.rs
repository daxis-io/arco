//! FIFO budget for indexed permission projections. The owning source keeps
//! its ledger witness separately. Evicting a projection never evicts proof.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, RwLock, Weak};

type Slot<T> = RwLock<Option<Arc<T>>>;

struct Entry<T> {
    tenant: Box<str>,
    slot: Weak<Slot<T>>,
}

/// The source owns its slot. A request may finish using an already acquired
/// projection after eviction.
pub(super) struct Cached<T>(Option<Arc<Slot<T>>>);

impl<T> Cached<T> {
    /// A hit never takes the registry lock or changes the eviction order.
    pub(super) fn get(&self) -> Option<Arc<T>> {
        self.0.as_ref()?.try_read().ok()?.clone()
    }
}

/// Shared across sources. The registry cannot keep a projection alive.
pub(super) struct Budget<T> {
    per_tenant: usize,
    total: usize,
    entries: Mutex<VecDeque<Entry<T>>>,
}

impl<T> Budget<T> {
    pub(super) const fn new(per_tenant: usize, total: usize) -> Self {
        Self {
            per_tenant,
            total,
            entries: Mutex::new(VecDeque::new()),
        }
    }

    /// Prefer the oldest slot for this tenant if it has reached its cap.
    /// Otherwise a full registry evicts its oldest slot across all tenants.
    fn victim(&self, entries: &VecDeque<Entry<T>>, tenant: &str) -> Option<usize> {
        let mut oldest = None;
        let mut count = 0;
        for (i, entry) in entries.iter().enumerate() {
            if entry.tenant.as_ref() == tenant {
                oldest.get_or_insert(i);
                count += 1;
                if count == self.per_tenant {
                    return oldest;
                }
            }
        }
        (entries.len() >= self.total).then_some(0)
    }

    /// Only insertion takes this short, synchronous registry lock. A concurrent
    /// admission must not turn a successful fill into an immediate second miss.
    /// Never hold it during proof, compilation or projection destruction.
    pub(super) fn insert(&self, tenant: &str, value: T) -> Cached<T> {
        if self.per_tenant == 0 || self.total == 0 {
            return Cached(None);
        }
        let slot = Arc::new(RwLock::new(Some(Arc::new(value))));
        let entry = Entry {
            tenant: tenant.into(),
            slot: Arc::downgrade(&slot),
        };
        let Ok(mut entries) = self.entries.lock() else {
            return Cached(None);
        };
        entries.retain(|old| old.slot.strong_count() != 0);
        let index = self.victim(&entries, tenant);
        let victim = index.and_then(|i| entries.get(i)?.slot.upgrade());
        let evicted = if let Some(old) = &victim {
            let Ok(mut content) = old.write() else {
                drop(entries);
                return Cached(None);
            };
            content.take()
        } else {
            None
        };
        if let Some(i) = index {
            entries.remove(i);
        }
        entries.push_back(entry);
        drop(entries);
        drop(evicted);
        Cached(Some(slot))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_fifo_takes_priority_over_global_fifo_even_after_a_hit() {
        let budget = Budget::new(2, 3);
        let other = budget.insert("other", 1);
        let first = budget.insert("tenant", 2);
        let second = budget.insert("tenant", 3);
        let pinned = first.get().unwrap();
        let third = budget.insert("tenant", 4);
        assert!(first.get().is_none());
        assert_eq!(*pinned, 2);
        assert_eq!(other.get().as_deref(), Some(&1));
        let next = budget.insert("new", 5);
        assert!(other.get().is_none());
        assert_eq!(second.get().as_deref(), Some(&3));
        assert_eq!(third.get().as_deref(), Some(&4));
        assert_eq!(next.get().as_deref(), Some(&5));
    }

    #[test]
    fn many_tenants_cannot_grow_the_registry_or_cached_projection_count() {
        let budget = Budget::new(2, 7);
        let slots: Vec<_> = (0..1_000)
            .map(|i| budget.insert(&format!("tenant-{i}"), i))
            .collect();
        assert_eq!(budget.entries.lock().unwrap().len(), 7);
        let resident: Vec<_> = slots.iter().filter_map(Cached::get).map(|v| *v).collect();
        assert_eq!(resident, (993..1_000).collect::<Vec<_>>());
    }

    #[test]
    fn dropping_a_source_releases_its_projection_and_reclaims_capacity() {
        let budget = Budget::new(1, 2);
        let oldest = budget.insert("a", 1);
        let dropped = {
            let short_lived = budget.insert("b", 2);
            Arc::downgrade(&short_lived.get().unwrap())
        };
        assert!(dropped.upgrade().is_none());
        let next = budget.insert("c", 3);
        assert_eq!(oldest.get().as_deref(), Some(&1));
        assert_eq!(next.get().as_deref(), Some(&3));
    }

    #[test]
    fn eviction_releases_the_registry_before_destroying_a_projection() {
        struct Probe;
        static BUDGET: Budget<Probe> = Budget::new(1, 1);
        impl Drop for Probe {
            fn drop(&mut self) {
                assert!(BUDGET.entries.try_lock().is_ok());
            }
        }
        let first = BUDGET.insert("a", Probe);
        let next = BUDGET.insert("b", Probe);
        assert!(first.get().is_none());
        assert!(next.get().is_some());
    }

    #[test]
    fn registry_contention_never_blocks_hits_or_overcommits() {
        let budget = Budget::new(1, 1);
        let first = budget.insert("a", 1);
        let registry = budget.entries.lock().unwrap();
        assert_eq!(first.get().as_deref(), Some(&1));
        drop(registry);
        let next = budget.insert("b", 2);
        assert_eq!(next.get().as_deref(), Some(&2));
        assert!(first.get().is_none());
        assert!(Budget::new(0, 1).insert("a", 1).get().is_none());
        assert!(Budget::new(1, 0).insert("a", 1).get().is_none());
    }
}
