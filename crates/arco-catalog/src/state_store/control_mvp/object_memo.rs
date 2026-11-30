//! Request-scoped memo of authenticated, content-addressed authority-8 objects.
//!
//! Directory pages, external fence keys and physical descriptors are named by the
//! digest of their bytes, so every read of one path returns the same bytes or fails.
//! Inside [`scope`], the first authenticated read of such an object keeps its bytes for
//! the rest of the request, and later reads take them from here instead of fetching
//! the object again. Callers still run every length, digest and budget check on a hit;
//! only the storage read is skipped. Without an open scope, or once it is closed,
//! nothing is memoized.

use bytes::Bytes;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

/// Most bytes one request retains: one directory walk's page probe limit.
pub(super) const MEMO_BYTES: usize = 4 * 1024 * 1024;

tokio::task_local! {
    static OBJECTS: Arc<ObjectMemo>;
}

/// Authenticated object bytes one request has read, keyed by object path.
#[derive(Debug, Default)]
pub(super) struct ObjectMemo {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    closed: bool,
    bytes: usize,
    objects: BTreeMap<String, Bytes>,
}

/// Runs `request` with `memo` open; the request is boxed so the scope stays small.
pub(super) fn scope<F: Future>(
    memo: &Arc<ObjectMemo>,
    request: F,
) -> impl Future<Output = F::Output> + use<F> {
    OBJECTS.scope(Arc::clone(memo), Box::pin(request))
}

/// Returns bytes an earlier read in this request authenticated at `path`.
pub(super) fn get(path: &str) -> Option<Bytes> {
    OBJECTS
        .try_with(|memo| {
            let state = memo.state.lock().unwrap_or_else(PoisonError::into_inner);
            if state.closed {
                return None;
            }
            state.objects.get(path).cloned()
        })
        .ok()
        .flatten()
}

/// Keeps authenticated `bytes` for the rest of the request, while they fit.
pub(super) fn retain(path: &str, bytes: &Bytes) {
    let _ = OBJECTS.try_with(|memo| {
        let mut state = memo.state.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(total) = state.bytes.checked_add(bytes.len()) else {
            return;
        };
        if state.closed || total > MEMO_BYTES || state.objects.contains_key(path) {
            return;
        }
        state.bytes = total;
        state.objects.insert(path.to_owned(), bytes.clone());
    });
}

/// Ends memoization for the rest of the open request and releases its bytes.
pub(super) fn close() {
    let _ = OBJECTS.try_with(|memo| {
        let mut state = memo.state.lock().unwrap_or_else(PoisonError::into_inner);
        state.closed = true;
        state.bytes = 0;
        state.objects.clear();
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn memo_is_request_scoped_bounded_and_closable() {
        let bytes = Bytes::from_static(b"page");
        retain("outside", &bytes);
        assert!(get("outside").is_none());
        let memo = Arc::default();
        scope(&memo, async {
            assert!(get("a").is_none());
            retain("a", &bytes);
            assert_eq!(get("a"), Some(bytes.clone()));
            let large = Bytes::from(vec![0; MEMO_BYTES]);
            retain("large", &large);
            assert!(get("large").is_none());
            close();
            assert!(get("a").is_none());
            retain("b", &bytes);
            assert!(get("b").is_none());
        })
        .await;
        scope(&Arc::default(), async {
            assert!(get("a").is_none());
        })
        .await;
    }
}
