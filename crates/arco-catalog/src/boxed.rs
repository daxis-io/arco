//! Heap futures that do not pass through the stack frame of their caller.

use std::future::Future;
use std::pin::Pin;

/// Builds and boxes a future in a frame that is gone before the first poll.
///
/// `Box::pin(call())` builds the future in the caller, and a debug build keeps room for it there
/// while the caller polls. Use this where a deep chain of large futures would otherwise come
/// close to the 2 MiB stack of a worker thread.
#[inline(never)]
pub fn boxed<F: Future>(build: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(build())
}
