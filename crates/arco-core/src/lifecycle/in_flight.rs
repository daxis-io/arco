//! Named in-flight request counters, reported by the deadline watchdog.
//!
//! With the `tower` feature an [`InFlight`] counter is also a tower layer, so
//! it can wrap an `axum` router (`router.layer(counter)`) or a `tonic`
//! server (`Server::builder().layer(counter)`).

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// A named count of requests currently being served.
#[derive(Clone, Debug)]
pub struct InFlight {
    name: &'static str,
    count: Arc<AtomicUsize>,
}

impl InFlight {
    pub(super) fn new(name: &'static str) -> Self {
        Self {
            name,
            count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// The counter's name, as logged by the deadline watchdog.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// Requests currently in flight.
    #[must_use]
    pub fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    /// Counts one request until the returned guard drops.
    #[must_use]
    pub fn enter(&self) -> InFlightGuard {
        self.count.fetch_add(1, Ordering::AcqRel);
        InFlightGuard {
            count: Arc::clone(&self.count),
        }
    }
}

/// Keeps one request counted while alive.
#[derive(Debug)]
pub struct InFlightGuard {
    count: Arc<AtomicUsize>,
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.count.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(feature = "tower")]
mod layer {
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    use tower_service::Service;

    use super::InFlight;

    impl<S> tower_layer::Layer<S> for InFlight {
        type Service = InFlightService<S>;

        fn layer(&self, inner: S) -> Self::Service {
            InFlightService {
                inner,
                counter: self.clone(),
            }
        }
    }

    /// A service that counts each call in its [`InFlight`] counter until
    /// the response future completes or is dropped.
    #[derive(Clone, Debug)]
    pub struct InFlightService<S> {
        inner: S,
        counter: InFlight,
    }

    impl<S, R> Service<R> for InFlightService<S>
    where
        S: Service<R>,
        S::Future: Send + 'static,
    {
        type Response = S::Response;
        type Error = S::Error;
        type Future =
            Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send + 'static>>;

        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.inner.poll_ready(cx)
        }

        fn call(&mut self, request: R) -> Self::Future {
            let guard = self.counter.enter();
            let response = self.inner.call(request);
            Box::pin(async move {
                let _guard = guard;
                response.await
            })
        }
    }
}

#[cfg(feature = "tower")]
pub use layer::InFlightService;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guards_count_requests_until_dropped() {
        let counter = InFlight::new("http");
        assert_eq!(counter.name(), "http");
        let shared = counter.clone();
        let first = counter.enter();
        let second = shared.enter();
        assert_eq!(counter.count(), 2);
        assert_eq!(shared.count(), 2);
        drop(first);
        assert_eq!(counter.count(), 1);
        drop(second);
        assert_eq!(counter.count(), 0);
    }

    #[cfg(feature = "tower")]
    #[tokio::test]
    async fn layer_counts_a_call_until_its_future_completes() {
        use std::convert::Infallible;
        use std::future::Future;
        use std::pin::Pin;
        use std::task::{Context, Poll};

        use tower_layer::Layer as _;
        use tower_service::Service;

        #[derive(Clone)]
        struct Gate(Arc<tokio::sync::Notify>);
        impl Service<()> for Gate {
            type Response = ();
            type Error = Infallible;
            type Future = Pin<Box<dyn Future<Output = Result<(), Infallible>> + Send>>;
            fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
                Poll::Ready(Ok(()))
            }
            fn call(&mut self, (): ()) -> Self::Future {
                let gate = Arc::clone(&self.0);
                Box::pin(async move {
                    gate.notified().await;
                    Ok(())
                })
            }
        }

        let counter = InFlight::new("grpc");
        let gate = Arc::new(tokio::sync::Notify::new());
        let mut service = counter.layer(Gate(Arc::clone(&gate)));
        let call = tokio::spawn(service.call(()));
        tokio::task::yield_now().await;
        assert_eq!(counter.count(), 1);
        gate.notify_one();
        call.await.unwrap().unwrap();
        assert_eq!(counter.count(), 0);

        let dropped = service.call(());
        assert_eq!(counter.count(), 1);
        drop(dropped);
        assert_eq!(counter.count(), 0);
    }
}
