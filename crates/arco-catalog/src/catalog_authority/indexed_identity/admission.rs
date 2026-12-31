//! Share only the binding probes of callers present *before* the first
//! storage request. No result survives for use by the next arrival.
use super::{Authority, IndexedReads, Mutex, PointTxn, Result, closed, pin};
use std::time::Duration;
use tokio::sync::watch;

#[derive(Default)]
pub(super) struct Batch {
    pending: Mutex<Option<(watch::Receiver<()>, usize)>>,
}

enum Member {
    Leader(watch::Sender<()>),
    Follower(watch::Receiver<()>),
}

impl Batch {
    async fn join(&self) -> Result<Member> {
        let leader = {
            let mut slot = self.pending.lock().map_err(|_| closed())?;
            // Cancellation before the first poll resumes leaves a closed
            // channel. Its waiters fail, but the next arrival can start over.
            if let Some((rx, size)) = slot.as_mut()
                && rx.has_changed().is_ok()
            {
                if *size >= 256 {
                    return Err(closed());
                }
                *size += 1;
                return Ok(Member::Follower(rx.clone()));
            }
            let (tx, rx) = watch::channel(());
            *slot = Some((rx, 1));
            tx
        };
        // Give runnable peers a chance to enroll. No timer or background task.
        tokio::task::yield_now().await;
        self.pending.lock().map_err(|_| closed())?.take();
        Ok(Member::Leader(leader))
    }
}

impl Member {
    async fn check(self, checks: impl Future<Output = arco_core::Result<()>>) -> Result<()> {
        match self {
            Self::Leader(tx) => {
                checks.await?;
                // No receiver is normal for an isolated call. On any error
                // or cancellation the channel closes without a notification.
                let _ = tx.send(());
            }
            Self::Follower(mut rx) => {
                tokio::time::timeout(Duration::from_secs(2), rx.changed())
                    .await
                    .map_err(|_| closed())?
                    .map_err(|_| closed())?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(in crate::catalog_authority) enum Admission {
    Read,
    Command,
}

impl Admission {
    /// Only the same tenant gate and the same set of checks may share.
    /// Each participant still witnesses its own catalog HEAD. PUT preflight,
    /// packed revalidation, settlement and disclosure never join these batches.
    pub(in crate::catalog_authority) async fn start(
        self,
        authority: &Authority,
        reads: &IndexedReads,
    ) -> Result<PointTxn> {
        let member = if let Some(gate) = &reads.tenant {
            let batch = match self {
                Self::Read => &gate.read_checks,
                Self::Command => &gate.command_checks,
            };
            Some(batch.join().await?)
        } else {
            None
        };
        let checks = async {
            match self {
                Self::Read => reads.validate().await,
                Self::Command => reads.binding().await,
            }
        };
        let validate = async {
            match member {
                Some(member) => member.check(checks).await,
                None => Ok(checks.await?),
            }
        };
        let (checked, txn) = tokio::join!(validate, pin(authority, Some(reads)));
        checked?;
        txn
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cancelled_batches_close_waiters_and_do_not_poison_the_next_arrival() {
        let batch = Batch::default();
        for cancel_before_io in [true, false] {
            let mut leader = Box::pin(batch.join());
            assert!(futures::poll!(&mut leader).is_pending());
            let follower = batch.join().await.unwrap();
            if cancel_before_io {
                drop(leader);
            } else {
                let mut check = Box::pin(leader.await.unwrap().check(std::future::pending()));
                assert!(futures::poll!(&mut check).is_pending());
                drop(check);
            }
            // A successful later validation must not satisfy a failed waiter.
            batch
                .join()
                .await
                .unwrap()
                .check(async { Ok(()) })
                .await
                .unwrap();
            assert!(follower.check(async { Ok(()) }).await.is_err());
        }
    }

    #[tokio::test]
    async fn one_bounded_batch_never_admits_a_late_arrival() {
        let batch = Batch::default();
        let mut leader = Box::pin(batch.join());
        assert!(futures::poll!(&mut leader).is_pending());
        let mut followers = Vec::new();
        for _ in 1..256 {
            followers.push(batch.join().await.unwrap());
        }
        assert!(batch.join().await.is_err());
        let first = leader.await.unwrap();
        let mut late = Box::pin(batch.join());
        assert!(futures::poll!(&mut late).is_pending());
        first.check(async { Ok(()) }).await.unwrap();
        for follower in followers {
            follower.check(std::future::pending()).await.unwrap();
        }
        assert!(
            late.await
                .unwrap()
                .check(async { Err(arco_core::Error::storage("missing")) })
                .await
                .is_err()
        );
    }
}
