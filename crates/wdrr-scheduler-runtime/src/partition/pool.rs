//! Bounded supervision of caller-configured partition worker lanes.

use std::{future::Future, pin::Pin, task::Poll};

use tokio::sync::{Mutex, watch};

use crate::{PartitionRunError, PartitionRunner, PartitionWakeHints};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartitionPoolError {
    Empty,
    DuplicateWorker,
    Lane {
        index: usize,
        error: PartitionRunError,
    },
}

impl std::fmt::Display for PartitionPoolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for PartitionPoolError {}

/// A fixed collection of ready worker lanes. No detached tasks or job buffer
/// are created. Lanes for the same partition should share a coordinator owner;
/// distinct owners retain normal durable coordinator contention semantics.
/// Dispatch steps for the same partition share a local mutex, preventing
/// overlapping preparation/claim steps from repeatedly contending on their
/// partition row. Workers execute outside that mutex; different partitions
/// have independent mutexes. PostgreSQL remains authoritative across pools.
///
/// Unavailable worker writes pause only their lane. Shutdown and other lane errors stop new claims, then drain all lanes. Dropping
/// `run` instead cancels local futures and leaves durable leases to recovery.
/// Application adapters must bound database calls for shutdown to finish.
pub struct PartitionPool<'a> {
    lanes: Vec<PartitionRunner<'a>>,
    dispatch_locks: Vec<Mutex<()>>,
    lane_locks: Vec<usize>,
}

impl<'a> PartitionPool<'a> {
    pub fn new(lanes: Vec<PartitionRunner<'a>>) -> Result<Self, PartitionPoolError> {
        if lanes.is_empty() {
            return Err(PartitionPoolError::Empty);
        }
        for (index, lane) in lanes.iter().enumerate() {
            if lanes[..index]
                .iter()
                .any(|previous| previous.worker_id == lane.worker_id)
            {
                return Err(PartitionPoolError::DuplicateWorker);
            }
        }
        let mut dispatch_locks = Vec::new();
        let mut lane_locks = Vec::new();
        for (index, lane) in lanes.iter().enumerate() {
            let lock_index = lanes[..index]
                .iter()
                .position(|previous| previous.dispatch.partition == lane.dispatch.partition)
                .map(|previous| lane_locks[previous])
                .unwrap_or_else(|| {
                    dispatch_locks.push(Mutex::new(()));
                    dispatch_locks.len() - 1
                });
            lane_locks.push(lock_index);
        }
        Ok(Self {
            lanes,
            dispatch_locks,
            lane_locks,
        })
    }

    pub async fn run(&self, stop: &mut watch::Receiver<bool>) -> Result<(), PartitionPoolError> {
        self.run_with_options(stop, None).await
    }

    /// Share bounded advice across lanes; every lane keeps its own polling cap.
    /// Validate all lanes before any work begins. Reads occur outside dispatch locks.
    pub async fn run_with_wake_hints(
        &self,
        stop: &mut watch::Receiver<bool>,
        hints: &PartitionWakeHints<'_>,
    ) -> Result<(), PartitionPoolError> {
        self.run_with_options(stop, Some(hints)).await
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(target = "wdrr_scheduler_runtime::partition_pool", name = "wdrr.pool.run", skip_all, fields(lanes = self.lanes.len()))
    )]
    async fn run_with_options(
        &self,
        stop: &mut watch::Receiver<bool>,
        hints: Option<&PartitionWakeHints<'_>>,
    ) -> Result<(), PartitionPoolError> {
        for (index, lane) in self.lanes.iter().enumerate() {
            lane.validate_options(hints)
                .map_err(|error| PartitionPoolError::Lane { index, error })?;
        }
        let (shutdown, _) = watch::channel(false);
        let lanes = self.lanes.iter().enumerate().map(|(index, lane)| {
            let mut receiver = shutdown.subscribe();
            let external_stop = stop.clone();
            Box::pin(async move {
                lane.run_with_options(
                    &mut receiver,
                    Some(&external_stop),
                    Some(&self.dispatch_locks[self.lane_locks[index]]),
                    hints,
                )
                .await
                .map_err(|error| PartitionPoolError::Lane { index, error })
            }) as LaneFuture<'_>
        });
        supervise(lanes.collect(), shutdown, stop).await
    }
}

type LaneFuture<'a> = Pin<Box<dyn Future<Output = Result<(), PartitionPoolError>> + Send + 'a>>;

async fn supervise(
    lanes: Vec<LaneFuture<'_>>,
    shutdown: watch::Sender<bool>,
    stop: &mut watch::Receiver<bool>,
) -> Result<(), PartitionPoolError> {
    let mut lanes: Vec<_> = lanes.into_iter().map(Some).collect();
    let mut first_error = None;
    let mut stopping = false;
    // Keep a read handle available while select waits on stop.changed().
    let stop_state = stop.clone();
    loop {
        let monitor_stop = !stopping;
        let finished = std::future::poll_fn(|cx| {
            // Poll every live lane once so one busy lane cannot starve siblings.
            let mut finished = Vec::new();
            for (index, lane) in lanes.iter_mut().enumerate() {
                // A preceding lane can release its dispatch mutex in the
                // same poll that requests shutdown. Notify the waiter first.
                if !stopping && (*stop_state.borrow() || stop_state.has_changed().is_err()) {
                    stopping = true;
                    shutdown.send_replace(true);
                }
                if let Some(future) = lane
                    && let Poll::Ready(result) = future.as_mut().poll(cx)
                {
                    *lane = None;
                    // Notify before polling siblings: they must not begin
                    // another dispatch after an observed lane failure.
                    if result.is_err() {
                        shutdown.send_replace(true);
                    }
                    finished.push((index, result));
                }
            }
            if finished.is_empty() {
                Poll::Pending
            } else {
                Poll::Ready(finished)
            }
        });
        tokio::select! {
            results = finished => {
                for (_, result) in results {
                    if let Err(error) = result {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                        stopping = true;
                    }
                }
                if lanes.iter().all(Option::is_none) {
                    return first_error.map_or(Ok(()), Err);
                }
            }
            changed = stop.changed(), if monitor_stop => {
                if changed.is_err() || *stop.borrow() {
                    stopping = true;
                    shutdown.send_replace(true);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::oneshot;

    #[test]
    fn empty_pool_is_refused() {
        assert!(matches!(
            PartitionPool::new(vec![]),
            Err(PartitionPoolError::Empty)
        ));
    }

    #[tokio::test]
    async fn error_stops_siblings_and_waits_for_their_drain() {
        let (shutdown, _) = watch::channel(false);
        let mut sibling_stop = shutdown.subscribe();
        let (draining, drained) = oneshot::channel();
        let (release, released) = oneshot::channel();
        let (_stop_tx, mut stop) = watch::channel(false);
        let expected = PartitionPoolError::Lane {
            index: 0,
            error: PartitionRunError::InvalidTiming,
        };
        let error = expected.clone();
        let lanes: Vec<LaneFuture<'_>> = vec![
            Box::pin(async move { Err(error) }),
            Box::pin(async move {
                assert!(*sibling_stop.borrow_and_update());
                draining.send(()).unwrap();
                released.await.unwrap();
                Ok(())
            }),
        ];
        let supervisor = supervise(lanes, shutdown, &mut stop);
        tokio::pin!(supervisor);
        tokio::select! {
            result = &mut supervisor => panic!("returned before drain: {result:?}"),
            _ = drained => {},
        }
        release.send(()).unwrap();
        assert_eq!(supervisor.await, Err(expected));
    }

    #[tokio::test]
    async fn requested_shutdown_drains_and_reports_a_late_lane_error() {
        let (shutdown, _) = watch::channel(false);
        let mut receiver = shutdown.subscribe();
        let (entered, entry) = oneshot::channel();
        let (stop_tx, mut stop) = watch::channel(false);
        let expected = PartitionPoolError::Lane {
            index: 0,
            error: PartitionRunError::InvalidTiming,
        };
        let error = expected.clone();
        let lanes: Vec<LaneFuture<'_>> = vec![Box::pin(async move {
            entered.send(()).unwrap();
            receiver.changed().await.unwrap();
            assert!(*receiver.borrow());
            Err(error)
        })];
        let supervisor = supervise(lanes, shutdown, &mut stop);
        tokio::pin!(supervisor);
        tokio::select! {
            result = &mut supervisor => panic!("returned before stop: {result:?}"),
            _ = entry => {},
        }
        stop_tx.send(true).unwrap();
        assert_eq!(supervisor.await, Err(expected));
    }

    #[tokio::test]
    async fn closed_stop_channel_stops_every_lane_before_polling_work() {
        let (shutdown, _) = watch::channel(false);
        let (stop_tx, mut stop) = watch::channel(false);
        drop(stop_tx);
        let lanes = (0..3)
            .map(|_| {
                let receiver = shutdown.subscribe();
                Box::pin(async move {
                    assert!(*receiver.borrow());
                    Ok(())
                }) as LaneFuture<'_>
            })
            .collect();
        assert_eq!(supervise(lanes, shutdown, &mut stop).await, Ok(()));
    }
}
