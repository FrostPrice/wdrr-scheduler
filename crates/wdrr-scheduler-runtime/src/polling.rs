use std::{future::poll_fn, pin::pin, task::Poll, time::Duration};
use tokio::{sync::watch, time};

/// Tokio polls the operation before its timer. Check elapsed time before
/// each poll so a delayed wake cannot resume a handler or start another
/// side effect after timeout. Preserve results returned within a single poll.
pub(crate) async fn timeout<T>(
    budget: Duration,
    operation: impl Future<Output = T>,
) -> Result<T, ()> {
    let Some(deadline) = time::Instant::now().checked_add(budget) else {
        // Match Tokio for a budget beyond the monotonic clock's range.
        return Ok(operation.await);
    };
    timeout_at(deadline, operation).await
}

pub(crate) async fn timeout_at<T>(
    deadline: time::Instant,
    operation: impl Future<Output = T>,
) -> Result<T, ()> {
    let mut timed = pin!(time::timeout_at(deadline, operation));
    poll_fn(|cx| {
        if time::Instant::now() >= deadline {
            return Poll::Ready(Err(()));
        }
        timed.as_mut().poll(cx).map_err(|_| ())
    })
    .await
}

/// Return true for shutdown or sender loss. A repeated false value cannot
/// cancel the pending sleep or move its original deadline.
pub(crate) async fn stopped_during(stop: &mut watch::Receiver<bool>, delay: Duration) -> bool {
    tokio::select! {
        _ = time::sleep(delay) => false,
        _ = stop.wait_for(|requested| *requested) => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn false_updates_preserve_the_original_poll_deadline() {
        let (sender, mut stop) = watch::channel(false);
        let start = time::Instant::now();
        let (stopped, ()) =
            tokio::join!(stopped_during(&mut stop, Duration::from_secs(10)), async {
                for _ in 0..3 {
                    time::sleep(Duration::from_secs(2)).await;
                    sender.send(false).unwrap();
                }
            });
        assert!(!stopped);
        assert_eq!(start.elapsed(), Duration::from_secs(10));
        sender.send(true).unwrap();
        assert!(stopped_during(&mut stop, Duration::from_secs(1)).await);
        sender.send(false).unwrap();
        drop(sender);
        assert!(stopped_during(&mut stop, Duration::from_secs(1)).await);
        assert_eq!(start.elapsed(), Duration::from_secs(10));
    }
}
