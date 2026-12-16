use std::time::Duration;
use tokio::{sync::watch, time};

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
