//! Retry helpers shared by every connection of the bridge.
//!
//! Every external dependency (MQTT broker, Home Assistant, the Onecta REST API,
//! WebSocket and IdP) can be down at startup or disappear at any time. All of
//! them reconnect with [`Backoff`]: exponential growth up to a cap, with jitter
//! so several loops do not hammer a service that just came back in lockstep.

use std::future::Future;
use std::time::Duration;

use rand::Rng;

/// Exponential backoff with +-20 % jitter.
#[derive(Debug, Clone)]
pub struct Backoff {
    initial: Duration,
    max: Duration,
    current: Duration,
}

impl Backoff {
    pub fn new(initial: Duration, max: Duration) -> Self {
        Self {
            initial,
            max,
            current: initial,
        }
    }

    /// The delay to wait now; the following one doubles (up to the cap).
    pub fn next_delay(&mut self) -> Duration {
        let base = self.current;
        self.current = (self.current * 2).min(self.max);
        let jitter = rand::thread_rng().gen_range(0.8..1.2);
        base.mul_f64(jitter).min(self.max)
    }

    /// Back to the initial delay, after a success.
    pub fn reset(&mut self) {
        self.current = self.initial;
    }
}

/// Run `f` with a deadline; a timeout becomes an error naming `what`.
pub async fn with_timeout<T, F>(limit: Duration, what: &str, f: F) -> anyhow::Result<T>
where
    F: Future<Output = anyhow::Result<T>>,
{
    match tokio::time::timeout(limit, f).await {
        Ok(r) => r,
        Err(_) => anyhow::bail!("{what} timed out after {}s", limit.as_secs()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grows_to_cap_and_resets() {
        let mut b = Backoff::new(Duration::from_secs(1), Duration::from_secs(8));
        let d: Vec<f64> = (0..6).map(|_| b.next_delay().as_secs_f64()).collect();
        assert!((0.8..=1.2).contains(&d[0]));
        assert!((1.6..=2.4).contains(&d[1]));
        assert!((3.2..=4.8).contains(&d[2]));
        assert!(d[3..].iter().all(|x| (6.4..=8.0).contains(x)));
        b.reset();
        assert!(b.next_delay() <= Duration::from_secs_f64(1.2));
    }
}
