//! Pacing that can only get slower. The original's limits are floors here, by construction: [`Pace`] has no way to
//! be built shorter than [`Pace::FLOOR`] outside a test build, and both it and [`PlatformLimiter`] only offer
//! `slower` methods. A refactor can't loosen them by accident; it has to edit this file.

use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

/// Shopify's platform-wide budget (ratelimit.py): requests a second, and at once.
pub const SHOPIFY_RPS: f64 = 1.5;
pub const SHOPIFY_CONCURRENCY: usize = 8;
/// Squarespace's (no adapter here yet; kept so a new one starts at the original's pace).
pub const SQUARESPACE_RPS: f64 = 2.0;

/// The spacing between two requests to one host: at least `PoliteClient`'s `min_interval` of 1 s.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub struct Pace(Duration);

impl Pace {
    pub const FLOOR: Duration = Duration::from_secs(1);

    /// A pace of `interval`, or the floor when that is shorter.
    pub fn new(interval: Duration) -> Self {
        Pace(interval.max(Self::FLOOR))
    }

    /// The slower of this pace and `interval`.
    pub fn slower(self, interval: Duration) -> Self {
        Pace(self.0.max(interval))
    }

    pub fn interval(self) -> Duration {
        self.0
    }

    /// Tests run the mock server without the floor; a release build has no such constructor.
    #[cfg(test)]
    pub(crate) fn unchecked(interval: Duration) -> Self {
        Pace(interval)
    }
}

impl Default for Pace {
    fn default() -> Self {
        Pace(Self::FLOOR)
    }
}

#[derive(Debug, thiserror::Error)]
#[error("the {0} limiter stopped: a store on it challenged us, so no store on it is asked again this run")]
pub struct Halted(pub &'static str);

#[derive(Debug)]
struct State {
    next: Instant,
    in_flight: usize,
    halted: bool,
}

/// One request budget for every store on a platform that limits by client IP: requests are spaced by
/// `1 / rps` across all its stores, at most `concurrency` at once. A challenge from any store halts the platform
/// for the rest of the run (the original pauses it for 14 minutes and halves its pace; stopping is the stricter
/// reading of "a challenge is a refusal").
#[derive(Debug)]
pub struct PlatformLimiter {
    name: &'static str,
    interval: Mutex<Duration>,
    concurrency: usize,
    state: Mutex<State>,
    freed: Condvar,
}

/// A request slot; dropping it frees the slot.
pub struct Slot<'a>(&'a PlatformLimiter);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        let mut s = self.0.state.lock().expect("limiter lock");
        s.in_flight -= 1;
        self.0.freed.notify_one();
    }
}

impl PlatformLimiter {
    pub fn shopify() -> Self {
        Self::build("shopify", SHOPIFY_RPS, SHOPIFY_CONCURRENCY)
    }

    pub fn squarespace() -> Self {
        Self::build("squarespace", SQUARESPACE_RPS, SHOPIFY_CONCURRENCY)
    }

    fn build(name: &'static str, rps: f64, concurrency: usize) -> Self {
        PlatformLimiter {
            name,
            interval: Mutex::new(Duration::from_secs_f64(1.0 / rps)),
            concurrency,
            state: Mutex::new(State { next: Instant::now(), in_flight: 0, halted: false }),
            freed: Condvar::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn for_tests() -> Self {
        Self::build("test", 1000.0, SHOPIFY_CONCURRENCY)
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn interval(&self) -> Duration {
        *self.interval.lock().expect("limiter lock")
    }

    /// Slow the whole platform to `rps` requests a second, when that is slower than now; never faster.
    pub fn slower(&self, rps: f64) {
        let mut i = self.interval.lock().expect("limiter lock");
        if rps > 0.0 {
            *i = (*i).max(Duration::from_secs_f64(1.0 / rps));
        }
    }

    pub fn halt(&self) {
        self.state.lock().expect("limiter lock").halted = true;
    }

    /// Wait for a slot and the platform's next turn.
    pub fn acquire(&self) -> Result<Slot<'_>, Halted> {
        let interval = self.interval();
        let mut s = self.state.lock().expect("limiter lock");
        while s.in_flight >= self.concurrency && !s.halted {
            s = self.freed.wait(s).expect("limiter lock");
        }
        if s.halted {
            return Err(Halted(self.name));
        }
        let now = Instant::now();
        let due = s.next.max(now);
        s.next = due + interval;
        s.in_flight += 1;
        drop(s);
        if due > now {
            std::thread::sleep(due - now);
        }
        Ok(Slot(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pace_never_below_floor_and_only_slows() {
        assert_eq!(Pace::new(Duration::from_millis(10)).interval(), Pace::FLOOR);
        let p = Pace::new(Duration::from_secs(5));
        assert_eq!(p.slower(Duration::from_secs(2)).interval(), Duration::from_secs(5));
        assert_eq!(p.slower(Duration::from_secs(9)).interval(), Duration::from_secs(9));
    }

    #[test]
    fn limiter_spaces_and_halts() {
        let l = PlatformLimiter::shopify();
        l.slower(10.0); // faster than 1.5/s: ignored
        assert_eq!(l.interval(), Duration::from_secs_f64(1.0 / SHOPIFY_RPS));
        let t = Instant::now();
        drop(l.acquire().unwrap());
        drop(l.acquire().unwrap());
        assert!(t.elapsed() >= Duration::from_secs_f64(1.0 / SHOPIFY_RPS) - Duration::from_millis(5));
        l.halt();
        assert!(l.acquire().is_err());
    }
}
