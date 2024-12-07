use std::time::Duration;

pub mod sender;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum QoS1Stage {
    Origin,
    Publish,
    Ack,
}

impl Instant for std::time::Instant {
    fn duration_since(&self, instant: &std::time::Instant) -> std::time::Duration {
        self.duration_since(*instant)
    }
    fn now() -> Self {
        std::time::Instant::now()
    }
}

#[derive(Debug, Clone, Ord, PartialEq, Eq, PartialOrd)]
pub struct ExponentialBackoff {
    dur: core::time::Duration,
}

impl Default for ExponentialBackoff {
    fn default() -> Self {
        Self {
            dur: Duration::from_millis(200),
        }
    }
}

impl RetryStrategy for ExponentialBackoff {
    fn exponential(&self) -> core::time::Duration {
        // A bit awkward because Duration::as_millis -> u128 while from_millis -> u64,
        // but this means that we don't need a numeric::checked_pow()
        let millis = self.dur.as_millis().pow(2).min(u64::MAX as u128);
        Duration::from_millis(millis as u64)
    }

    fn duration(&self) -> core::time::Duration {
        self.dur
    }

    fn set_duration(&mut self, dur: Duration) {
        self.dur = dur;
    }
}

pub trait Instant: Ord {
    fn now() -> Self;
    fn duration_since(&self, instant: &Self) -> core::time::Duration;
}

/// This is useful for sessions that utilize a stream where packet
/// delivery is not garenteed.
///
/// For example, TCP guarantees message delivery while UDP does not. UDP is not a supported protocol,
/// however, I do plan on supporting more transmittion protocols.
///
/// ## Examples
///
/// ```
/// use mqtt_core::msg_assurance::{ExponentialBackoff, RetryStrategy};
/// use core::time::Duration;
///
/// #[derive(PartialEq, Eq, PartialOrd, Ord)]
/// pub struct MyDuration {
///     dur: Duration,
/// }
///
/// impl Default for MyDuration {
///     fn default() -> Self {
///         return Self {
///             dur: Duration::from_millis(100),
///         };
///     }
/// }
///
/// impl RetryStrategy for MyDuration {
///     fn exponential(&self) -> core::time::Duration {
///         return *self.dur.checked_mul(2).get_or_insert(Duration::MAX);
///     }
///
///     fn duration(&self) -> core::time::Duration {
///         return self.dur;
///         }
///
///     fn set_duration(&mut self, dur: Duration) {
///         self.dur = dur;
///     }
/// }
/// ```
pub trait RetryStrategy: Ord + Default {
    /// Returns a new duration with the exponential backoff function applied.
    /// Returns None if an overflow occured.
    fn exponential(&self) -> core::time::Duration;

    /// Sould return the next duration that a broker should wait.
    fn duration(&self) -> core::time::Duration;

    fn set_duration(&mut self, dur: Duration);
}
