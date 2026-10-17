//! Token-bucket rate limiting (monotonic time, caller owns the bucket).

use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Rate {
    pub capacity: f64,
    pub per: Duration,
}

impl Rate {
    /// Parse `"100/sec"`, `"30/min"`, `"5/hour"`, `"10/day"`.
    pub fn parse(spec: &str) -> Option<Rate> {
        let (n, unit) = spec.split_once('/')?;
        let n: f64 = n.trim().parse().ok().filter(|n: &f64| *n >= 1.0)?;
        let secs = match unit.trim().to_ascii_lowercase().as_str() {
            "s" | "sec" | "second" => 1,
            "m" | "min" | "minute" => 60,
            "h" | "hour" => 3600,
            "d" | "day" => 86400,
            _ => return None,
        };
        Some(Rate {
            capacity: n,
            per: Duration::from_secs(secs),
        })
    }
}

#[derive(Debug)]
pub struct Bucket {
    tokens: f64,
    last: Instant,
}

impl Bucket {
    pub fn new(rate: Rate, now: Instant) -> Self {
        Self {
            tokens: rate.capacity,
            last: now,
        }
    }

    /// Take `n` tokens. `Err(retry_after)` if the bucket cannot cover them.
    pub fn take(&mut self, rate: Rate, n: f64, now: Instant) -> Result<(), Duration> {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens =
            (self.tokens + elapsed * rate.capacity / rate.per.as_secs_f64()).min(rate.capacity);
        self.last = now;
        if self.tokens < n {
            let missing = n - self.tokens;
            return Err(Duration::from_secs_f64(
                missing * rate.per.as_secs_f64() / rate.capacity,
            ));
        }
        self.tokens -= n;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_specs() {
        assert_eq!(Rate::parse("100/sec").unwrap().capacity, 100.0);
        assert_eq!(Rate::parse("30/min").unwrap().per, Duration::from_secs(60));
        for bad in ["", "x/sec", "0/sec", "5/fortnight", "5", "-1/s"] {
            assert!(Rate::parse(bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn bucket_refills_and_reports_retry() {
        let rate = Rate::parse("2/sec").unwrap();
        let t0 = Instant::now();
        let mut b = Bucket::new(rate, t0);
        assert!(b.take(rate, 1.0, t0).is_ok());
        assert!(b.take(rate, 1.0, t0).is_ok());
        let retry = b.take(rate, 1.0, t0).unwrap_err();
        assert!((retry.as_secs_f64() - 0.5).abs() < 1e-9);
        assert!(b.take(rate, 1.0, t0 + Duration::from_millis(600)).is_ok());
        // a batch larger than capacity can never pass
        assert!(b.take(rate, 5.0, t0 + Duration::from_secs(10)).is_err());
    }
}
