use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

struct BucketInner {
    available_tokens: f64,
    last_refill: Instant,
}

pub struct TokenBucketRateLimiter {
    limit_bytes_per_sec: AtomicU64,
    inner: Mutex<BucketInner>,
}

impl TokenBucketRateLimiter {
    pub fn new() -> Self {
        Self {
            limit_bytes_per_sec: AtomicU64::new(0),
            inner: Mutex::new(BucketInner {
                available_tokens: 0.0,
                last_refill: Instant::now(),
            }),
        }
    }

    pub fn set_limit_bytes_per_sec(&self, bytes_per_sec: u64) {
        self.limit_bytes_per_sec.store(bytes_per_sec, Ordering::Relaxed);
        if let Ok(mut guard) = self.inner.lock() {
            if bytes_per_sec > 0 {
                guard.available_tokens = guard.available_tokens.min(bytes_per_sec as f64);
            }
            guard.last_refill = Instant::now();
        }
    }

    pub async fn acquire(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let needed = bytes as f64;
        loop {
            let rate = self.limit_bytes_per_sec.load(Ordering::Relaxed);
            if rate == 0 {
                return;
            }
            let sleep_ms: Option<u64> = {
                let mut guard = match self.inner.lock() {
                    Ok(g) => g,
                    Err(_) => return,
                };
                let current_rate = self.limit_bytes_per_sec.load(Ordering::Relaxed);
                if current_rate == 0 {
                    return;
                }
                let now = Instant::now();
                let elapsed = now.duration_since(guard.last_refill).as_secs_f64().max(0.0);
                guard.last_refill = now;
                let max_bucket = ((current_rate as f64) * 0.5).max(16_384.0);
                guard.available_tokens =
                    (guard.available_tokens + elapsed * (current_rate as f64)).min(max_bucket);

                if guard.available_tokens >= needed {
                    guard.available_tokens -= needed;
                    None
                } else {
                    let deficit = needed - guard.available_tokens;
                    guard.available_tokens = 0.0;
                    let ms = ((deficit / (current_rate as f64)) * 1000.0)
                        .clamp(5.0, 250.0) as u64;
                    Some(ms)
                }
            };

            match sleep_ms {
                None => return,
                Some(ms) => tokio::time::sleep(Duration::from_millis(ms)).await,
            }
        }
    }
}

pub struct RollingSpeedMeter {
    window: Mutex<VecDeque<(Instant, u64)>>,
}

impl RollingSpeedMeter {
    pub fn new() -> Self {
        Self {
            window: Mutex::new(VecDeque::new()),
        }
    }

    pub fn record(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let now = Instant::now();
        if let Ok(mut guard) = self.window.lock() {
            guard.push_back((now, bytes));
            Self::prune_locked(&mut guard, now);
        }
    }

    pub fn current_bytes_per_sec(&self) -> u64 {
        let now = Instant::now();
        let mut guard = match self.window.lock() {
            Ok(g) => g,
            Err(_) => return 0,
        };
        Self::prune_locked(&mut guard, now);
        if guard.is_empty() {
            return 0;
        }
        let total_bytes: u64 = guard.iter().map(|(_, b)| *b).sum();
        let oldest = guard.front().map(|(t, _)| *t).unwrap_or(now);
        let span_ms = now.duration_since(oldest).as_millis().max(500) as f64;
        (((total_bytes as f64) * 1000.0) / span_ms).max(0.0) as u64
    }

    pub fn reset(&self) {
        if let Ok(mut guard) = self.window.lock() {
            guard.clear();
        }
    }

    fn prune_locked(queue: &mut VecDeque<(Instant, u64)>, now: Instant) {
        let cutoff = Duration::from_millis(1500);
        while let Some((ts, _)) = queue.front() {
            if now.duration_since(*ts) > cutoff {
                queue.pop_front();
            } else {
                break;
            }
        }
    }
}
