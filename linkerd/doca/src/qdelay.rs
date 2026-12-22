//! The queueing-delay probe, `DMESH_QDELAY=1`. Receiving, a segment waits from
//! its delivery by the driver to the connection's first read of it, which is the
//! task's time in the run queue. Sending, a byte waits from its write to the
//! pass of the driver that published it and all before it. The histograms lie
//! under the connection's mutex, so recording takes no other lock.

use std::{sync::OnceLock, time::Instant};

pub(crate) fn on() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("DMESH_QDELAY").is_some())
}

/// Nanoseconds since the first call, never 0.
pub(crate) fn now_ns() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_nanos() as u64 + 1
}

#[derive(Default)]
pub(crate) struct Delays {
    pub rx: Histogram,
    pub tx: Histogram,
}

/// 16 buckets per power of two, about 6% wide, up to about 33 s.
const PER_OCTAVE: u64 = 16;
const BUCKETS: usize = 512;

pub(crate) struct Histogram {
    buckets: Vec<u32>,
    count: u64,
    sum_ns: u64,
    max_ns: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: vec![0; BUCKETS],
            count: 0,
            sum_ns: 0,
            max_ns: 0,
        }
    }
}

fn bucket_of(ns: u64) -> usize {
    if ns < PER_OCTAVE {
        return ns as usize;
    }
    let octave = 63 - u64::from(ns.leading_zeros()) - 4;
    let bucket = (octave + 1) * PER_OCTAVE + ((ns >> octave) & (PER_OCTAVE - 1));
    (bucket as usize).min(BUCKETS - 1)
}

fn lower_bound(bucket: usize) -> u64 {
    let bucket = bucket as u64;
    if bucket < PER_OCTAVE {
        return bucket;
    }
    (PER_OCTAVE + bucket % PER_OCTAVE) << (bucket / PER_OCTAVE - 1)
}

impl Histogram {
    pub fn record(&mut self, ns: u64) {
        let bucket = &mut self.buckets[bucket_of(ns)];
        *bucket = bucket.saturating_add(1);
        self.count += 1;
        self.sum_ns += ns;
        self.max_ns = self.max_ns.max(ns);
    }

    /// The lower bound of the bucket that holds the quantile.
    fn quantile_ns(&self, quantile: f64) -> u64 {
        let target = ((quantile * self.count as f64).ceil() as u64).max(1);
        let mut seen = 0;
        for (bucket, &count) in self.buckets.iter().enumerate() {
            seen += u64::from(count);
            if seen >= target {
                return lower_bound(bucket);
            }
        }
        self.max_ns
    }

    /// In microseconds.
    pub fn summary(&self) -> String {
        let us = |ns: u64| ns as f64 / 1e3;
        format!(
            "n={} mean={:.1} p50={:.1} p99={:.1} max={:.1}",
            self.count,
            us(self.sum_ns.checked_div(self.count).unwrap_or(0)),
            us(self.quantile_ns(0.5)),
            us(self.quantile_ns(0.99)),
            us(self.max_ns),
        )
    }

    /// The non-empty buckets as `bucket:count,...`.
    pub fn encode(&self) -> String {
        let buckets = self.buckets.iter().enumerate();
        let buckets = buckets.filter(|(_, &count)| count != 0);
        let buckets: Vec<String> = buckets.map(|(i, count)| format!("{i}:{count}")).collect();
        buckets.join(",")
    }
}

#[cfg(test)]
#[test]
fn buckets_bound_their_values() {
    for ns in [0, 1, 15, 16, 17, 31, 32, 33, 1000, 123_456, 9_999_999_999] {
        let bucket = bucket_of(ns);
        assert!(lower_bound(bucket) <= ns, "{ns}");
        assert!(
            bucket + 1 == BUCKETS || lower_bound(bucket + 1) > ns,
            "{ns}"
        );
    }
}
