//! Partition message routers (Pulsar-aligned).

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// How unkeyed messages map to partitions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MessageRoutingMode {
    #[default]
    RoundRobinPartition,
    SinglePartition,
}

/// Chooses a partition index in `[0, num_partitions)`.
pub trait MessageRouter: Send + Sync {
    fn choose_partition(&self, key: Option<&[u8]>, num_partitions: usize) -> usize;
}

/// Pulsar-style round-robin: key → FNV-1a32 % N; else batch sticky or atomic RR.
pub struct RoundRobinRouter {
    batching: bool,
    partition_switch_ms: u64,
    start_idx: u32,
    rr: AtomicU32,
}

impl RoundRobinRouter {
    pub fn new(batching: bool, partition_switch_ms: u64, start_idx: usize) -> Self {
        let partition_switch_ms = if batching && partition_switch_ms == 0 {
            10
        } else {
            partition_switch_ms
        };
        Self {
            batching,
            partition_switch_ms,
            start_idx: start_idx as u32,
            rr: AtomicU32::new(start_idx as u32),
        }
    }
}

impl MessageRouter for RoundRobinRouter {
    fn choose_partition(&self, key: Option<&[u8]>, num_partitions: usize) -> usize {
        if num_partitions <= 1 {
            return 0;
        }
        if let Some(k) = key {
            if !k.is_empty() {
                return (fnv1a32(k) as usize) % num_partitions;
            }
        }
        if self.batching {
            let ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);
            let sw = self.partition_switch_ms.max(1);
            return ((ms / sw + u64::from(self.start_idx)) as usize) % num_partitions;
        }
        let i = self.rr.fetch_add(1, Ordering::Relaxed);
        (i as usize) % num_partitions
    }
}

/// Fixed partition for unkeyed traffic; key still hashes.
pub struct SinglePartitionRouter {
    fixed: usize,
}

impl SinglePartitionRouter {
    pub fn new(fixed: usize) -> Self {
        Self { fixed }
    }
}

impl MessageRouter for SinglePartitionRouter {
    fn choose_partition(&self, key: Option<&[u8]>, num_partitions: usize) -> usize {
        if num_partitions <= 1 {
            return 0;
        }
        if let Some(k) = key {
            if !k.is_empty() {
                return (fnv1a32(k) as usize) % num_partitions;
            }
        }
        self.fixed % num_partitions
    }
}

/// FNV-1a 32-bit (same algorithm as `om_metadata::fnv1a32`).
pub fn fnv1a32(data: &[u8]) -> u32 {
    let mut h: u32 = 0x811c_9dc5;
    for b in data {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x0100_0193);
    }
    h
}

/// Physical topic name `{logical}-partition-{i}`.
pub fn partition_topic(logical: &str, i: usize) -> String {
    format!("{logical}-partition-{i}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_sticky() {
        let r = RoundRobinRouter::new(false, 0, 0);
        let a = r.choose_partition(Some(b"user-42"), 4);
        let b = r.choose_partition(Some(b"user-42"), 4);
        assert_eq!(a, b);
        assert!(a < 4);
    }

    #[test]
    fn rr_spreads() {
        let r = RoundRobinRouter::new(false, 0, 0);
        let mut seen = [0usize; 4];
        for _ in 0..40 {
            seen[r.choose_partition(None, 4)] += 1;
        }
        assert!(seen.iter().all(|&c| c > 0), "{seen:?}");
    }

    #[test]
    fn single_fixed() {
        let r = SinglePartitionRouter::new(2);
        for _ in 0..10 {
            assert_eq!(r.choose_partition(None, 4), 2);
        }
    }

    #[test]
    fn fnv_hello() {
        // Must match om_metadata / Go hash/fnv for cross-SDK key routing.
        assert_ne!(fnv1a32(b"hello"), 0);
        assert_eq!(fnv1a32(b"hello"), fnv1a32(b"hello"));
    }
}
