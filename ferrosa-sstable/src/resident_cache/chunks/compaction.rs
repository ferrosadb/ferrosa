//! Background scans borrow residents without changing foreground eviction age.
use super::*;

impl CacheHandle {
    pub(crate) fn peek_for_compaction(&self, chunk: usize) -> Option<ReadBuffer> {
        let value = self
            .owner
            .directory
            .with(chunk, |entry| {
                let bytes = entry.bytes.load();
                Some(bytes.as_ref()?.as_ref().clone())
            })
            .flatten();
        let counter = if value.is_some() {
            &self.cache.counters.hits
        } else {
            &self.cache.counters.misses
        };
        counter.fetch_add(1, Ordering::Relaxed);
        value
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn compaction_peek_pins_bytes_without_promotion_or_budget_growth() {
        let cache = ResidentCache::new(1024 * 1024).unwrap();
        let handle = cache.handle();
        let admitted = handle
            .load(0, 16, |out| {
                out[..16].fill(7);
                Ok(16)
            })
            .unwrap()
            .unwrap();
        let used = cache.stats().used_bytes;
        let before = cache.clock.load(Ordering::Relaxed);
        let lease = handle.peek_for_compaction(0).unwrap();
        assert_eq!(
            lease.as_ref().as_ptr(),
            admitted.as_ref().as_ptr(),
            "share the arena bytes"
        );
        assert_eq!(cache.clock.load(Ordering::Relaxed), before);
        assert_eq!(cache.stats().used_bytes, used);
        cache.remove(&mut cache.policy.lock().unwrap(), (handle.id, 0));
        assert!(handle.peek_for_compaction(0).is_none());
        assert_eq!(
            lease.as_ref(),
            &[7; 16],
            "eviction cannot reclaim a live lease"
        );
    }
}
