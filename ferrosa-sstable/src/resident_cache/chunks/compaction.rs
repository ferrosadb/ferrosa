// Copyright (C) 2026, Ferrosa, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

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
        let counter = if let Some(bytes) = &value {
            self.cache
                .counters
                .compaction_hit_bytes
                .fetch_add(bytes.as_ref().len() as u64, Ordering::Relaxed);
            &self.cache.counters.compaction_hits
        } else {
            &self.cache.counters.compaction_misses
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
        assert_eq!(cache.stats().compaction_hits, 1);
        assert_eq!(cache.stats().compaction_hit_bytes, 16);
        assert_eq!(
            cache.stats().hits,
            0,
            "background scans must not inflate foreground cache hits"
        );
        assert_eq!(
            lease.as_ref().as_ptr(),
            admitted.as_ref().as_ptr(),
            "share the arena bytes"
        );
        assert_eq!(cache.clock.load(Ordering::Relaxed), before);
        assert_eq!(cache.stats().used_bytes, used);
        cache.remove(&mut cache.policy.lock().unwrap(), (handle.id, 0));
        assert!(handle.peek_for_compaction(0).is_none());
        assert_eq!(cache.stats().compaction_misses, 1);
        assert_eq!(
            lease.as_ref(),
            &[7; 16],
            "eviction cannot reclaim a live lease"
        );
    }
}
