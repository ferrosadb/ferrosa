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

//! Short-lived proof of a successful Graph HTTP password verification.
//! Correctness: only the same credentials on the same schema snapshot can hit.
//! Last revised: 2026-12-14
//! Last changed: Coalesce repeated checks without caching authorization.

use crate::SchemaSnapshot;
use hmac::{digest::CtOutput, Hmac, KeyInit, Mac};
use sha2::Sha256;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

type Tag = CtOutput<Hmac<Sha256>>;
const SLOTS: usize = 1024;
const TTL: Duration = Duration::from_secs(60);

struct Proof {
    tag: Tag,
    snapshot: Weak<SchemaSnapshot>,
    verified: Instant,
}

/// One entry per slot. Collisions only evict, never authenticate. A slot lock
/// serializes simultaneous misses for one credential on the blocking pool.
/// Weak references prevent this cache from retaining old schema contents.
pub(crate) struct VerifiedPasswords {
    secret: [u8; 32],
    slots: Box<[Mutex<Option<Proof>>]>,
}

impl VerifiedPasswords {
    pub(crate) fn new() -> Option<Self> {
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).ok()?;
        Some(Self {
            secret,
            slots: (0..SLOTS).map(|_| Mutex::new(None)).collect(),
        })
    }

    fn tag(&self, user: &str, password: &str) -> Tag {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(&self.secret).expect("HMAC accepts a 32-byte key");
        mac.update(&user.len().to_be_bytes());
        mac.update(user.as_bytes());
        mac.update(password.as_bytes());
        mac.finalize()
    }

    pub(crate) fn verify(
        &self,
        user: &str,
        password: &str,
        snapshot: &Arc<SchemaSnapshot>,
        check: impl FnOnce() -> bool,
    ) -> bool {
        let tag = self.tag(user, password);
        let bytes = tag.clone().into_bytes();
        let index = usize::from(u16::from_be_bytes([bytes[0], bytes[1]])) % SLOTS;
        let Ok(mut slot) = self.slots[index].lock() else {
            return check();
        };
        let snapshot = Arc::downgrade(snapshot);
        if slot.as_ref().is_some_and(|proof| {
            proof.tag == tag && proof.snapshot.ptr_eq(&snapshot) && proof.verified.elapsed() < TTL
        }) {
            return true;
        }
        if !check() {
            return false;
        }
        *slot = Some(Proof {
            tag,
            snapshot,
            verified: Instant::now(),
        });
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tags_separate_credential_boundaries_even_with_embedded_nul() {
        let cache = VerifiedPasswords::new().unwrap();
        assert!(cache.tag("a", "b\0c") != cache.tag("a\0b", "c"));
    }

    #[test]
    fn misses_coalesce_and_expiration_is_absolute() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let cache = VerifiedPasswords::new().unwrap();
        let snapshot = Arc::new(SchemaSnapshot::default());
        let calls = AtomicUsize::new(0);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    assert!(cache.verify("role", "password", &snapshot, || {
                        calls.fetch_add(1, Ordering::Relaxed);
                        true
                    }));
                });
            }
        });
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        for slot in &cache.slots {
            if let Some(proof) = slot.lock().unwrap().as_mut() {
                proof.verified -= TTL;
            }
        }
        for _ in 0..2 {
            assert!(!cache.verify("role", "password", &snapshot, || {
                calls.fetch_add(1, Ordering::Relaxed);
                false
            }));
        }
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }
}
