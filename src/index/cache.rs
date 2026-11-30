//! Decoded leaves, by page and generation, within a budget of bytes.
//!
//! The cache is split into shards, each behind its own lock with its own
//! share of the budget, and each evicts by CLOCK: a hand sweeps the
//! entries, giving each one read since it last passed a second chance.
//! Evicting drops only the cache's `Arc`, so a version still holding a
//! leaf keeps it. A page reused later gets another generation, so it
//! never finds what the page held before.

#![cfg_attr(not(test), allow(dead_code))]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use super::page::PageRef;

/// The fewest bytes of budget a shard gets, so a small cache is one shard.
const SHARD_BYTES: usize = 1 << 20;
const MOST_SHARDS: usize = 64;

struct Slot<T> {
    key: u64,
    value: Arc<T>,
    bytes: usize,
    read: bool,
}

struct Shard<T> {
    slots: Vec<Slot<T>>,
    at: HashMap<u64, usize>,
    hand: usize,
    bytes: usize,
}

pub(super) struct Cache<T> {
    shards: Box<[Mutex<Shard<T>>]>,
    budget: usize,
}

fn key(page: PageRef) -> u64 {
    u64::from(page.page) << 32 | u64::from(page.generation)
}

impl<T> Cache<T> {
    pub(super) fn new(budget: usize) -> Cache<T> {
        let n = (budget / SHARD_BYTES).clamp(1, MOST_SHARDS);
        let shards = (0..n)
            .map(|_| {
                Mutex::new(Shard {
                    slots: Vec::new(),
                    at: HashMap::new(),
                    hand: 0,
                    bytes: 0,
                })
            })
            .collect();
        Cache {
            shards,
            budget: budget / n,
        }
    }

    fn shard(&self, key: u64) -> std::sync::MutexGuard<'_, Shard<T>> {
        let i = (key.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 32) as usize % self.shards.len();
        self.shards[i]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn get(&self, page: PageRef) -> Option<Arc<T>> {
        let key = key(page);
        let mut shard = self.shard(key);
        let i = *shard.at.get(&key)?;
        let slot = &mut shard.slots[i];
        slot.read = true;
        Some(slot.value.clone())
    }

    /// Caches `value`, taking `bytes` of the budget, in place of what it
    /// cached for `page`, evicting until it fits or nothing else is left.
    pub(super) fn insert(&self, page: PageRef, value: Arc<T>, bytes: usize) {
        let key = key(page);
        let mut shard = self.shard(key);
        if let Some(i) = shard.at.remove(&key) {
            shard.remove(i);
        }
        while shard.bytes + bytes > self.budget && !shard.slots.is_empty() {
            shard.evict_one();
        }
        let i = shard.slots.len();
        shard.slots.push(Slot {
            key,
            value,
            bytes,
            read: false,
        });
        shard.at.insert(key, i);
        shard.bytes += bytes;
    }

    /// The bytes cached, and the entries.
    pub(super) fn usage(&self) -> (usize, usize) {
        self.shards.iter().fold((0, 0), |(bytes, n), shard| {
            let shard = shard.lock().unwrap_or_else(PoisonError::into_inner);
            (bytes + shard.bytes, n + shard.slots.len())
        })
    }
}

impl<T> Shard<T> {
    /// Drops the entry in slot `i`, already gone from `at`.
    fn remove(&mut self, i: usize) {
        let gone = self.slots.swap_remove(i);
        self.bytes -= gone.bytes;
        if let Some(moved) = self.slots.get(i) {
            self.at.insert(moved.key, i);
        }
    }

    fn evict_one(&mut self) {
        loop {
            if self.hand >= self.slots.len() {
                self.hand = 0;
            }
            let slot = &mut self.slots[self.hand];
            if slot.read {
                slot.read = false;
                self.hand += 1;
                continue;
            }
            self.at.remove(&slot.key);
            self.remove(self.hand);
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(page: u32) -> PageRef {
        PageRef {
            page,
            generation: 1,
        }
    }

    #[test]
    fn a_small_cache_is_one_shard_and_a_large_one_many() {
        assert_eq!(Cache::<u32>::new(300).shards.len(), 1);
        assert_eq!(Cache::<u32>::new(3 << 20).shards.len(), 3);
        assert_eq!(Cache::<u32>::new(1 << 30).shards.len(), 64);
        assert_eq!(Cache::<u32>::new(1 << 30).budget, 1 << 24);
    }

    #[test]
    fn a_full_cache_evicts_what_was_not_read_since_the_hand_passed() {
        let cache = Cache::new(300);
        for p in 2..5 {
            cache.insert(at(p), Arc::new(p), 100);
        }
        assert_eq!(cache.usage(), (300, 3));
        assert_eq!(cache.get(at(2)).as_deref(), Some(&2));
        cache.insert(at(5), Arc::new(5), 100);
        assert_eq!(cache.get(at(3)), None);
        assert_eq!(cache.usage(), (300, 3));
        cache.insert(at(6), Arc::new(6), 100);
        assert_eq!(cache.get(at(2)).as_deref(), Some(&2));
        assert_eq!(cache.get(at(4)), None);
        let held = cache.get(at(5)).unwrap();
        cache.insert(at(7), Arc::new(7), 250);
        assert_eq!(cache.usage(), (250, 1));
        assert_eq!(*held, 5);
        cache.insert(at(8), Arc::new(8), 400);
        assert_eq!(cache.usage(), (400, 1));
        assert_eq!(cache.get(at(8)).as_deref(), Some(&8));
    }

    #[test]
    fn an_entry_cached_again_larger_evicts_until_it_fits() {
        let cache = Cache::new(300);
        for p in 2..5 {
            cache.insert(at(p), Arc::new(p), 100);
        }
        cache.insert(at(3), Arc::new(30), 150);
        assert_eq!(cache.usage(), (250, 2));
        assert_eq!(cache.get(at(3)).as_deref(), Some(&30));
        cache.insert(at(3), Arc::new(31), 1000);
        assert_eq!(cache.usage(), (1000, 1));
        assert_eq!(cache.get(at(3)).as_deref(), Some(&31));
    }

    #[test]
    fn another_generation_of_a_page_is_another_entry() {
        let cache = Cache::new(1000);
        cache.insert(at(2), Arc::new("old"), 10);
        assert_eq!(
            cache.get(PageRef {
                page: 2,
                generation: 2
            }),
            None
        );
        cache.insert(
            PageRef {
                page: 2,
                generation: 2,
            },
            Arc::new("new"),
            10,
        );
        assert_eq!(cache.get(at(2)).as_deref(), Some(&"old"));
        cache.insert(at(2), Arc::new("again"), 30);
        assert_eq!(cache.get(at(2)).as_deref(), Some(&"again"));
        assert_eq!(cache.usage(), (40, 2));
    }
}
