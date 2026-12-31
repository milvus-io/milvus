//! Shared by dictionary-backed tokenizers. Each backend owns one cache.
use std::sync::{Arc, Mutex};

use once_cell::sync::OnceCell;

use crate::error::Result;

const IDLE_CAPACITY: usize = 2;

struct Entry<K, V> {
    key: K,
    alias: Option<K>,
    value: Arc<OnceCell<Arc<V>>>,
}

pub(super) struct DictionaryCache<K, V> {
    // Most recently used first. Only idle dictionaries count towards the limit.
    entries: Mutex<Vec<Entry<K, V>>>,
}

impl<K: Eq, V> DictionaryCache<K, V> {
    pub(super) const fn new() -> Self {
        Self {
            entries: Mutex::new(Vec::new()),
        }
    }

    // A local dictionary may be reached through a symlink. Its requested
    // path stays bound to the canonical entry until eviction.
    pub(super) fn get(&self, key: &K) -> Option<Arc<V>> {
        let mut entries = self.entries.lock().unwrap();
        let index = entries
            .iter()
            .position(|e| &e.key == key || e.alias.as_ref() == Some(key))?;
        entries[..=index].rotate_right(1);
        let value = entries[0].value.get().cloned();
        drop(entries);
        self.trim();
        value
    }

    pub(super) fn get_or_load(&self, key: K, load: impl FnOnce() -> Result<V>) -> Result<Arc<V>> {
        self.get_or_load_as(key, None, load)
    }

    pub(super) fn get_or_load_as(
        &self,
        key: K,
        alias: Option<K>,
        load: impl FnOnce() -> Result<V>,
    ) -> Result<Arc<V>> {
        let cell = {
            let mut entries = self.entries.lock().unwrap();
            if let Some(index) = entries.iter().position(|e| e.key == key) {
                entries[..=index].rotate_right(1);
                if alias.is_some() {
                    entries[0].alias = alias;
                }
            } else {
                entries.insert(
                    0,
                    Entry {
                        key,
                        alias,
                        value: Arc::new(OnceCell::new()),
                    },
                );
            }
            Arc::clone(&entries[0].value)
        };

        // Share a single build per key without holding the cache lock during I/O.
        let cell = scopeguard::guard(cell, |cell| {
            drop(cell);
            self.trim();
        });
        cell.get_or_try_init(|| load().map(Arc::new)).cloned()
    }

    fn trim(&self) {
        let mut entries = self.entries.lock().unwrap();
        let mut idle = 0;
        let evicted: Vec<_> = entries
            .extract_if(.., |entry| {
                // Builders and waiters own the cell. Analyzers own the dictionary.
                if Arc::strong_count(&entry.value) > 1 {
                    return false;
                }
                let Some(value) = entry.value.get() else {
                    return true; // Failed load with no remaining waiters.
                };
                if Arc::strong_count(value) > 1 {
                    return false;
                }
                idle += 1;
                idle > IDLE_CAPACITY
            })
            .collect();
        // Closing a native model can be expensive.
        drop(entries);
        drop(evicted);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Barrier;

    use super::*;
    use crate::error::TantivyBindingError::InternalError;

    #[test]
    fn keeps_live_values_and_evicts_only_idle_values() {
        let cache = DictionaryCache::new();
        let builds = AtomicUsize::new(0);
        let load = |key| {
            cache
                .get_or_load(key, || Ok(builds.fetch_add(1, Ordering::Relaxed)))
                .unwrap()
        };
        let live = [load('a'), load('b'), load('c')];
        for (key, value) in ['a', 'b', 'c'].into_iter().zip(&live) {
            assert!(Arc::ptr_eq(value, &load(key)));
        }
        assert_eq!(builds.load(Ordering::Relaxed), 3);
        // Keep all three consumers alive while four other keys rotate.
        for key in ['d', 'e', 'f', 'g'] {
            drop(load(key));
        }
        assert!(Arc::ptr_eq(&live[0], &load('a')));
        assert_eq!(
            cache.entries.lock().unwrap().len(),
            live.len() + IDLE_CAPACITY
        );
        drop(live);
        // A hit must also trim entries released since the previous lookup.
        let a = load('a');
        assert_eq!(cache.entries.lock().unwrap().len(), 1 + IDLE_CAPACITY);
        assert_eq!(*a, 0);
        assert_eq!(*load('f'), 5);
        assert_eq!(*load('g'), 6);
        assert_eq!(*load('b'), 7);
    }

    #[test]
    fn failed_builds_do_not_replace_ready_values() {
        let cache = DictionaryCache::new();
        for key in 0..IDLE_CAPACITY {
            cache.get_or_load(key, || Ok(key)).unwrap();
        }
        for key in IDLE_CAPACITY..20 {
            assert!(cache
                .get_or_load(key, || Err(InternalError("missing".into())))
                .is_err());
        }
        assert_eq!(cache.entries.lock().unwrap().len(), IDLE_CAPACITY);
        assert_eq!(
            *cache
                .get_or_load(0, || panic!("unexpected reload"))
                .unwrap(),
            0
        );
        assert_eq!(*cache.get_or_load(19, || Ok(19)).unwrap(), 19);
    }

    #[test]
    fn concurrent_requests_build_once_per_key() {
        let cache = DictionaryCache::new();
        let builds = AtomicUsize::new(0);
        let start = Barrier::new(12);
        std::thread::scope(|scope| {
            for _ in 0..12 {
                scope.spawn(|| {
                    start.wait();
                    let value = cache
                        .get_or_load("a", || {
                            builds.fetch_add(1, Ordering::Relaxed);
                            // A different key must be able to load during this build.
                            cache.get_or_load("b", || Ok(20))?;
                            Ok(10)
                        })
                        .unwrap();
                    assert_eq!(*value, 10);
                });
            }
        });
        assert_eq!(builds.load(Ordering::Relaxed), 1);
    }
}
