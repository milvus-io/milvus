//! Shared by dictionary-backed tokenizers. Each backend owns one cache.
use std::sync::{Arc, Mutex};

use once_cell::sync::OnceCell;

use crate::error::Result;

const CAPACITY: usize = 2;

struct Entry<K, V> {
    key: K,
    alias: Option<K>,
    value: Arc<OnceCell<Arc<V>>>,
}

pub(super) struct DictionaryCache<K, V> {
    // Most recently used first. In-flight builds do not consume a ready slot.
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
        entries[0].value.get().cloned()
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
                if let Some(value) = entries[0].value.get() {
                    return Ok(Arc::clone(value));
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
        // A failed load leaves an empty cell. Only keep it if another
        // caller is still loading or waiting on that key.
        entries.retain(|e| Arc::strong_count(&e.value) > 1 || e.value.get().is_some());
        let oldest = entries
            .iter()
            .enumerate()
            .filter(|(_, entry)| entry.value.get().is_some())
            .nth(CAPACITY)
            .map(|(i, _)| i);
        let evicted = oldest.map(|index| entries.remove(index));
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
    fn reuses_idle_values_and_evicts_the_least_recently_used() {
        let cache = DictionaryCache::new();
        let builds = AtomicUsize::new(0);
        let load = |key| {
            cache
                .get_or_load(key, || Ok(builds.fetch_add(1, Ordering::Relaxed)))
                .unwrap()
        };
        assert_eq!(*load('a'), 0);
        let b = load('b');
        assert_eq!(*load('a'), 0);
        assert_eq!(*load('c'), 2);
        assert_eq!(Arc::strong_count(&b), 1);
        assert_eq!(*load('b'), 3);
        assert_eq!(*b, 1);
        assert_eq!(cache.entries.lock().unwrap().len(), CAPACITY);
    }

    #[test]
    fn failed_builds_do_not_replace_ready_values() {
        let cache = DictionaryCache::new();
        for key in 0..CAPACITY {
            cache.get_or_load(key, || Ok(key)).unwrap();
        }
        for key in CAPACITY..20 {
            assert!(cache
                .get_or_load(key, || Err(InternalError("missing".into())))
                .is_err());
        }
        assert_eq!(cache.entries.lock().unwrap().len(), CAPACITY);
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
