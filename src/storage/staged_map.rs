// Copyright 2024 KipData/KiteSQL
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::borrow::Borrow;
use std::collections::HashMap;
use std::hash::Hash;

#[derive(Debug)]
pub struct StagedMap<K, V> {
    committed: HashMap<K, V>,
    staged: Option<HashMap<K, Option<V>>>,
}

impl<K, V> Default for StagedMap<K, V> {
    fn default() -> Self {
        Self {
            committed: HashMap::new(),
            staged: None,
        }
    }
}

impl<K: Eq + Hash + Clone, V> StagedMap<K, V> {
    pub(crate) fn get<Q>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        if let Some(value) = self.staged.as_ref().and_then(|staged| staged.get(key)) {
            return value.as_ref();
        }
        self.committed.get(key)
    }

    pub(crate) fn contains_key<Q>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        self.get(key).is_some()
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.values().next().is_none()
    }

    pub(crate) fn insert(&mut self, key: K, value: V) {
        match &mut self.staged {
            Some(staged) => {
                staged.insert(key, Some(value));
            }
            None => {
                self.committed.insert(key, value);
            }
        }
    }

    pub(crate) fn remove<Q>(&mut self, key: &Q) -> bool
    where
        K: Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let Some(staged) = &mut self.staged else {
            return self.committed.remove(key).is_some();
        };
        if let Some(value) = staged.get_mut(key) {
            return value.take().is_some();
        }
        let Some((key, _)) = self.committed.get_key_value(key) else {
            return false;
        };
        staged.insert(key.clone(), None);
        true
    }

    pub(crate) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        let Some(staged) = &mut self.staged else {
            return self.committed.retain(|key, value| keep(key, value));
        };
        for (key, value) in staged.iter_mut() {
            if value.as_ref().is_some_and(|value| !keep(key, value)) {
                *value = None;
            }
        }
        for (key, value) in &self.committed {
            if !staged.contains_key(key) && !keep(key, value) {
                staged.insert(key.clone(), None);
            }
        }
    }

    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        let staged = self.staged.as_ref();
        let committed = self
            .committed
            .iter()
            .filter(move |(key, _)| staged.is_none_or(|staged| !staged.contains_key(*key)))
            .map(|(_, value)| value);
        committed.chain(
            staged
                .into_iter()
                .flat_map(|staged| staged.values().flatten()),
        )
    }

    pub(crate) fn is_staged(&self) -> bool {
        self.staged.is_some()
    }

    pub(crate) fn stage(&mut self) {
        debug_assert!(self.staged.is_none());
        self.staged = Some(HashMap::new());
    }

    pub(crate) fn finish(&mut self, merge: bool) {
        let Some(staged) = self.staged.take() else {
            return;
        };
        if !merge {
            return;
        }
        for (key, value) in staged {
            match value {
                Some(value) => self.committed.insert(key, value),
                None => self.committed.remove(&key),
            };
        }
    }
}

impl<K: Eq + Hash + Clone, V> Extend<(K, V)> for StagedMap<K, V> {
    fn extend<I: IntoIterator<Item = (K, V)>>(&mut self, iter: I) {
        for (key, value) in iter {
            self.insert(key, value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::StagedMap;

    fn values(map: &StagedMap<u32, &'static str>) -> Vec<&'static str> {
        let mut values = map.values().copied().collect::<Vec<_>>();
        values.sort_unstable();
        values
    }

    fn committed() -> StagedMap<u32, &'static str> {
        let mut map = StagedMap::default();
        map.extend([(1, "a"), (2, "b"), (3, "c")]);
        map
    }

    #[test]
    fn without_staging_changes_are_committed() {
        let mut map = committed();
        assert_eq!(map.get(&1), Some(&"a"));
        assert!(map.contains_key(&2));

        map.insert(1, "a2");
        assert!(map.remove(&2));
        assert!(!map.remove(&2));
        map.retain(|key, _| *key != 3);

        assert_eq!(values(&map), ["a2"]);
        assert!(map.staged.is_none());
        assert_eq!(map.committed.len(), 1);
    }

    #[test]
    fn staged_changes_are_read_before_committed() {
        let mut map = committed();
        map.stage();
        map.insert(1, "a2");
        map.insert(4, "d");
        assert!(map.remove(&2));

        assert_eq!(map.get(&1), Some(&"a2"));
        assert_eq!(map.get(&2), None);
        assert!(!map.contains_key(&2));
        assert_eq!(map.get(&3), Some(&"c"));
        assert_eq!(map.get(&4), Some(&"d"));
        assert_eq!(values(&map), ["a2", "c", "d"]);

        assert_eq!(map.committed.get(&1), Some(&"a"));
        assert_eq!(map.committed.get(&2), Some(&"b"));
        assert!(!map.committed.contains_key(&4));
    }

    #[test]
    fn staged_remove_reports_whether_the_key_was_visible() {
        let mut map = committed();
        map.stage();

        assert!(map.remove(&1));
        assert!(!map.remove(&1));

        map.insert(4, "d");
        assert!(map.remove(&4));
        assert_eq!(map.get(&4), None);

        assert!(!map.remove(&5));
        assert!(!map.staged.as_ref().unwrap().contains_key(&5));
    }

    #[test]
    fn staged_retain_hides_committed_and_staged_entries() {
        let mut map = committed();
        map.stage();
        map.insert(4, "d");
        map.insert(5, "e");

        map.retain(|key, _| key % 2 == 1);

        assert_eq!(values(&map), ["a", "c", "e"]);
        assert_eq!(map.committed.len(), 3);
    }

    #[test]
    fn finish_with_merge_commits_staged_changes() {
        let mut map = committed();
        map.stage();
        map.insert(1, "a2");
        map.insert(4, "d");
        map.remove(&2);
        map.finish(true);

        assert!(map.staged.is_none());
        assert_eq!(values(&map), ["a2", "c", "d"]);
        assert_eq!(map.committed.len(), 3);
    }

    #[test]
    fn finish_without_merge_discards_staged_changes() {
        let mut map = committed();
        map.stage();
        map.insert(1, "a2");
        map.insert(4, "d");
        map.remove(&2);
        map.retain(|_, _| false);
        map.finish(false);

        assert!(map.staged.is_none());
        assert_eq!(values(&map), ["a", "b", "c"]);
    }

    #[test]
    fn finish_without_staging_does_nothing() {
        let mut map = committed();
        map.finish(true);
        map.finish(false);
        assert_eq!(values(&map), ["a", "b", "c"]);
    }

    #[test]
    fn staging_again_after_finish_starts_empty() {
        let mut map = committed();
        assert!(!map.is_staged());
        map.stage();
        assert!(map.is_staged());
        map.insert(4, "d");
        map.finish(false);
        assert!(!map.is_staged());

        map.stage();
        assert_eq!(map.get(&4), None);
        map.insert(4, "d2");
        map.finish(true);
        assert_eq!(map.get(&4), Some(&"d2"));
    }
}
