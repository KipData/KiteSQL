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

//! Write overlays used as savepoints when a storage has no native ones.
//!
//! Each layer is a map of key to `Some(value)` or `None` (deleted). Lookups search from the
//! newest layer down; a miss falls through to the underlying storage. Releasing the newest
//! layer merges it into the one below, or returns it so the caller can flush it to storage.

use crate::errors::DatabaseError;
use crate::storage::table_codec::Bytes;
use crate::storage::{InnerIter, KeyValueRef};
use crate::types::serialize::BytesPool;
use std::collections::{BTreeMap, Bound};

/// `None` means the key was deleted in this overlay layer.
pub(crate) type OverlayLayer = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

#[derive(Default)]
pub(crate) struct WriteOverlayStack {
    layers: Vec<OverlayLayer>,
}

impl WriteOverlayStack {
    pub(crate) fn is_empty(&self) -> bool {
        self.layers.is_empty()
    }

    pub(crate) fn push(&mut self) {
        self.layers.push(BTreeMap::new());
    }

    pub(crate) fn pop(&mut self) -> Result<(), DatabaseError> {
        self.layers
            .pop()
            .map(|_| ())
            .ok_or_else(missing_savepoint)
    }

    pub(crate) fn release(&mut self) -> Result<Option<OverlayLayer>, DatabaseError> {
        let top = self.layers.pop().ok_or_else(missing_savepoint)?;
        match self.layers.last_mut() {
            Some(parent) => {
                parent.extend(top);
                Ok(None)
            }
            None => Ok(Some(top)),
        }
    }

    pub(crate) fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), DatabaseError> {
        self.layers
            .last_mut()
            .ok_or_else(missing_savepoint)?
            .insert(key.to_vec(), Some(value.to_vec()));
        Ok(())
    }

    pub(crate) fn remove(&mut self, key: &[u8]) -> Result<(), DatabaseError> {
        self.layers
            .last_mut()
            .ok_or_else(missing_savepoint)?
            .insert(key.to_vec(), None);
        Ok(())
    }

    /// `Some(None)` means deleted in an overlay; `None` means not covered by any overlay.
    pub(crate) fn get(&self, key: &[u8]) -> Option<Option<&[u8]>> {
        for layer in self.layers.iter().rev() {
            if let Some(value) = layer.get(key) {
                return Some(value.as_deref());
            }
        }
        None
    }

    pub(crate) fn merge_into(&self, mut base: OverlayLayer) -> OverlayLayer {
        for layer in &self.layers {
            base.extend(layer.iter().map(|(key, value)| (key.clone(), value.clone())));
        }
        base
    }
}

fn missing_savepoint() -> DatabaseError {
    DatabaseError::UnsupportedStmt("no savepoint to release or roll back".into())
}

pub(crate) struct OverlayRangeIter {
    pub(crate) entries: Vec<(Bytes, Bytes)>,
    index: usize,
}

impl OverlayRangeIter {
    pub(crate) fn from_merged(
        merged: OverlayLayer,
        min: Bound<&[u8]>,
        max: Bound<&[u8]>,
        reverse: bool,
        pool: &mut BytesPool,
    ) -> Self {
        let mut entries = Vec::new();
        for (key, value) in merged {
            let Some(value) = value else {
                continue;
            };
            if !std::ops::RangeBounds::<[u8]>::contains(&(min, max), key.as_slice()) {
                continue;
            }
            entries.push((pool.bytes(&key), pool.bytes(&value)));
        }
        if reverse {
            entries.reverse();
        }
        Self { entries, index: 0 }
    }
}

#[maybe_async]
impl InnerIter for OverlayRangeIter {
    async fn try_next(&mut self) -> Result<Option<KeyValueRef<'_>>, DatabaseError> {
        let Some((key, value)) = self.entries.get(self.index) else {
            return Ok(None);
        };
        self.index += 1;
        Ok(Some((key.as_slice(), value.as_slice())))
    }

    fn recycle(self, pool: &mut BytesPool) {
        for (key, value) in self.entries {
            pool.recycle_buffer(key);
            pool.recycle_buffer(value);
        }
    }
}


