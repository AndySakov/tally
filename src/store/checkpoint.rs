//! Running one checkpoint (DESIGN 4.2) against the store's locks: the
//! freeze under `writing` and `indexing`, the writes under none of them,
//! and the commit under both.

#![cfg_attr(not(test), allow(dead_code))]

use std::sync::MutexGuard;
use std::sync::atomic::Ordering;

use super::{Inner, hold};
use crate::Error;
use crate::fs::Fs;
use crate::index::{Checkpoints, Frozen};

/// The file a store checkpoints its index into.
pub(crate) const INDEX_FILE_NAME: &str = "tally.index";

/// `durable_x` while no checkpoint is durable: past every offset.
pub(super) const NO_CHECKPOINT: u64 = u64::MAX;

/// The bytes of decoded leaves a store's index keeps in memory once
/// checkpointed.
pub(super) const CACHE_BYTES: usize = 1 << 30;

/// What `checkpoint` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Checkpointed {
    /// Wrote the checkpoint of this generation.
    Written(u64),
    /// Wrote nothing, and the next may: a dropped table's dead bytes were
    /// still being added, or a recount was owed, or the disk was full.
    GaveUp,
    /// Wrote nothing: the store is poisoned, or a failure stopped
    /// checkpoints until it is reopened.
    Off,
}

/// A compaction's copies the index does not point at yet (DESIGN 4.3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Unrepointed {
    pub(crate) base: u64,
    pub(crate) copies_end: u64,
    pub(crate) chosen: Vec<u64>,
}

/// Marks a compaction's copies unrepointed while it lives.
pub(crate) struct Marked<'a, F: Fs> {
    inner: &'a Inner<F>,
}

impl<F: Fs> Marked<'_, F> {
    /// The copies end at `copies_end`: later writes to their segment are
    /// not copies.
    pub(crate) fn narrow(&self, copies_end: u64) {
        let _indexing = hold(&self.inner.indexing);
        if let Some(marked) = hold(&self.inner.unrepointed).as_mut() {
            marked.copies_end = copies_end;
        }
    }
}

impl<F: Fs> Drop for Marked<'_, F> {
    fn drop(&mut self) {
        let _indexing = hold(&self.inner.indexing);
        *hold(&self.inner.unrepointed) = None;
    }
}

impl<F: Fs> Inner<F> {
    /// Marks the copies a compaction reserved, from `base` to `end`, of
    /// the `chosen` segments, as not pointed at until the guard goes.
    pub(super) fn mark_unrepointed(&self, base: u64, end: u64, chosen: &[u64]) -> Marked<'_, F> {
        let _indexing = hold(&self.indexing);
        *hold(&self.unrepointed) = Some(Unrepointed {
            base,
            copies_end: end,
            chosen: chosen.to_vec(),
        });
        Marked { inner: self }
    }

    /// The generation of the last checkpoint this store wrote or opened
    /// from, 0 if none.
    #[cfg(test)]
    pub(crate) fn checkpoint_generation(&self) -> u64 {
        hold(&self.checkpoints)
            .as_ref()
            .map_or(0, Checkpoints::generation)
    }

    /// The X of the newest durable checkpoint: where its replay would
    /// start. `NO_CHECKPOINT` if there is none: an X of 0 is a checkpoint.
    pub(super) fn durable_x(&self) -> u64 {
        self.durable_x.load(Ordering::Acquire)
    }

    fn checkpoints(&self) -> MutexGuard<'_, Option<Checkpoints<F::Pages>>> {
        hold(&self.checkpoints)
    }

    /// Runs one checkpoint of the index to `tally.index`.
    pub(crate) fn checkpoint(&self) -> Result<Checkpointed, Error> {
        let mut checkpoints = self.checkpoints();
        if self.writable().is_err() || checkpoints.as_ref().is_some_and(Checkpoints::stopped) {
            return Ok(Checkpointed::Off);
        }
        if checkpoints.is_none() {
            let file = self
                .fs
                .open_or_create_pages(&self.dir.join(INDEX_FILE_NAME))?;
            let page_size = self.tables().tree(0).expect("table 0").page_size();
            *checkpoints = Some(Checkpoints::new(file, page_size, self.cache_bytes()));
        }
        let checkpoints = checkpoints.as_mut().expect("made above");
        let Some((frozen, epoch)) = self.freeze(checkpoints)? else {
            return Ok(Checkpointed::GaveUp);
        };
        #[cfg(test)]
        self.between(super::Phase::Frozen);
        let first = checkpoints.generation() == 0;
        let mut written = match checkpoints.assign(&frozen, epoch) {
            Ok(written) => written,
            Err(err) => {
                log::warn!("checkpoint given up: {err}");
                hold(&self.indexing).hand_back(frozen.unlinked);
                return Ok(Checkpointed::GaveUp);
            }
        };
        // Meta k may be durable once its write has started, though the
        // checkpoint fails (DESIGN 9.2): its X must hold for compaction.
        let x = frozen.x();
        if let Err(failed) = checkpoints.write(&mut written) {
            self.durable_x.fetch_min(x, Ordering::AcqRel);
            checkpoints.fail(written, failed.retry);
            hold(&self.indexing).hand_back(frozen.unlinked);
            if failed.retry {
                log::warn!("checkpoint given up: {}", failed.err);
                return Ok(Checkpointed::GaveUp);
            }
            log::error!(
                "checkpoints are off until the store is reopened: {}",
                failed.err
            );
            return Ok(Checkpointed::Off);
        }
        if first && let Err(err) = self.fs.sync_dir(&self.dir) {
            self.durable_x.fetch_min(x, Ordering::AcqRel);
            checkpoints.fail(written, false);
            hold(&self.indexing).hand_back(frozen.unlinked);
            log::error!("checkpoints are off until the store is reopened: {err}");
            return Ok(Checkpointed::Off);
        }
        let generation = written.generation();
        {
            let _writing = self.writer();
            let mut tables = hold(&self.indexing);
            let clean = checkpoints.commit(written);
            tables.swap(checkpoints, &clean);
            self.publish(&tables);
            self.durable_x.store(x, Ordering::Release);
        }
        for segment in self.segments().iter() {
            segment.pass_x(x);
        }
        Ok(Checkpointed::Written(generation))
    }

    /// Step 1 of a checkpoint: the master index, frozen, with what the
    /// checkpoint needs of the log, and the epoch the freeze starts. `None`
    /// if it gives up. Fails if the log's fsync fails, which poisons the
    /// store.
    fn freeze(
        &self,
        checkpoints: &mut Checkpoints<F::Pages>,
    ) -> Result<Option<(Frozen, u64)>, Error> {
        let writing = self.writer();
        self.writable()?;
        if !self.dropping.none() || self.recount_owed.load(Ordering::Acquire) {
            return Ok(None);
        }
        // The meta names the log's end, which must be durable first
        // (DESIGN 9.1).
        self.sync_active(&writing)?;
        let mut tables = hold(&self.indexing);
        let epoch = checkpoints.next_epoch(tables.epochs());
        let unlinked = tables.freeze(&epoch);
        self.publish(&tables);
        let trees = tables
            .trees()
            .map(|(id, tree)| (id, tree.clone()))
            .collect();
        let unrepointed = hold(&self.unrepointed)
            .clone()
            .map(|u| (u.base, u.copies_end, u.chosen));
        // Under `indexing`: a repoint's run moves dead bytes as it
        // publishes.
        let segments = self
            .segments()
            .iter()
            .map(|s| (s.base, s.len(), s.len() - s.dead()))
            .collect();
        drop(tables);
        let frozen = Frozen {
            trees,
            unlinked,
            end: self.published_end.load(Ordering::Relaxed),
            unrepointed,
            segments,
        };
        Ok(Some((frozen, epoch.0)))
    }

    #[cfg(not(test))]
    fn cache_bytes(&self) -> usize {
        CACHE_BYTES
    }

    #[cfg(test)]
    fn cache_bytes(&self) -> usize {
        self.checkpoint_cache.load(Ordering::Relaxed)
    }

    /// Sets the bytes of leaves a checkpointed index caches, before the
    /// first checkpoint.
    #[cfg(test)]
    pub(crate) fn set_checkpoint_cache(&self, bytes: usize) {
        self.checkpoint_cache.store(bytes, Ordering::Relaxed);
    }

    /// The file's page count and its pages free and retired, after the
    /// last checkpoint.
    #[cfg(test)]
    pub(crate) fn index_pages(&self) -> (u32, u64, u64) {
        let checkpoints = self.checkpoints();
        let checkpoints = checkpoints.as_ref().expect("a checkpoint ran");
        let (free, retired) = checkpoints.counts();
        (checkpoints.end(), free, retired)
    }
}

/// Writes `writes` to a store, checkpointing after write `i` if bit
/// `i % 64` of `checkpoints` is set and at the end, lets `damage` change
/// `tally.index`, and checks that `open` either fails with `IndexPage` or
/// reads each key's last value or `IndexPage`, and that after `repair`
/// every key reads its last value.
#[cfg(fuzzing)]
pub(crate) fn fuzz_index(
    writes: &[(u8, Option<u8>)],
    checkpoints: u64,
    damage: impl FnOnce(&mut Vec<u8>),
) {
    use std::collections::BTreeMap;
    use std::path::Path;

    use crate::mem_fs::MemFs;
    use crate::{CorruptionReason, Key, Options, Store, Value};

    let dir = Path::new("/db");
    let path = dir.join(INDEX_FILE_NAME);
    let fs = MemFs::new();
    let options = Options {
        parity: false,
        auto_compact: None,
        segment_bytes: 400,
        ..Options::default()
    };
    let key = |k: u8| Key::try_from(&[k][..]).unwrap();
    let value = |k: u8, v: u8| Value::try_from(&[k, v][..]).unwrap();
    let store = Store::open_in(fs.clone(), dir, options).unwrap();
    let mut state = BTreeMap::new();
    for (i, &(k, v)) in writes.iter().enumerate() {
        match v {
            Some(v) => {
                store.set(key(k), value(k, v)).unwrap();
                state.insert(k, value(k, v));
            }
            None => {
                store.delete(key(k)).unwrap();
                state.remove(&k);
            }
        }
        if checkpoints >> (i % 64) & 1 == 1 {
            store.checkpoint().unwrap();
        }
    }
    store.checkpoint().unwrap();
    drop(store);
    let Some(mut bytes) = fs.read(&path) else {
        return;
    };
    damage(&mut bytes);
    fs.put(&path, &bytes);
    let index_page = |err: &Error| {
        matches!(
            err,
            Error::Corruption {
                reason: CorruptionReason::IndexPage,
                ..
            }
        )
    };
    match Store::open_in(fs.clone(), dir, options) {
        Ok(store) => {
            for k in 0..=u8::MAX {
                match store.get(&key(k)) {
                    Ok(got) => assert_eq!(got.as_ref(), state.get(&k), "key {k}"),
                    Err(err) => assert!(index_page(&err), "key {k}: {err}"),
                }
            }
        }
        Err(err) => assert!(index_page(&err), "open: {err}"),
    }
    Store::repair_in(&fs, dir).unwrap();
    assert!(fs.read(&path).is_none(), "repair leaves tally.index");
    let store = Store::open_in(fs.clone(), dir, options).unwrap();
    for k in 0..=u8::MAX {
        assert_eq!(
            store.get(&key(k)).unwrap().as_ref(),
            state.get(&k),
            "key {k}"
        );
    }
    store.verify().unwrap();
}
