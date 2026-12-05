//! Compaction (DESIGN.md, Compaction).

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

#[cfg(test)]
use super::Phase;
#[cfg(test)]
use super::segment_of;
use super::{
    Compacting, Inner, Reserved, Segments, hold, remove_if_present, remove_parity,
    scan::{Scanned, scan_into},
    tables::Tables,
};
use crate::filter::Filter;
use crate::fs::{Fs, LogFile};
use crate::hint;
use crate::index::Move;
use crate::manifest;
use crate::options::AutoCompact;
use crate::record::{
    Fields, IndexOp, Kind, Op, Place, encode_op, mark_synced, move_header, split_key,
};
use crate::segment::{Segment, compact_name, create, hint_name, log_name};
use crate::{CorruptionReason, Error, Key};

/// What `copy_live` wrote.
struct Copied<L: LogFile> {
    /// The new segment, fsynced, under its temporary name.
    output: Segment<L>,
    /// Its hint, without the trailer.
    hint: hint::Writer<L>,
    /// The bytes copied.
    written: u64,
    /// Where each Set record copied was, and where its copy is, in the
    /// order copied, which is the order of where they were.
    moved: Vec<(u64, u64)>,
    /// The bytes of the Delete records written after the copies, which are
    /// dead.
    carried: u64,
    /// The bases of the kept segments those Delete records may hide Sets in.
    carried_against: BTreeSet<u64>,
    /// Of `carried`, the bytes of those carried only because they were at
    /// or past the last checkpoint's X.
    carried_past_x: u64,
    /// Whether it left behind a Delete record of a key that isn't live, which
    /// may hide a Set in an older segment being cleaned.
    dropped_delete: bool,
}

/// Why `copy_live` stopped before the end of a segment.
enum Stop {
    /// The store is being dropped.
    Closing,
    Failed(Error),
}

impl From<Error> for Stop {
    fn from(err: Error) -> Stop {
        Stop::Failed(err)
    }
}

impl From<io::Error> for Stop {
    fn from(err: io::Error) -> Stop {
        Stop::Failed(err.into())
    }
}

/// Calls `each` with every record of `segment` from `start` to its end, a
/// batch's records as their own, checked as `scan` checks them.
fn each_record<L: LogFile, E: From<Error>>(
    segment: &Segment<L>,
    start: u64,
    mut each: impl FnMut(Scanned) -> Result<(), E>,
) -> Result<(), E> {
    scan_into(
        segment,
        start,
        segment.end(),
        COMPACT_BUFFER,
        &mut |_, _, _| {},
        &mut each,
    )
}

/// A Set record: its table, its key, the key as stored, and its offset.
struct SetAt<'a> {
    table: u32,
    key: &'a [u8],
    stored: &'a [u8],
    offset: u64,
}

/// Calls `set` with each Set record of `segment` from `start` to its end.
fn scanned_sets<L: LogFile>(
    segment: &Segment<L>,
    start: u64,
    set: &mut impl FnMut(SetAt<'_>) -> Result<(), Error>,
) -> Result<(), Error> {
    each_record::<_, Error>(segment, start, |read| {
        if let IndexOp::Set { table, key } = read.op {
            set(SetAt {
                table: *table,
                key,
                stored: read.stored_key(),
                offset: read.offset,
            })?;
        }
        Ok(())
    })
}

/// Where `tables` points into the `chosen` segments, in order, found by
/// walking every entry, as compactions did before they went by key.
#[cfg(test)]
fn live_by_walk<L>(
    segments: &[Arc<Segment<L>>],
    chosen: &[u64],
    tables: &Tables,
) -> Result<Vec<u64>, Error> {
    let mut pointed = Vec::new();
    tables.for_each(|_, _, entry| {
        if chosen.contains(&segments[segment_of(segments, entry)?].base) {
            pointed.push(entry.offset);
        }
        Ok(())
    })?;
    pointed.sort_unstable();
    Ok(pointed)
}

/// A hint whose checksum matched failing to read back: an io error.
fn unreadable(hint::Invalid(why): hint::Invalid) -> Error {
    Error::Io(io::Error::other(format!(
        "rereading a compaction's hint: {why}"
    )))
}

/// Checks that `hint_file`, the durable hint of `output`, reads back whole
/// and lists `copies` Set records, so a later `open` can trust it.
fn check_hint<L: LogFile>(
    output: &Segment<L>,
    hint_file: &impl LogFile,
    copies: usize,
) -> Result<(), Error> {
    let corrupt = || Error::Corruption {
        offset: output.base,
        reason: CorruptionReason::CompactionHint,
    };
    if !hint::checksum_matches(hint_file)? {
        return Err(corrupt());
    }
    let trailer = hint::trailer(hint_file).map_err(unreadable)?;
    if trailer.count != copies as u64 {
        return Err(corrupt());
    }
    hint::read_entries(hint_file, trailer, |_, _, _| {}).map_err(unreadable)?;
    Ok(())
}

/// How much `compact` buffers before each write.
const COMPACT_BUFFER: usize = 1 << 20;

/// The leaves a repoint looks at each time it holds the index, so a group
/// of writes waits for no more than these.
pub(super) const REPOINT_LEAVES: usize = 64;

/// How many keys a compaction sorts and looks up, or repoints, at a time.
const BY_KEY: usize = 1 << 16;

#[cfg(test)]
thread_local! {
    /// Whether compactions on this thread find live records and repoint by
    /// walking the index, as they did before they went by key.
    pub(crate) static BY_WALK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

#[cfg(test)]
fn by_walk() -> bool {
    BY_WALK.with(std::cell::Cell::get)
}

/// Runs `f` with compactions on this thread walking the index, as they
/// did before they went by key.
#[cfg(test)]
pub(crate) fn walking<T>(f: impl FnOnce() -> T) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            BY_WALK.with(|walk| walk.set(false));
        }
    }
    BY_WALK.with(|walk| walk.set(true));
    let _reset = Reset;
    f()
}

/// Keys of Set records to look up, a batch at a time, and the offsets of
/// those the index points at.
struct Lookups<'t> {
    tables: &'t Tables,
    batch: Vec<(u32, Box<[u8]>, u64)>,
    live: Vec<u64>,
}

impl Lookups<'_> {
    fn push(&mut self, table: u32, key: &[u8], offset: u64) -> Result<(), Error> {
        self.batch.push((table, Box::from(key), offset));
        if self.batch.len() == BY_KEY {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), Error> {
        let Lookups {
            tables,
            batch,
            live,
        } = self;
        batch.sort_unstable();
        for run in batch.chunk_by(|a, b| a.0 == b.0) {
            // A dropped table points at nothing.
            let Some(tree) = tables.tree(run[0].0) else {
                continue;
            };
            let keys: Vec<&[u8]> = run.iter().map(|(_, key, _)| &**key).collect();
            tree.get_sorted(&keys, |i, entry| {
                if entry.is_some_and(|entry| entry.offset == run[i].2) {
                    live.push(run[i].2);
                }
            })?;
        }
        batch.clear();
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct SegmentSize {
    pub(super) base: u64,
    pub(super) len: u64,
    pub(super) dead: u64,
}

/// The bases, in log order, of the segments to clean so that `auto` is no
/// longer due: the largest share of dead bytes first, each taking the log's
/// size down by its dead bytes. Empty if it isn't due.
pub(super) fn deadest(segments: &[SegmentSize], auto: AutoCompact) -> Vec<u64> {
    let mut dead: u64 = segments.iter().map(|s| s.dead).sum();
    let mut len: u64 = segments.iter().map(|s| s.len).sum();
    let mut candidates: Vec<&SegmentSize> = segments.iter().filter(|s| s.dead > 0).collect();
    candidates.sort_by(|a, b| {
        (u128::from(b.dead) * u128::from(a.len)).cmp(&(u128::from(a.dead) * u128::from(b.len)))
    });
    let mut chosen = Vec::new();
    for segment in candidates {
        if !auto.is_due(dead, len) {
            break;
        }
        dead -= segment.dead;
        len -= segment.dead;
        chosen.push(segment.base);
    }
    chosen.sort_unstable();
    chosen
}

impl<F: Fs> Inner<F> {
    pub(crate) fn compact(&self) -> Result<(), Error> {
        let compacting = self.compacting();
        self.writable()?;
        let cleaned = self.clean(&compacting, |segments| {
            segments
                .iter()
                .filter(|s| s.len() > 0)
                .map(|s| s.base)
                .collect()
        });
        drop(compacting);
        self.wake_stalled();
        if self.background.is_none() {
            self.protect_pending();
        }
        cleaned.map(|_| ())
    }

    /// Copies the live records of the segments `choose` picks from the
    /// list (their bases, in log order) to a new segment at the end of the
    /// log, then removes them, and returns whether it did. The store being
    /// dropped stops it while the copy is under its temporary name. A Delete
    /// record is copied too while an older segment that is kept may hold a
    /// Set it hides. Writes go on meanwhile: the first after `choose` starts
    /// a segment past every offset the copies could take, so none of them
    /// lands in a segment being cleaned, and each is newer than the copies.
    pub(super) fn clean(
        &self,
        compacting: &Compacting,
        choose: impl FnOnce(&[Arc<Segment<F::File>>]) -> Vec<u64>,
    ) -> Result<bool, Error> {
        let (segments, chosen, base, marked) = {
            let mut writing = self.writer();
            let segments = self.segments();
            let chosen = choose(&segments);
            if chosen.is_empty() {
                return Ok(false);
            }
            let base = segments.last().expect("there is always a segment").end();
            // Every copy, and every Delete carried, is a record of the same
            // length in a segment being cleaned.
            let most: u64 = segments
                .iter()
                .filter(|s| chosen.contains(&s.base))
                .map(|s| s.len())
                .sum();
            *writing.reserved = Some(Reserved {
                base,
                end: base + most,
            });
            let marked = self.mark_unrepointed(base, base + most, &chosen);
            (segments, chosen, base, marked)
        };
        let copy_path = self.dir.join(compact_name(base));
        let hint_path = self.dir.join(hint_name(base));
        let release = || *self.writer().reserved = None;
        let discard = || {
            let _ = remove_if_present(&self.fs, &copy_path);
            let _ = remove_if_present(&self.fs, &hint_path);
            let mut writing = self.writer();
            *writing.reserved = None;
            writing
        };
        #[cfg(test)]
        self.between(Phase::Reserved);
        // The copy is complete and durable before it takes a segment's name,
        // so the newest segment never holds more than one append that a
        // crash could tear. An empty one never does: once a write has
        // started a segment past it, nothing would remove it.
        // The segment the copy goes after takes no write once the offsets
        // are reserved, and must be durable before the copy is in the log.
        let before = segments.last().expect("there is always a segment");
        let copied = self
            .copy_live(&segments, base, &copy_path, &hint_path, &chosen)
            .and_then(|copied| {
                if let Some(copied) = &copied
                    && copied.written > 0
                {
                    self.sync_segment(&self.writer(), before)?;
                    self.fs.rename(&copy_path, &self.dir.join(log_name(base)))?;
                }
                Ok(copied)
            });
        let Copied {
            output,
            hint,
            written,
            moved,
            carried,
            carried_against,
            carried_past_x,
            dropped_delete,
        } = match copied {
            Ok(Some(copied)) if copied.written > 0 => copied,
            Ok(Some(Copied {
                output,
                hint,
                dropped_delete,
                ..
            })) => {
                drop((output, hint));
                drop(marked);
                let writing = discard();
                let active = self.active();
                if chosen.contains(&active.base) {
                    // Nothing was written after it, and it goes.
                    self.drop_active_hint(&writing, active.base);
                    self.roll(&writing, base)?;
                }
                drop(writing);
                return self.remove_cleaned(compacting, &chosen, None, dropped_delete);
            }
            Ok(None) => {
                drop(marked);
                drop(discard());
                return Ok(false);
            }
            Err(err) => {
                drop(marked);
                drop(discard());
                return Err(err);
            }
        };
        #[cfg(test)]
        self.between(Phase::Renamed);
        if let Err(err) = self.fs.sync_dir(&self.dir) {
            release();
            return Err(self.poison(err));
        }
        output.set_len_synced(written);
        output.add_dead(carried);
        output.set_carried(carried - carried_past_x, carried_against);
        output.set_carried_past_x(carried_past_x, base + written);
        let output = Arc::new(output);
        let listed = {
            let mut writing = self.writer();
            // Without a write since `choose`, the copy is the last segment
            // and takes the next ones, in place of the last if that was
            // empty and so had the same base.
            let mut next: Vec<_> = self
                .segments()
                .iter()
                .filter(|s| s.base != base)
                .cloned()
                .collect();
            let at = next.partition_point(|s| s.base < base);
            next.insert(at, Arc::clone(&output));
            // The copy's name is durable before the manifest lists it, and
            // the manifest no longer lists the cleaned segments before any
            // goes. Under the writer lock, so it lists every segment a write
            // started.
            let bases: Vec<u64> = next
                .iter()
                .map(|s| s.base)
                .filter(|base| !chosen.contains(base))
                .collect();
            *writing.reserved = None;
            marked.narrow(base + written);
            // A write that poisoned the store failed a directory fsync, and
            // Linux need not tell the copy's, so its name may not be
            // durable: the manifest must not list it. A write poisons the
            // store under the writer lock, so it has by now.
            self.writable()?;
            // What made the cleaned segments' records dead is in the index,
            // and must be durable before they go.
            self.sync_active(&writing)?;
            if let Err(err) = manifest::write(&self.fs, &self.dir, &bases) {
                return Err(self.poison(err));
            }
            // A write since `choose` started a segment past the copies, and
            // its roll sealed the last, so the copy is sealed and waits for
            // its parity. Without one, the copy takes the writes from the
            // last, which seals here, unless it goes: an empty one the copy
            // replaces, or one it cleans.
            if at + 1 == next.len() {
                let active = self.active();
                if active.base == base || chosen.contains(&active.base) {
                    self.drop_active_hint(&writing, active.base);
                } else {
                    self.seal(&writing, &active);
                }
            } else {
                self.queue_parity(&writing, &output);
            }
            self.replace_segments(&writing, next);
            self.segments()
        };
        #[cfg(test)]
        self.between(Phase::Copied);
        // Written only now: nothing orders writes to two files, and a hint
        // must never reach the disk before the copies it lists.
        let hinted = hint
            .finish(written)
            .and_then(|file| file.sync().map(|()| file))
            .map_err(Error::from)
            .and_then(|file| check_hint(&output, &file, moved.len()).map(|()| file));
        let hint_file = match hinted {
            Ok(file) => file,
            Err(err) => {
                // Without the hint's keys, the copies are pointed at by a
                // walk of the index, as `open` without the hint would read
                // them: newer than what they copy.
                let repointed = self.repoint_by_walk(&output, &moved, written - carried);
                drop(marked);
                repointed?;
                self.keep_cleaned(compacting, Some(&hint_path));
                return Err(err);
            }
        };
        let repointed = self.repoint(&output, &hint_file, &moved, written - carried);
        drop(marked);
        if let Err(err) = repointed {
            // Some keys may still point into the cleaned segments.
            self.keep_cleaned(compacting, None);
            return Err(err);
        }
        #[cfg(test)]
        self.between(Phase::Repointed);
        self.remove_cleaned(compacting, &chosen, Some(listed), dropped_delete)
    }

    /// Lists the segments a compaction cleaned again, since they stay in
    /// use, removes the copy's hint at `hint_path` if it is bad, and
    /// recounts the dead bytes, which the copies left unpointed add to.
    /// A recount that fails is owed to the next `writer_counted`.
    fn keep_cleaned(&self, compacting: &Compacting, hint_path: Option<&Path>) {
        {
            let _writing = self.writer();
            let kept: Vec<u64> = self.segments().iter().map(|s| s.base).collect();
            if let Err(unlisted) = manifest::write(&self.fs, &self.dir, &kept) {
                self.poison(unlisted);
            }
        }
        if let Some(hint_path) = hint_path {
            let _ = remove_if_present(&self.fs, hint_path);
        }
        if let Err(recount) = self.count_dead(compacting, &self.writer()) {
            self.owe_recount();
            log::warn!("dead bytes not recounted after a failed compaction: {recount}");
        }
    }

    /// Removes the `chosen` segments, whose live records are all in a copy
    /// if they had any. `listed` is the list as the manifest last had it
    /// without them, if it has since the compaction began.
    fn remove_cleaned(
        &self,
        compacting: &Compacting,
        chosen: &[u64],
        listed: Option<Segments<F::File>>,
        dropped_delete: bool,
    ) -> Result<bool, Error> {
        let segments = self.segments();
        // The index as published: a snapshot taken from now on reads the
        // list without them. Every live key in them is copied, unless an
        // entry points at no record the copy read. Production checks the
        // accounting instead, which reads no leaf; tests walk the index
        // too, without counting the leaves it reaches.
        #[cfg(test)]
        {
            let reached = crate::index::LEAVES.with(std::cell::Cell::get);
            // The list is taken after the index, so it holds every
            // segment the index points into.
            let tables = self.tables().clone();
            let segments = self.segments();
            tables.for_each(|_, _, entry| {
                if chosen.contains(&segments[segment_of(&segments, entry)?].base) {
                    return Err(Error::Corruption {
                        offset: entry.offset,
                        reason: CorruptionReason::IndexMismatch,
                    });
                }
                Ok(())
            })?;
            crate::index::LEAVES.with(|leaves| leaves.set(reached));
        }
        let kept = {
            // Out of the list in one step, so a write past `stop_percent`
            // does not wait for their removals.
            let writing = self.writer_counted(compacting);
            self.writable()?;
            // Their records are all dead once every live one is copied and
            // repointed.
            for segment in self.segments().iter().filter(|s| chosen.contains(&s.base)) {
                if segment.dead() != segment.len() {
                    return Err(Error::Corruption {
                        offset: segment.base,
                        reason: CorruptionReason::IndexMismatch,
                    });
                }
            }
            if listed.is_none() {
                // The first list without them: the copy held nothing.
                self.sync_active(&writing)?;
            }
            let kept: Vec<_> = self
                .segments()
                .iter()
                .filter(|s| !chosen.contains(&s.base))
                .cloned()
                .collect();
            // A segment started since would have listed them again.
            if listed.is_none_or(|listed| !Arc::ptr_eq(&listed, &self.segments())) {
                let bases: Vec<u64> = kept.iter().map(|s| s.base).collect();
                if let Err(err) = manifest::write(&self.fs, &self.dir, &bases) {
                    return Err(self.poison(err));
                }
            }
            self.replace_segments(&writing, kept.clone());
            kept
        };
        self.wake_stalled();
        #[cfg(test)]
        self.between(Phase::Unlisted);
        // A Delete left behind must not outlive the Set it hides, so then
        // each removal is made durable before the next, oldest first. Without
        // one, the removals may land in any order. A write that poisoned the
        // store meanwhile failed a directory fsync, and Linux need not tell
        // a later one on a new descriptor, so none of them is durable.
        // Under the writer lock: a write that failed a directory fsync
        // poisons the store before it lets go.
        let writable = || {
            let _writing = self.writer();
            self.writable()
        };
        for (i, &base) in chosen.iter().enumerate() {
            writable()?;
            let removed = remove_if_present(&self.fs, &self.dir.join(hint_name(base)))
                .and_then(|_| remove_parity(&self.fs, &self.dir, base))
                .and_then(|_| self.fs.remove(&self.dir.join(log_name(base))));
            if let Err(err) = removed {
                // Still there, so listed again, for a later compaction.
                let writing = self.writer();
                let recount = self.recount(&writing);
                let mut next = self.segments().to_vec();
                for segment in segments.iter().filter(|s| chosen[i..].contains(&s.base)) {
                    segment.set_dead(segment.len(), recount);
                    next.push(Arc::clone(segment));
                }
                next.sort_by_key(|s| s.base);
                self.replace_segments(&writing, next);
                return Err(err.into());
            }
            if (dropped_delete || i + 1 == chosen.len())
                && let Err(err) = self.fs.sync_dir(&self.dir)
            {
                return Err(self.poison(err));
            }
        }
        writable()?;
        // Only now: until every one is gone, a Delete they may hide a Set
        // in is still needed.
        for segment in &kept {
            segment.uncarry(chosen);
        }
        Ok(true)
    }

    /// Writes each live record of the `chosen` segments to a new segment at
    /// `copy_path`, based at `base`, and its key and lengths to a
    /// hint at `hint_path`, then a Delete record of each key that must stay
    /// deleted: it isn't live, and a kept segment older than one of its
    /// Delete records may hold a Set of it. Then fsyncs the copy. One
    /// buffered pass per segment: reading the dead records in between costs
    /// less than a positioned read per live one. `None` if the store is
    /// being dropped.
    fn copy_live(
        &self,
        segments: &[Arc<Segment<F::File>>],
        base: u64,
        copy_path: &Path,
        hint_path: &Path,
        chosen: &[u64],
    ) -> Result<Option<Copied<F::File>>, Error> {
        let output = create(&self.fs, copy_path, base)?;
        let hint_file = self.fs.open_or_create(hint_path)?;
        hint_file.set_len(0)?;
        let mut hint = hint::Writer::new(hint_file);
        let mut moved = Vec::new();
        let mut carry = BTreeSet::new();
        let mut carried_against = BTreeSet::new();
        // Carried only because a checkpoint may hold a Set they hide
        // (DESIGN 4.6).
        let mut past_x = BTreeSet::new();
        let x = self.durable_x();
        let mut dropped_delete = false;
        let mut buffer = Vec::new();
        let mut written = 0u64;
        // Where a version of the index taken after the reservation points
        // into the chosen segments, in order: a record is live if it is
        // here. Offsets are never reused, so a record dead in it stays
        // dead, and one live in it but overwritten since is copied, and
        // the copy is dead.
        let version = self.tables().clone();
        #[cfg(test)]
        let pointed = if by_walk() {
            // The list is taken after the version, so it holds the
            // segments writes started since the reservation too.
            live_by_walk(&self.segments(), chosen, &version)?
        } else {
            self.live_by_key(segments, chosen, &version)?
        };
        #[cfg(not(test))]
        let pointed = self.live_by_key(segments, chosen, &version)?;
        let mut next = 0;
        for input in segments.iter().filter(|s| chosen.contains(&s.base)) {
            let read = each_record(input, input.base, |read| {
                #[cfg(test)]
                self.between(Phase::Copying);
                if self.stopping() {
                    return Err(Stop::Closing);
                }
                match *read.op {
                    IndexOp::Set { .. } => {
                        while pointed.get(next).is_some_and(|&at| at < read.offset) {
                            next += 1;
                        }
                        if pointed.get(next) == Some(&read.offset) {
                            moved.push((read.offset, base + written + buffer.len() as u64));
                            let fields = Fields {
                                place: Place::Top,
                                ..read.header.fields()
                            };
                            hint.push(fields, read.stored_key())?;
                            move_header(read.header_bytes, base + written + buffer.len() as u64);
                            buffer.extend_from_slice(read.header_bytes);
                            buffer.extend_from_slice(read.payload);
                            if buffer.len() >= COMPACT_BUFFER {
                                output.write_all_at(&buffer, base + written)?;
                                written += buffer.len() as u64;
                                buffer.clear();
                            }
                        }
                    }
                    IndexOp::Delete { table, key } => {
                        // A dropped table's Sets are dead wherever they are:
                        // its Deletes have nothing to hide.
                        let (exists, live) = {
                            let tables = self.tables();
                            (tables.has(table), tables.entry(table, key)?.is_some())
                        };
                        if exists && !live {
                            let stored = read.stored_key();
                            let raw = (table, Box::<[u8]>::from(key));
                            let key = (table, Key::try_from(key).expect("a key"));
                            match self.kept_set_of(segments, chosen, input.base, stored)? {
                                Some(against) => {
                                    past_x.remove(&raw);
                                    carry.insert(key);
                                    carried_against.insert(against);
                                }
                                None if read.offset >= x => {
                                    if carry.insert(key) {
                                        past_x.insert(raw);
                                    }
                                }
                                None => dropped_delete = true,
                            }
                        }
                    }
                    IndexOp::Batch { .. } => {}
                }
                Ok(())
            });
            match read {
                Ok(()) => {}
                Err(Stop::Closing) => return Ok(None),
                Err(Stop::Failed(err)) => return Err(err),
            }
        }
        let mut carried = 0;
        let mut carried_past_x = 0;
        for (table, key) in carry {
            let only_past_x = past_x.contains(&(table, Box::<[u8]>::from(key.as_bytes())));
            let op = Op::Delete { table, key };
            hint.push(op.fields(), &op.stored_key())?;
            let at = buffer.len();
            let offset = base + written + at as u64;
            encode_op(&op, Place::Top, offset, &mut buffer);
            mark_synced(&mut buffer[at..], offset);
            carried += op.fields().record_len();
            if only_past_x {
                carried_past_x += op.fields().record_len();
            }
        }
        output.write_all_at(&buffer, base + written)?;
        written += buffer.len() as u64;
        output.file.sync()?;
        Ok(Some(Copied {
            output,
            hint,
            written,
            moved,
            carried,
            carried_against,
            carried_past_x,
            dropped_delete,
        }))
    }

    /// The base of the oldest segment older than `before` that is not being
    /// cleaned and may hold a Set record of `key`, which a Delete record of
    /// it at `before` would hide. Each such segment is sealed: the newest
    /// segment is never older than one being cleaned.
    fn kept_set_of(
        &self,
        segments: &[Arc<Segment<F::File>>],
        chosen: &[u64],
        before: u64,
        key: &[u8],
    ) -> Result<Option<u64>, Error> {
        for segment in segments
            .iter()
            .filter(|s| s.base < before && !chosen.contains(&s.base))
        {
            if self.sets_of(segment)?.may_hold(key) {
                return Ok(Some(segment.base));
            }
        }
        Ok(None)
    }

    /// The filter of the keys sealed `segment` holds a Set record for,
    /// built the first time it is asked for: from its hint and the records
    /// after it, or from all its records.
    fn sets_of<'s>(&self, segment: &'s Segment<F::File>) -> Result<&'s Filter, Error> {
        if let Some(filter) = segment.sets.get() {
            return Ok(filter);
        }
        let mut keys = Filter::builder();
        let from = match self.hinted_sets(segment, &mut |set| {
            keys.add(set.stored);
            Ok(())
        })? {
            Some(from) => from,
            None => {
                keys.clear();
                segment.base
            }
        };
        scanned_sets(segment, from, &mut |set| {
            keys.add(set.stored);
            Ok(())
        })?;
        Ok(segment.sets.get_or_init(|| keys.build()))
    }

    /// Calls `set` with each Set record sealed `segment`'s hint lists, and
    /// returns where the records past the hint start. `None` if it has no
    /// hint or the hint fails: then what `set` saw must be thrown away,
    /// and every record read.
    fn hinted_sets(
        &self,
        segment: &Segment<F::File>,
        set: &mut impl FnMut(SetAt<'_>) -> Result<(), Error>,
    ) -> Result<Option<u64>, Error> {
        let Ok(file) = self
            .fs
            .open_existing(&self.dir.join(hint_name(segment.base)))
        else {
            return Ok(None);
        };
        let mut failed = None;
        let hinted = hint::trailer(&file).and_then(|trailer| {
            if trailer.log_len > segment.len() {
                return Err(hint::Invalid::new(
                    "the segment is shorter than the hint says",
                ));
            }
            hint::read_entries(&file, trailer, |fields, stored, offset| {
                if fields.kind != Kind::Set || failed.is_some() {
                    return;
                }
                let (table, key) =
                    split_key(fields.in_table, stored).expect("read_entries checked it");
                let at = SetAt {
                    table,
                    key,
                    stored,
                    offset: segment.base + offset,
                };
                if let Err(err) = set(at) {
                    failed = Some(err);
                }
            })?;
            Ok(trailer.log_len)
        });
        if let Some(err) = failed {
            return Err(err);
        }
        match hinted {
            Ok(len) => Ok(Some(segment.base + len)),
            Err(hint::Invalid(why)) => {
                log::warn!(
                    "ignored the hint for the segment at {} ({why}); reading the segment instead",
                    segment.base
                );
                Ok(None)
            }
        }
    }

    /// The offsets, in order, of the Set records of the `chosen` segments
    /// that `tables` points at: their keys looked up in sorted batches,
    /// one descent for each leaf a batch reaches, from each segment's hint
    /// and the records past it, or from all its records.
    fn live_by_key(
        &self,
        segments: &[Arc<Segment<F::File>>],
        chosen: &[u64],
        tables: &Tables,
    ) -> Result<Vec<u64>, Error> {
        let mut lookups = Lookups {
            tables,
            batch: Vec::new(),
            live: Vec::new(),
        };
        for segment in segments.iter().filter(|s| chosen.contains(&s.base)) {
            lookups.flush()?;
            let mark = lookups.live.len();
            let hinted = self.hinted_sets(segment, &mut |set| {
                lookups.push(set.table, set.key, set.offset)
            })?;
            let from = match hinted {
                Some(from) => from,
                None => {
                    lookups.batch.clear();
                    lookups.live.truncate(mark);
                    segment.base
                }
            };
            scanned_sets(segment, from, &mut |set| {
                lookups.push(set.table, set.key, set.offset)
            })?;
        }
        lookups.flush()?;
        let mut live = lookups.live;
        live.sort_unstable();
        Ok(live)
    }

    /// Points each key `copy_live` copied at its copy in `output`, if it
    /// still points at the record it was copied from: offsets are never
    /// reused, so then no write has changed it since. The keys are read
    /// from `hint_file`, the copy's hint, beside `moved`, and repointed in
    /// sorted batches, `REPOINT_LEAVES` leaves at a time, publishing each
    /// run before the next, so a group of writes waits for one run at most.
    /// A record repointed is dead where it was. A copy left unpointed is
    /// dead: `copied` is the bytes of them all.
    fn repoint(
        &self,
        output: &Segment<F::File>,
        hint_file: &impl LogFile,
        moved: &[(u64, u64)],
        copied: u64,
    ) -> Result<(), Error> {
        #[cfg(test)]
        if by_walk() {
            return self.repoint_by_walk(output, moved, copied);
        }
        let segments = self.segments();
        let mut batch: BTreeMap<u32, Vec<Move>> = BTreeMap::new();
        let mut held = 0;
        let mut copies = moved.iter();
        let mut pointed = 0;
        let mut failed = None;
        let trailer = hint::trailer(hint_file).map_err(unreadable)?;
        hint::read_entries(hint_file, trailer, |fields, stored, at| {
            if fields.kind != Kind::Set || failed.is_some() {
                return;
            }
            let &(old, new) = copies.next().expect("check_hint counted them");
            debug_assert_eq!(at, new - output.base, "the hint and the copies disagree");
            let (table, key) = split_key(fields.in_table, stored).expect("read_entries checked it");
            batch
                .entry(table)
                .or_default()
                .push((Box::from(key), old, new));
            held += 1;
            if held == BY_KEY {
                held = 0;
                match self.repoint_batch(&segments, &mut batch) {
                    Ok(bytes) => pointed += bytes,
                    Err(err) => failed = Some(err),
                }
            }
        })
        .map_err(unreadable)?;
        if let Some(err) = failed {
            return Err(err);
        }
        pointed += self.repoint_batch(&segments, &mut batch)?;
        output.add_dead(copied - pointed);
        Ok(())
    }

    /// Repoints the keys of `batch`, each table's in key order, and returns
    /// the bytes of the records whose entries it moved.
    fn repoint_batch(
        &self,
        segments: &[Arc<Segment<F::File>>],
        batch: &mut BTreeMap<u32, Vec<Move>>,
    ) -> Result<u64, Error> {
        let mut pointed = 0;
        for (id, mut moves) in std::mem::take(batch) {
            moves.sort_unstable();
            let mut rest = &moves[..];
            while !rest.is_empty() {
                #[cfg(test)]
                self.between(Phase::Repointing);
                let mut tables = hold(&self.indexing);
                // A table dropped since has nothing to point at the copies.
                let Some(tree) = tables.tree(id) else {
                    break;
                };
                let mut tree = tree.clone();
                let mut died = Vec::new();
                let went = tree.repoint_sorted(rest, REPOINT_LEAVES, &mut |old, len| {
                    died.push((old, len));
                })?;
                if !died.is_empty() {
                    *tables.tree_mut(id).expect("held since") = tree;
                    self.publish(&tables);
                    for (old, len) in died {
                        self.died(segments, old, len);
                        pointed += len;
                    }
                }
                drop(tables);
                rest = &rest[went..];
            }
        }
        Ok(pointed)
    }

    /// `repoint`, walking the index in key order for entries at the old
    /// offsets, for a copy whose hint failed, which `repoint` reads the
    /// keys from.
    fn repoint_by_walk(
        &self,
        output: &Segment<F::File>,
        moved: &[(u64, u64)],
        copied: u64,
    ) -> Result<(), Error> {
        let segments = self.segments();
        let mut pointed = 0;
        let ids: Vec<u32> = hold(&self.indexing).trees().map(|(id, _)| id).collect();
        for id in ids {
            if hold(&self.indexing)
                .tree(id)
                .is_none_or(|tree| tree.len() == 0)
            {
                continue;
            }
            let mut after: Option<Box<[u8]>> = None;
            while !moved.is_empty() {
                #[cfg(test)]
                self.between(Phase::Repointing);
                let mut tables = hold(&self.indexing);
                let Some(tree) = tables.tree(id) else {
                    break;
                };
                let mut tree = tree.clone();
                let lower = after.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
                let mut died = Vec::new();
                let (next, bytes) =
                    tree.repoint(lower, REPOINT_LEAVES, moved, &mut |old, len| {
                        died.push((old, len));
                    })?;
                if bytes > 0 {
                    *tables.tree_mut(id).expect("held since") = tree;
                    self.publish(&tables);
                    for (old, len) in died {
                        self.died(&segments, old, len);
                    }
                }
                drop(tables);
                pointed += bytes;
                match next {
                    Some(key) => after = Some(key),
                    None => break,
                }
            }
        }
        output.add_dead(copied - pointed);
        Ok(())
    }

    /// Compacts if automatic compaction is on and due, cleaning the
    /// segments with the most dead bytes until it no longer would be, and
    /// returns whether it cleaned any. A recount a dropped table owes runs
    /// first, so what is due is judged from exact dead bytes. A failure is
    /// logged and turns automatic compaction off until the next open; it
    /// is returned only for `open`, which fails if it poisoned the store.
    /// After a write, the write has already succeeded.
    pub(super) fn compact_if_due(&self, compacting: &Compacting) -> Result<bool, Error> {
        let Some(auto) = self.auto_compact else {
            return Ok(false);
        };
        if self.auto_failed.load(Ordering::Relaxed) || self.writable().is_err() {
            return Ok(false);
        }
        if self.recount_owed.load(Ordering::Acquire) {
            drop(self.writer_counted(compacting));
        }
        let choose = |segments: &[Arc<Segment<F::File>>]| {
            let sizes: Vec<SegmentSize> = segments
                .iter()
                .map(|s| SegmentSize {
                    base: s.base,
                    len: s.len(),
                    dead: s.reclaimable(),
                })
                .collect();
            deadest(&sizes, auto)
        };
        self.clean(compacting, choose).inspect_err(|err| {
            self.auto_failed.store(true, Ordering::Relaxed);
            log::warn!("automatic compaction failed, off until the next open: {err}");
        })
    }
}
