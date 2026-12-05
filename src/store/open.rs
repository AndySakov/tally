//! What `open` does before the store exists: opening the segments and
//! building the index from hints and scans (DESIGN.md, Recovery).

use std::collections::BTreeMap;
use std::io::{self, ErrorKind, Read};
use std::mem;
use std::path::{Path, PathBuf};

use super::tables::Indexes;
use super::{
    LOG_FILE_NAME, hint_not_written, push_entry, remove_if_present,
    repair::copy_to_end,
    scan::{Scan, WINDOW, Window, applying, scan, scan_each, threads_for},
};
use crate::fs::{Fs, LogFile};
use crate::hint;
use crate::index::{Entry, OnDisk, Tree};
use crate::manifest::{self, NEW_MANIFEST_NAME};
use crate::record::{Kind, split_key};
use crate::segment::{
    FILE_HEADER_LEN, FileHeader, Segment, active_hint_name, check_file_header, hint_name, log_name,
    parse_active_hint_name, parse_compact_name, parse_hint_name, parse_log_name, parse_parity_name,
    parse_restore_name, start_file,
};
use crate::{CorruptionReason, Error, UnsupportedReason};

/// Opens every segment in `dir`, in log order, after removing hints and
/// parity whose segment is gone, copies a compaction or a restore left
/// unfinished, a manifest never renamed in, and the hints of active
/// segments, which have no trailer.
/// Refuses a directory another version of tally wrote, a segment the
/// manifest lists that is gone, and segments that overlap.
/// A newest segment whose header a crash cut short is started again: no
/// record was written to it before its header was fsynced.
pub(super) fn open_segments<F: Fs>(fs: &F, dir: &Path) -> Result<Opened<F::File>, NotOpened> {
    let names = fs.list(dir)?;
    if names.iter().any(|n| n == LOG_FILE_NAME) {
        return Err(Error::Unsupported {
            offset: 0,
            reason: UnsupportedReason::OtherFormat,
        }
        .into());
    }
    let mut bases: Vec<u64> = names.iter().filter_map(|n| parse_log_name(n)).collect();
    bases.sort_unstable();
    let listed = manifest::read(fs, dir)?;
    if let Some(&missing) = listed
        .iter()
        .flatten()
        .find(|base| bases.binary_search(base).is_err())
    {
        return Err(Error::Corruption {
            offset: missing,
            reason: CorruptionReason::SegmentMissing,
        }
        .into());
    }
    let mut changed = false;
    for name in names.iter().filter(|n| parse_active_hint_name(n).is_some()) {
        fs.remove(&dir.join(name))?;
    }
    for name in &names {
        let gone = |base: u64| bases.binary_search(&base).is_err();
        let orphan =
            parse_hint_name(name).is_some_and(gone) || parse_parity_name(name).is_some_and(gone);
        let unfinished = parse_compact_name(name).is_some() || parse_restore_name(name).is_some();
        if orphan || unfinished || name == NEW_MANIFEST_NAME {
            fs.remove(&dir.join(name))?;
            changed = true;
        }
    }
    if changed {
        fs.sync_dir(dir)?;
    }
    let mut segments: Vec<Segment<F::File>> = Vec::with_capacity(bases.len());
    for (i, &base) in bases.iter().enumerate() {
        let file = fs.open_existing(&dir.join(log_name(base)))?;
        let corrupt = |reason| {
            NotOpened::from(Error::Corruption {
                offset: base,
                reason,
            })
        };
        let header =
            check_file_header(&file, base).map_err(|err| NotOpened::UnreadableHeader(base, err))?;
        match header {
            FileHeader::Valid => {}
            FileHeader::Torn if i + 1 == bases.len() => start_file(&file, base)?,
            FileHeader::Torn => return Err(corrupt(CorruptionReason::CutShort)),
            FileHeader::Damaged => return Err(corrupt(CorruptionReason::SegmentHeader)),
            FileHeader::Foreign => {
                return Err(Error::Unsupported {
                    offset: base,
                    reason: UnsupportedReason::OtherFormat,
                }
                .into());
            }
        }
        if let Some(before) = segments.last()
            && before.end() > base
        {
            return Err(corrupt(CorruptionReason::SegmentsOverlap));
        }
        let len = file.size()? - FILE_HEADER_LEN;
        segments.push(Segment::new(base, file, len));
    }
    Ok(Opened {
        segments,
        listed: listed.as_deref() == Some(&bases[..]),
    })
}

/// Why `open_segments` failed. `open` reports either as its `Error`.
pub(super) enum NotOpened {
    /// The file header of the segment at this base failed to read.
    UnreadableHeader(u64, io::Error),
    Failed(Error),
}

impl From<Error> for NotOpened {
    fn from(err: Error) -> NotOpened {
        NotOpened::Failed(err)
    }
}

impl From<io::Error> for NotOpened {
    fn from(err: io::Error) -> NotOpened {
        NotOpened::Failed(err.into())
    }
}

impl From<NotOpened> for Error {
    fn from(err: NotOpened) -> Error {
        match err {
            NotOpened::UnreadableHeader(_, err) => err.into(),
            NotOpened::Failed(err) => err,
        }
    }
}

pub(super) struct Opened<L> {
    pub(super) segments: Vec<Segment<L>>,
    /// Whether the manifest lists exactly these segments.
    pub(super) listed: bool,
}

/// Builds the index from every segment in order: from its hint and the
/// records after it, or from all its records. Truncates a torn tail of the
/// newest segment; in any other, one is `CutShort` corruption. A hint that
/// can't be used is logged, removed for good, and the whole index built
/// again without it, since what it put in the index can't be told apart.
/// Also returns the newest segment's hint so far, for writes to go on with,
/// if it had none and was read whole.
pub(super) fn load<F: Fs>(
    fs: &F,
    dir: &Path,
    segments: &mut [Segment<F::File>],
    spill_at: usize,
) -> Result<(Indexes, ActiveHint<F::File>), Error> {
    loop {
        match try_load(fs, dir, segments, spill_at)? {
            Loaded::Index(index, active) => return Ok((index, active.map(|hint| *hint))),
            Loaded::BadHint(base, hint::Invalid(why)) => {
                log::warn!(
                    "ignored the hint for the segment at {base} ({why}); reading the segment instead"
                );
                fs.remove(&dir.join(hint_name(base)))?;
                fs.sync_dir(dir)?;
            }
        }
    }
}

type ActiveHint<L> = Option<hint::Writer<L>>;

enum Loaded<L: LogFile> {
    /// With the newest segment's hint, if it is streamed.
    Index(Indexes, Option<Box<hint::Writer<L>>>),
    /// The hint of the segment at this base can't be used.
    BadHint(u64, hint::Invalid),
}

fn try_load<F: Fs>(
    fs: &F,
    dir: &Path,
    segments: &mut [Segment<F::File>],
    spill_at: usize,
) -> Result<Loaded<F::File>, Error> {
    let mut hints = Vec::with_capacity(segments.len());
    for segment in segments.iter() {
        let hint = match fs.open_existing(&dir.join(hint_name(segment.base))) {
            Ok(file) => match hint::trailer(&file) {
                Ok(trailer) => Some((file, trailer)),
                Err(invalid) => return Ok(Loaded::BadHint(segment.base, invalid)),
            },
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };
        hints.push(hint);
    }
    let mut index = Indexes::new();
    let newest = segments.len() - 1;
    let mut active = None;
    for (i, (segment, hint)) in segments.iter_mut().zip(hints).enumerate() {
        let (hinted, tail) = match &hint {
            Some((file, trailer)) => {
                match read_hint(
                    file,
                    *trailer,
                    segment,
                    &mut index,
                    WINDOW,
                    threads_for(trailer.count, PARALLEL_FROM),
                ) {
                    // Its checksum matched: records it lists are gone.
                    Ok((hinted, _)) if hinted > segment.end() => {
                        return Err(Error::Corruption {
                            offset: segment.end(),
                            reason: CorruptionReason::CutShort,
                        });
                    }
                    Ok((hinted, tail)) => (hinted, Some(tail)),
                    Err(invalid) => return Ok(Loaded::BadHint(segment.base, invalid)),
                }
            }
            None => (segment.base, None),
        };
        let len = segment.end();
        // A sealed segment never changes, so a hint for all of it stays
        // valid. Not fsynced: a hint that didn't land whole fails its
        // checksum, and the next open removes it and reads the segment.
        // The newest one's goes on with the writes, until it seals.
        let mut writer = None;
        if i == newest && hint.is_none() {
            writer = Some(hint::Writer::unfiled(spill_at));
        } else if i < newest && hinted < len {
            let opened = match (hint, tail) {
                (Some((file, _)), Some(tail)) => hint::Writer::extend(file, tail),
                _ => fs
                    .open_or_create(&dir.join(hint_name(segment.base)))
                    .map(hint::Writer::new),
            };
            match opened {
                Ok(opened) => writer = Some(opened),
                Err(err) => hint_not_written(segment.base, &err),
            }
        }
        let scanned = scan(
            &*segment,
            &mut index,
            hinted,
            len,
            i == newest,
            &mut |read| {
                if let Some(hint) = &mut writer
                    && let Err(err) = push_entry(
                        fs,
                        dir,
                        segment.base,
                        hint,
                        read.header.fields(),
                        read.stored_key(),
                    )
                {
                    hint_not_written(segment.base, &err);
                    if i == newest && hint.has_file() {
                        let _ = remove_if_present(fs, &dir.join(active_hint_name(segment.base)));
                    }
                    writer = None;
                }
                Ok(())
            },
        )?;
        let end = scanned.end;
        match writer.take() {
            Some(hint) if end == len => {
                if i == newest {
                    active = Some(Box::new(hint));
                } else if let Err(err) = hint.finish(len - segment.base) {
                    hint_not_written(segment.base, &err);
                }
            }
            // The rest of the segment is torn: its records are read again.
            Some(hint) if hint.has_file() => {
                let _ = remove_if_present(fs, &dir.join(active_hint_name(segment.base)));
            }
            _ => {}
        }
        cut_torn(fs, dir, segment, scanned, len)?;
    }
    Ok(Loaded::Index(index, active))
}

/// Truncates `segment` where `scanned` says its records end, if short of
/// `len`, saving what it cuts.
fn cut_torn<F: Fs>(
    fs: &F,
    dir: &Path,
    segment: &mut Segment<F::File>,
    scanned: Scan,
    len: u64,
) -> Result<(), Error> {
    let end = scanned.end;
    if end == len {
        return Ok(());
    }
    let saved = save_torn(fs, dir, &*segment, end, len)?;
    segment.set_len(end)?;
    segment.file.sync()?;
    segment.set_len_synced(end - segment.base);
    let dropped = match scanned.dropped {
        0 => String::new(),
        n => format!(", with {n} valid records written after it that were never synced"),
    };
    match saved {
        Some(path) => log::warn!(
            "truncated a torn tail at offset {end}: moved {} bytes to {}{dropped}",
            len - end,
            path.display()
        ),
        None => log::warn!(
            "truncated a torn tail at offset {end}: dropped {} zero bytes",
            len - end
        ),
    }
    Ok(())
}

/// Every table's tree once `replay` brought it up to the log's end, and
/// the newest segment's hint so far.
pub(super) type Replayed<L> = (BTreeMap<u32, Tree>, ActiveHint<L>, Live);

/// Each segment's live bytes, by base: a checkpoint's, kept exact as
/// replay changes entries (DESIGN 4.5), so open reads no leaf to count
/// them. Signed, since a change may be seen before what it undoes.
pub(super) struct Live(BTreeMap<u64, i64>);

impl Live {
    fn change(&mut self, offset: u64, bytes: i64) {
        if let Some((_, live)) = self.0.range_mut(..=offset).next_back() {
            *live += bytes;
        }
    }

    /// The entries of a table dropped since the checkpoint are dead.
    pub(super) fn drop_tree(&mut self, tree: &Tree) -> Result<(), Error> {
        tree.for_each(|_, entry| {
            self.change(entry.offset, -(entry.record_len() as i64));
            Ok(())
        })
    }

    /// Each of `segments`' dead bytes, or why the index doesn't fit: a
    /// segment with more live bytes than it holds, or one that is gone
    /// with any.
    pub(super) fn dead<L>(self, segments: &[Segment<L>]) -> Result<Vec<u64>, Unfit> {
        let mut dead = Vec::with_capacity(segments.len());
        for (base, live) in self.0 {
            let held = segments
                .binary_search_by_key(&base, |s| s.base)
                .map_or(0, |at| segments[at].len());
            match u64::try_from(live) {
                Ok(live) if live <= held => {
                    if segments.binary_search_by_key(&base, |s| s.base).is_ok() {
                        dead.push(held - live);
                    }
                }
                _ => {
                    return Err(Unfit(format!(
                        "the segment at {base} would hold {live} live bytes of {held}"
                    )));
                }
            }
        }
        Ok(dead)
    }
}

/// Why `replay` gave a checkpoint up: `open` removes `tally.index` and
/// builds the index from the log.
pub(super) struct Unfit(pub(super) String);

/// Brings the trees of checkpoint `found` up to the log's end (DESIGN
/// 4.3, 4.4): a record at or past its `end` is applied; a copy of its
/// unrepointed reservation moves its key only if the key points below the
/// reservation's base; any other record below `end` is in the trees
/// already. Reads each segment from `found.x`, and the newest from its
/// base for its hint, as `load` does. Truncates a torn tail of the newest
/// segment. Gives the checkpoint up if the log no longer holds what it
/// points at: a segment of another length than it recorded, or
/// a log end short of the one it reflects. `open` then checks that no
/// entry points outside the log.
pub(super) fn replay<F: Fs>(
    fs: &F,
    dir: &Path,
    segments: &mut [Segment<F::File>],
    spill_at: usize,
    found: OnDisk,
) -> Result<Result<Replayed<F::File>, Unfit>, Error> {
    let recorded = found.segments.len();
    for (i, &(base, len, _)) in found.segments.iter().enumerate() {
        if let Ok(at) = segments.binary_search_by_key(&base, |s| s.base) {
            let now = segments[at].len();
            if now < len || (now != len && i + 1 < recorded) {
                return Ok(Err(Unfit(format!(
                    "the segment at {base} is {now} bytes long, not the {len} it recorded"
                ))));
            }
        }
    }
    let (x, end) = (found.x, found.end);
    let copies = found.unrepointed.as_ref().map(|u| (u.0, u.1));
    // The copy segment's own count took copies as live before anything
    // pointed at them: it is counted again from what replay keeps.
    let mut live: BTreeMap<u64, i64> = segments.iter().map(|s| (s.base, 0)).collect();
    for &(base, _, recorded) in &found.segments {
        live.insert(base, recorded as i64);
    }
    if let Some((base, _)) = copies {
        live.insert(base, 0);
    }
    let mut live = Live(live);
    let mut trees: BTreeMap<u32, Tree> = found.trees.into_iter().collect();
    let fresh = trees.get(&0).expect("a checkpoint holds table 0").fresh();
    let len = |entry: &Entry| entry.record_len() as i64;
    let mut apply = |offset: u64, table: u32, key: &[u8], entry: Option<Entry>| {
        let offset = entry.map_or(offset, |e| e.offset);
        if let Some((base, copies_end)) = copies
            && (base..copies_end).contains(&offset)
        {
            let (Some(entry), Some(tree)) = (entry, trees.get_mut(&table)) else {
                return Ok(());
            };
            if let Some(now) = tree.get(key)?
                && now.offset < base
            {
                tree.insert(key, entry)?;
                live.change(now.offset, -len(&now));
                live.change(entry.offset, len(&entry));
            }
            return Ok(());
        }
        if offset < end {
            if let Some((base, _)) = copies
                && let Some(entry) = entry
                && live.0.range(..=offset).next_back().map(|(b, _)| *b) == Some(base)
                && let Some(tree) = trees.get(&table)
                && tree.get(key)? == Some(entry)
            {
                live.change(offset, len(&entry));
            }
            return Ok(());
        }
        let tree = trees.entry(table).or_insert_with(|| fresh.clone());
        let old = match entry {
            Some(entry) => {
                live.change(entry.offset, len(&entry));
                tree.insert(key, entry)?
            }
            None => tree.remove(key)?,
        };
        if let Some(old) = old {
            live.change(old.offset, -len(&old));
        }
        Ok(())
    };
    let newest = segments.len() - 1;
    let mut active = None;
    for (i, segment) in segments.iter_mut().enumerate() {
        let len = segment.end();
        let mut writer = None;
        if i == newest {
            match fs.open_existing(&dir.join(hint_name(segment.base))) {
                Ok(_) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => {
                    writer = Some(hint::Writer::unfiled(spill_at));
                }
                Err(err) => return Err(err.into()),
            }
        } else if len <= x {
            continue;
        }
        let start = if writer.is_some() {
            segment.base
        } else {
            segment.base.max(x)
        };
        let scanned = scan_each(
            &*segment,
            start,
            len,
            i == newest,
            &mut apply,
            &mut |read| {
                if let Some(hint) = &mut writer
                    && let Err(err) = push_entry(
                        fs,
                        dir,
                        segment.base,
                        hint,
                        read.header.fields(),
                        read.stored_key(),
                    )
                {
                    hint_not_written(segment.base, &err);
                    if hint.has_file() {
                        let _ = remove_if_present(fs, &dir.join(active_hint_name(segment.base)));
                    }
                    writer = None;
                }
                Ok(())
            },
        )?;
        match writer.take() {
            Some(hint) if scanned.end == len => active = Some(hint),
            Some(hint) if hint.has_file() => {
                let _ = remove_if_present(fs, &dir.join(active_hint_name(segment.base)));
            }
            _ => {}
        }
        cut_torn(fs, dir, segment, scanned, len)?;
    }
    let log_end = segments.last().expect("there is always a segment").end();
    if log_end < end {
        return Ok(Err(Unfit(format!(
            "the log ends at {log_end}, before the {end} it reflects"
        ))));
    }
    Ok(Ok((trees, active, live)))
}

/// Hints with fewer Set entries than this are read on one thread.
const PARALLEL_FROM: u64 = 100_000;

/// Applies the records `segment`'s hint `file`, whose trailer is
/// `trailer`, describes to `index`, in order, `window` at a time, by
/// `threads` threads while this one reads on, or by this one alone.
/// Returns the log offset the hint covers to, and where to extend it from.
/// On `Err`, what it applied must be thrown away.
pub(super) fn read_hint<L: LogFile>(
    file: &impl LogFile,
    trailer: hint::Trailer,
    segment: &Segment<L>,
    index: &mut Indexes,
    window: usize,
    threads: usize,
) -> Result<(u64, hint::Tail), hint::Invalid> {
    let base = segment.base;
    let tail = applying(index, threads, |sent| {
        let mut changes = Window::default();
        let tail = hint::read_entries(file, trailer, |fields, key, offset| {
            let entry = match fields.kind {
                Kind::Set => Some(Entry::new(base + offset, fields)),
                Kind::Delete => None,
                Kind::Batch => return,
            };
            let (table, key) = split_key(fields.in_table, key).expect("read_entries checked it");
            changes.push(table, key, entry);
            if changes.len() == window {
                sent(mem::take(&mut changes));
            }
        });
        sent(changes);
        tail
    })?;
    Ok((base + trailer.log_len, tail))
}

/// Saves `file`'s bytes from `offset` to `len` to a side file named for
/// where they were and their CRC32C, fsynced with its name, unless every
/// one is zero. A rerun after a crash rewrites the same file, and a later
/// torn tail at the same offset gets its own.
fn save_torn<F: Fs>(
    fs: &F,
    dir: &Path,
    file: &impl LogFile,
    offset: u64,
    len: u64,
) -> Result<Option<PathBuf>, Error> {
    let mut checksum = 0u32;
    let mut zeros = true;
    let mut chunk = vec![0u8; 64 * 1024];
    let mut reader = file.reader_at(offset).take(len - offset);
    loop {
        let n = match reader.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        };
        zeros &= chunk[..n].iter().all(|&b| b == 0);
        checksum = crc32c::crc32c_append(checksum, &chunk[..n]);
    }
    if zeros {
        return Ok(None);
    }
    let path = dir.join(format!("{LOG_FILE_NAME}.torn-{offset}-{checksum:08x}"));
    let side = fs.open_or_create(&path)?;
    side.set_len(0)?;
    copy_to_end(file.reader_at(offset).take(len - offset), &side)?;
    side.sync()?;
    fs.sync_dir(dir)?;
    Ok(Some(path))
}
