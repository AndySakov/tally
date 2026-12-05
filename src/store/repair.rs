//! `repair` (DESIGN.md, Recovery).

use std::io::{self, ErrorKind, Read};
use std::ops::Range;
use std::path::{Path, PathBuf};

use super::checkpoint::INDEX_FILE_NAME;
use super::{
    Cut, LOCK_FILE_NAME, LOG_FILE_NAME, Repaired, SideFile, Store, lock,
    open::{NotOpened, open_segments},
    remove_if_present,
    scan::{Scanned, scan, scan_into},
    tables::Indexes,
};
use crate::fs::{Fs, LogFile};
use crate::hint;
use crate::parity;
use crate::record::IndexOp;
use crate::segment::{
    FILE_HEADER_LEN, FileHeader, Segment, check_file_header, compact_name, create, hint_name,
    log_name, parity_name, restore_name,
};
use crate::{CorruptionReason, Error};

/// The blocks of a segment's file `repair` reads, and fills with zeros if
/// the read fails.
const BLOCK: u64 = 4096;

/// Reads `buf.len()` bytes of `file` at `at`, or fills `buf` with zeros
/// and returns false if they fail to read.
fn read_or_zeros(file: &impl LogFile, buf: &mut [u8], at: u64) -> bool {
    let read = file.read_exact_at(buf, at).is_ok();
    if !read {
        buf.fill(0);
    }
    read
}

/// The blocks of the `n` bytes `repair` moves, in side-file offsets, when
/// the first is at `file_offset` in its file: the file's 4 KiB blocks, so
/// the first can be short.
fn blocks(n: u64, file_offset: u64) -> impl Iterator<Item = Range<u64>> {
    let first = BLOCK - file_offset % BLOCK;
    std::iter::successors((n > 0).then(|| 0..first.min(n)), move |block| {
        (block.end < n).then(|| block.end..(block.end + BLOCK).min(n))
    })
}

/// Whether `side` holds a prefix of what `copy_readable` writes for the
/// `bytes` of `file`, as a repair that crashed partway through copying
/// them leaves it: each byte is the one it copies, or zero where that
/// write never landed.
fn starts_tail(
    side: &impl LogFile,
    file: &impl LogFile,
    bytes: &Range<u64>,
    file_offset: u64,
) -> io::Result<bool> {
    let side_len = side.size()?;
    if side_len > bytes.end - bytes.start {
        return Ok(false);
    }
    let mut ours = vec![0u8; BLOCK as usize];
    let mut theirs = vec![0u8; BLOCK as usize];
    for block in blocks(bytes.end - bytes.start, file_offset) {
        if block.start >= side_len {
            break;
        }
        let ours = &mut ours[..(block.end.min(side_len) - block.start) as usize];
        side.read_exact_at(ours, block.start)?;
        let theirs = &mut theirs[..(block.end - block.start) as usize];
        read_or_zeros(file, theirs, bytes.start + block.start);
        if ours
            .iter()
            .zip(&*theirs)
            .any(|(&ours, &theirs)| ours != 0 && ours != theirs)
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Appends the `bytes` of `file`, the first at `file_offset` in it, to the
/// empty `side`, a block at a time, with zeros for each block that fails
/// to read, and returns where in `side` those are.
fn copy_readable(
    file: &impl LogFile,
    bytes: &Range<u64>,
    file_offset: u64,
    side: &impl LogFile,
) -> io::Result<Vec<Range<u64>>> {
    let mut buf = vec![0u8; BLOCK as usize];
    let mut unreadable: Vec<Range<u64>> = Vec::new();
    for block in blocks(bytes.end - bytes.start, file_offset) {
        let buf = &mut buf[..(block.end - block.start) as usize];
        if !read_or_zeros(file, buf, bytes.start + block.start) {
            match unreadable.last_mut() {
                Some(last) if last.end == block.start => last.end = block.end,
                _ => unreadable.push(block.clone()),
            }
        }
        side.write_all_at(buf, block.start)?;
    }
    Ok(unreadable)
}

/// Appends everything `reader` yields to `file`, in chunks.
pub(super) fn copy_to_end(mut reader: impl Read, file: &impl LogFile) -> io::Result<()> {
    let mut chunk = vec![0u8; 64 * 1024];
    let mut end = file.size()?;
    loop {
        match reader.read(&mut chunk) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                file.write_all_at(&chunk[..n], end)?;
                end += n as u64;
            }
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Err(err) => return Err(err),
        }
    }
}

/// Where the record or batch a scan reads next starts, from the records it
/// has shown: an I/O error falls in it.
struct Reading {
    at: u64,
    batch_end: u64,
}

impl Reading {
    fn from(at: u64) -> Reading {
        Reading { at, batch_end: 0 }
    }

    fn saw(&mut self, scanned: &Scanned) {
        let end = scanned.offset + scanned.header.record_len();
        match *scanned.op {
            IndexOp::Batch { body_len } if body_len > 0 => {
                self.at = scanned.offset;
                self.batch_end = end + body_len;
            }
            _ if end >= self.batch_end => self.at = end,
            _ => {}
        }
    }
}

/// Where the damage is in `file` from `start`, where a scan's read failed,
/// to `len`: read again unbuffered, each header and payload in a read of
/// its own, so that it is the first record or batch with a byte that fails
/// to read, not the first one a larger read reached. `None` if it all
/// reads.
fn damage_after_a_failed_read(
    file: &impl LogFile,
    start: u64,
    len: u64,
) -> Result<Option<u64>, Error> {
    let mut reading = Reading::from(start);
    match scan_into(file, start, len, 1, &mut |_, _, _| {}, &mut |scanned| {
        reading.saw(&scanned);
        Ok(())
    }) {
        Ok(()) => Ok(None),
        Err(Error::Corruption { offset, .. }) => Ok(Some(offset)),
        Err(Error::Io(_)) => Ok(Some(reading.at)),
        Err(err) => Err(err),
    }
}

/// Where `repair` saves the bytes from log offset `offset`.
fn corrupt_name(dir: &Path, offset: u64) -> PathBuf {
    dir.join(format!("{LOG_FILE_NAME}.corrupt-{offset}"))
}

/// Copies the `bytes` of `file`, the first at `file_offset` in its file, to
/// `side_file`, fsyncs it, removes the hint and the parity of the segment
/// at `base`, and fsyncs the directory, so the bytes are durable outside the
/// log before they leave it, and no parity describes the segment once it
/// changes. Returns where in `side_file` the bytes that failed to read are,
/// as zeros.
fn move_aside<F: Fs>(
    fs: &F,
    dir: &Path,
    side_file: &Path,
    file: &impl LogFile,
    bytes: Range<u64>,
    file_offset: u64,
    base: u64,
) -> Result<Vec<Range<u64>>, Error> {
    let side = match fs.open_existing(side_file) {
        Ok(existing) => {
            if !starts_tail(&existing, file, &bytes, file_offset)? {
                return Err(Error::SideFileExists(side_file.to_path_buf()));
            }
            existing
        }
        Err(err) if err.kind() == ErrorKind::NotFound => fs.open_or_create(side_file)?,
        Err(err) => return Err(err.into()),
    };
    side.set_len(0)?;
    let unreadable = copy_readable(file, &bytes, file_offset, &side)?;
    side.sync()?;
    remove_if_present(fs, &dir.join(hint_name(base)))?;
    remove_if_present(fs, &dir.join(parity_name(base)))?;
    fs.sync_dir(dir)?;
    Ok(unreadable)
}

/// Repairs a segment at `base` whose file header is damaged, fails to read,
/// or is cut short in a sealed segment: none of its records can be trusted
/// at the offsets they claim. The whole file, header included, goes to the
/// side file, and an empty segment is renamed into its place.
fn repair_file_header<F: Fs>(fs: &F, dir: &Path, base: u64) -> Result<Cut, Error> {
    let path = dir.join(log_name(base));
    let file = fs.open_existing(&path)?;
    let len = file.size()?;
    let side_file = corrupt_name(dir, base);
    let unreadable = move_aside(fs, dir, &side_file, &file, 0..len, 0, base)?;
    if !unreadable.is_empty() {
        log::warn!(
            "repair could not read bytes {unreadable:?} of {}: saved them as zeros in {}",
            path.display(),
            side_file.display()
        );
    }
    let empty = dir.join(compact_name(base));
    create(fs, &empty, base)?;
    fs.rename(&empty, &path)?;
    fs.sync_dir(dir)?;
    Ok(Cut {
        offset: base,
        dropped: len,
        side_file: Some(SideFile {
            path: side_file,
            unreadable,
        }),
    })
}

/// What parity did for one segment.
#[derive(Default)]
struct Protected {
    /// The log offsets restored.
    restored: Vec<Range<u64>>,
    /// The bytes its parity says the segment's file had past where it now
    /// ends, if parity could not give them back.
    lost: u64,
}

/// Restores what it can of the segment at `base` from its parity, if it
/// has parity that can be used: every block that fails to read, lies past
/// the file's end or fails its CRC32C, in a row that has no more such
/// blocks than parity blocks. The result is written to a new file and
/// fsynced, and replaces the segment only once its records check over
/// every restored block, and, if every block was restored, its CRC-64 is
/// the file's: bytes that have not been checked are never put in place.
/// Parity with damaged blocks of its own is removed if the segment is
/// then intact, for `open` to write again.
fn restore_from_parity<F: Fs>(fs: &F, dir: &Path, base: u64) -> Result<Protected, Error> {
    let path = dir.join(log_name(base));
    let parity_path = dir.join(parity_name(base));
    let file = fs.open_existing(&path)?;
    let size = file.size()?;
    let parity = match fs.open_existing(&parity_path) {
        Ok(parity) => parity,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(Protected::default()),
        Err(err) => return Err(err.into()),
    };
    // Parity `open` would remove: it can't say what the segment was.
    let Ok(parity) = parity::read(parity, base) else {
        return Ok(Protected::default());
    };
    let file_len = parity.shape.file_len;
    if file_len < size {
        return Ok(Protected::default());
    }
    let lost = file_len - size;
    let found = parity.restore(&file);
    if found.blocks.is_empty() {
        if !found.damaged_data && found.damaged_parity {
            log::warn!(
                "removed the damaged parity of the segment at {base}; the next open writes it"
            );
            fs.remove(&parity_path)?;
            fs.sync_dir(dir)?;
        }
        return Ok(Protected {
            restored: Vec::new(),
            lost,
        });
    }
    let restore_path = dir.join(restore_name(base));
    let restored_file = fs.open_or_create(&restore_path)?;
    restored_file.set_len(0)?;
    let written = parity.write_restored(&file, &found.blocks, &restored_file)?;
    if written == parity::Written::Unreadable {
        log::warn!(
            "a block of the segment at {base} fails to read and its parity cannot restore it; moving the damage aside instead"
        );
        fs.remove(&restore_path)?;
        return Ok(Protected {
            restored: Vec::new(),
            lost,
        });
    }
    restored_file.sync()?;
    let ranges = parity::block_ranges(found.blocks.keys().copied(), file_len);
    let whole = written == parity::Written::Exact;
    if !(whole || found.lost) || !checks(restored_file, base, file_len, &ranges)? {
        log::warn!(
            "the blocks restored for the segment at {base} from its parity do not check; moving the damage aside instead"
        );
        fs.remove(&restore_path)?;
        return Ok(Protected {
            restored: Vec::new(),
            lost,
        });
    }
    fs.rename(&restore_path, &path)?;
    if found.damaged_parity && !found.lost {
        fs.remove(&parity_path)?;
    }
    fs.sync_dir(dir)?;
    log::warn!(
        "restored {} blocks of the segment at {base} from its parity",
        found.blocks.len()
    );
    let in_log = |at: u64| base + at.max(FILE_HEADER_LEN) - FILE_HEADER_LEN;
    Ok(Protected {
        restored: ranges
            .iter()
            .map(|r| in_log(r.start)..in_log(r.end))
            .collect(),
        lost: 0,
    })
}

/// Whether `file`, a segment file at `base` of `file_len` bytes, has a
/// valid file header and records that check from its start to past the
/// end of every one of `ranges`, in file offsets.
fn checks(
    file: impl LogFile,
    base: u64,
    file_len: u64,
    ranges: &[Range<u64>],
) -> Result<bool, Error> {
    if check_file_header(&file, base)? != FileHeader::Valid {
        return Ok(false);
    }
    let segment = Segment::new(base, file, file_len - FILE_HEADER_LEN);
    let checked_to = match scan_into(
        &segment,
        base,
        segment.end(),
        1 << 20,
        &mut |_, _, _| {},
        &mut |_| Ok(()),
    ) {
        Ok(()) => file_len,
        Err(Error::Corruption { offset, .. } | Error::Unsupported { offset, .. }) => {
            offset - base + FILE_HEADER_LEN
        }
        Err(_) => return Ok(false),
    };
    Ok(ranges.iter().all(|r| r.end <= checked_to))
}

/// The segment at `base` as its file is now.
fn reopen<F: Fs>(fs: &F, dir: &Path, base: u64) -> Result<Segment<F::File>, Error> {
    let file = fs.open_existing(&dir.join(log_name(base)))?;
    let len = file.size()? - FILE_HEADER_LEN;
    Ok(Segment::new(base, file, len))
}

impl<F: Fs> Store<F> {
    pub(crate) fn repair_in(fs: &F, dir: &Path) -> Result<Option<Repaired>, Error> {
        let _lock = fs.open_or_create(&dir.join(LOCK_FILE_NAME))?;
        lock(&_lock)?;
        // A damaged page fails every open that loads it, and a checkpoint
        // may point into what this moves aside.
        if remove_if_present(fs, &dir.join(INDEX_FILE_NAME))? {
            fs.sync_dir(dir)?;
        }
        let mut restored = Vec::new();
        let segments = loop {
            match open_segments(fs, dir) {
                Err(
                    NotOpened::Failed(Error::Corruption {
                        offset: base,
                        reason: CorruptionReason::SegmentHeader | CorruptionReason::CutShort,
                    })
                    | NotOpened::UnreadableHeader(base, _),
                ) => {
                    let protected = restore_from_parity(fs, dir, base)?;
                    if protected.restored.is_empty() {
                        let cut = repair_file_header(fs, dir, base)?;
                        return Ok(Some(Repaired::new(restored, Some(cut))));
                    }
                    restored.extend(protected.restored);
                }
                opened => break opened?.segments,
            }
        };
        let mut index = Indexes::new();
        let mut bad = None;
        let newest = segments.len() - 1;
        for (i, segment) in segments.into_iter().enumerate() {
            let protected = restore_from_parity(fs, dir, segment.base)?;
            let segment = if protected.restored.is_empty() {
                segment
            } else {
                restored.extend(protected.restored);
                reopen(fs, dir, segment.base)?
            };
            if bad.is_some() {
                continue;
            }
            let lost = lost_past_hint(fs, dir, &segment)?
                .unwrap_or(0)
                .max(protected.lost);
            let mut reading = Reading::from(segment.base);
            let damage = match scan(
                &segment,
                &mut index,
                segment.base,
                segment.end(),
                i == newest,
                &mut |scanned| {
                    reading.saw(&scanned);
                    Ok(())
                },
            ) {
                Ok(_) => None,
                Err(Error::Corruption { offset, .. }) => Some(offset),
                Err(Error::Io(_)) => {
                    damage_after_a_failed_read(&segment, reading.at, segment.end())?
                }
                Err(err) => return Err(err),
            };
            if damage.is_some() || lost > 0 {
                bad = Some((segment, damage, lost));
            }
        }
        let cut = match bad {
            None => None,
            Some((segment, None, lost)) => {
                remove_if_present(fs, &dir.join(hint_name(segment.base)))?;
                remove_if_present(fs, &dir.join(parity_name(segment.base)))?;
                fs.sync_dir(dir)?;
                Some(Cut {
                    offset: segment.end(),
                    dropped: lost,
                    side_file: None,
                })
            }
            Some((segment, Some(offset), lost)) => Some(cut_at(fs, dir, &segment, offset, lost)?),
        };
        Ok((!restored.is_empty() || cut.is_some()).then(|| Repaired::new(restored, cut)))
    }
}

/// Moves the bytes of `segment` from the bad record at `offset` to its end
/// to a side file, then truncates it there. `lost` bytes its hint or parity
/// listed past its end were already gone.
fn cut_at<F: Fs>(
    fs: &F,
    dir: &Path,
    segment: &Segment<F::File>,
    offset: u64,
    lost: u64,
) -> Result<Cut, Error> {
    let len = segment.end();
    let side_file = corrupt_name(dir, offset);
    let unreadable = move_aside(
        fs,
        dir,
        &side_file,
        segment,
        offset..len,
        offset - segment.base + FILE_HEADER_LEN,
        segment.base,
    )?;
    if !unreadable.is_empty() {
        let in_log: Vec<_> = unreadable
            .iter()
            .map(|r| offset + r.start..offset + r.end)
            .collect();
        log::warn!(
            "repair could not read log offsets {in_log:?}: saved them as zeros in {}",
            side_file.display()
        );
    }
    segment.set_len(offset)?;
    segment.sync()?;
    Ok(Cut {
        offset,
        dropped: len - offset + lost,
        side_file: Some(SideFile {
            path: side_file,
            unreadable,
        }),
    })
}

/// The bytes past `segment`'s end that its hint lists, if a hint whose
/// checksum matches lists more than the segment holds: what `open` reports
/// as `CutShort` at its end.
fn lost_past_hint<F: Fs>(
    fs: &F,
    dir: &Path,
    segment: &Segment<F::File>,
) -> Result<Option<u64>, Error> {
    let file = match fs.open_existing(&dir.join(hint_name(segment.base))) {
        Ok(file) => file,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    if !hint::checksum_matches(&file)? {
        return Ok(None);
    }
    let Ok(trailer) = hint::trailer(&file) else {
        return Ok(None);
    };
    Ok(trailer
        .log_len
        .checked_sub(segment.len())
        .filter(|&lost| lost > 0))
}
