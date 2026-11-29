//! Parity for sealed segments, written off the writer lock (REDUNDANCY.md,
//! When it is written): `seal` queues the segment, and the store's thread,
//! or without one the thread that wrote, encodes it.

use std::io::{self, ErrorKind};
use std::path::Path;
use std::sync::Arc;

#[cfg(test)]
use super::Phase;
use super::{Inner, Writing, hold, remove_if_present};
use crate::fs::{Fs, LogFile};
use crate::parity;
use crate::segment::{FILE_HEADER_LEN, Segment, parity_name};
use crate::{CorruptionReason, Error};

/// How much of a parity file is buffered before each write.
const WRITE_BUFFER: usize = 1 << 20;

/// Writes the parity of `segment` to `path`: the header, chunks and table,
/// an fsync, then the trailer, which vouches only for bytes already
/// durable. Returns false, leaving what it wrote for `open` to remove, if
/// `stopping` said to stop.
fn write_parity<F: Fs>(
    fs: &F,
    path: &Path,
    segment: &Segment<F::File>,
    stopping: &dyn Fn() -> bool,
) -> io::Result<bool> {
    let file = fs.open_or_create(path)?;
    if file.size()? > 0 {
        file.set_len(0)?;
    }
    let mut buffer = Vec::with_capacity(WRITE_BUFFER);
    let mut at = 0u64;
    let trailer = parity::encode(
        &segment.file,
        segment.base,
        FILE_HEADER_LEN + segment.len(),
        &mut |piece| {
            buffer.extend_from_slice(piece);
            if buffer.len() >= WRITE_BUFFER {
                file.write_all_at(&buffer, at)?;
                at += buffer.len() as u64;
                buffer.clear();
            }
            Ok(())
        },
        stopping,
    )?;
    file.write_all_at(&buffer, at)?;
    at += buffer.len() as u64;
    let Some(trailer) = trailer else {
        return Ok(false);
    };
    file.sync()?;
    file.write_all_at(&trailer, at)?;
    Ok(true)
}

/// Checks the parity of every sealed segment in `segments` from its
/// header, table and trailer, and removes the newest segment's, which
/// would not stay valid as it grows. Parity that can't be used is logged
/// and removed, with a directory fsync. Returns the bases of the sealed
/// segments left without usable parity. A segment shorter than its parity
/// says lost its tail: `CutShort` corruption at its base, for `repair`.
/// Parity is best effort, so a parity file that fails to open or to be
/// removed is logged and its segment queued: the encode writes it again.
pub(super) fn check_parities<F: Fs>(
    fs: &F,
    dir: &Path,
    segments: &[Segment<F::File>],
) -> Result<Vec<u64>, Error> {
    let mut missing = Vec::new();
    let mut removed = false;
    for (i, segment) in segments.iter().enumerate() {
        let path = dir.join(parity_name(segment.base));
        let file = match fs.open_existing(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::NotFound => {
                if i + 1 < segments.len() {
                    missing.push(segment.base);
                }
                continue;
            }
            Err(err) => {
                log::warn!(
                    "could not open the parity of the segment at {} ({err}); it is written again",
                    segment.base
                );
                if i + 1 < segments.len() {
                    missing.push(segment.base);
                }
                continue;
            }
        };
        if i + 1 == segments.len() {
            match fs.remove(&path) {
                Ok(()) => removed = true,
                Err(err) => log::warn!(
                    "could not remove the parity of the newest segment, at {} ({err})",
                    segment.base
                ),
            }
            continue;
        }
        let file_len = FILE_HEADER_LEN + segment.len();
        let why = match parity::read(file, segment.base) {
            Ok(parity) if parity.shape.file_len == file_len => continue,
            Ok(parity) if parity.shape.file_len > file_len => {
                return Err(Error::Corruption {
                    offset: segment.base,
                    reason: CorruptionReason::CutShort,
                });
            }
            Ok(_) => "it is for a shorter segment",
            Err(parity::Invalid(why)) => why,
        };
        match fs.remove(&path) {
            Ok(()) => {
                log::warn!(
                    "removed the parity of the segment at {} ({why}); it is written again",
                    segment.base
                );
                removed = true;
            }
            Err(err) => log::warn!(
                "could not remove the parity of the segment at {} ({why}: {err}); it is written again",
                segment.base
            ),
        }
        missing.push(segment.base);
    }
    if removed {
        fs.sync_dir(dir)?;
    }
    Ok(missing)
}

impl<F: Fs> Inner<F> {
    /// Queues `sealed` for its parity, under the writer lock that sealed
    /// it, and wakes the store's thread to write it.
    pub(super) fn queue_parity(&self, _: &Writing, sealed: &Arc<Segment<F::File>>) {
        if !self.parity {
            return;
        }
        hold(&self.unprotected).insert(sealed.base, Arc::clone(sealed));
        self.wake_protector();
    }

    /// Wakes the store's thread if a sealed segment waits for its parity.
    pub(super) fn wake_protector(&self) {
        if let Some(background) = &self.background
            && !hold(&self.unprotected).is_empty()
        {
            background.protect();
        }
    }

    /// Writes the parity of the oldest segment waiting for it, unless a
    /// compaction removed or replaced that segment since, and returns
    /// whether more wait. Holds the compaction lock, so no compaction runs
    /// meanwhile: the segment is sealed and never changes, so no other lock
    /// is needed.
    pub(super) fn protect_one(&self, stopping: &dyn Fn() -> bool) -> bool {
        let _compacting = self.compacting();
        let next = hold(&self.unprotected).pop_first();
        if let Some((_, segment)) = next {
            self.protect(&segment, stopping);
        }
        !hold(&self.unprotected).is_empty()
    }

    /// Without a thread of the store's own: writes the parity of every
    /// segment waiting for it, oldest first, on this thread, unless a
    /// compaction is running on it.
    pub(super) fn protect_pending(&self) {
        let Some(_compacting) = self.try_compacting() else {
            return;
        };
        loop {
            let next = hold(&self.unprotected).pop_first();
            let Some((_, segment)) = next else {
                return;
            };
            self.protect(&segment, &|| false);
        }
    }

    /// Writes the parity of `segment`, if it is still in the list. Best
    /// effort, like a hint: a failure is logged and what was written
    /// removed, and the next `open` queues it again.
    fn protect(&self, segment: &Arc<Segment<F::File>>, stopping: &dyn Fn() -> bool) {
        if !self.segments().iter().any(|s| Arc::ptr_eq(s, segment)) {
            return;
        }
        #[cfg(test)]
        self.between(Phase::Protecting(segment.base));
        let path = self.dir.join(parity_name(segment.base));
        if let Err(err) = write_parity(&self.fs, &path, segment, stopping) {
            log::warn!(
                "could not write the parity of the segment at {} ({err}); the next open writes it",
                segment.base
            );
            let _ = remove_if_present(&self.fs, &path);
        }
    }

    /// Checks each sealed segment's parity, if it has any, against the
    /// segment, block by block, and its own blocks against their CRC32Cs.
    pub(super) fn verify_parity(&self) -> Result<(), Error> {
        let segments = self.segments();
        for segment in &segments[..segments.len() - 1] {
            let file = match self
                .fs
                .open_existing(&self.dir.join(parity_name(segment.base)))
            {
                Ok(file) => file,
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            };
            let damaged = Error::Corruption {
                offset: segment.base,
                reason: CorruptionReason::Parity,
            };
            let Ok(parity) = parity::read(file, segment.base) else {
                return Err(damaged);
            };
            if parity.shape.file_len != FILE_HEADER_LEN + segment.len()
                || !parity.matches(&segment.file)?
            {
                return Err(damaged);
            }
        }
        Ok(())
    }

    /// The bases of the segments waiting for their parity, for tests.
    #[cfg(test)]
    pub(crate) fn unprotected(&self) -> Vec<u64> {
        hold(&self.unprotected).keys().copied().collect()
    }
}
