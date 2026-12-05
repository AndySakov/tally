//! Reading records in log order, and the torn-tail rule (DESIGN.md,
//! Recovery).

use std::io::{self, BufRead, BufReader, Read};
use std::num::NonZero;
use std::sync::mpsc;
use std::{mem, thread};

use crc_fast::{CrcAlgorithm, Digest};

use super::tables::Indexes;
use crate::fs::{LogFile, buffer_for};
use crate::index::Entry;
use crate::record::{
    HEADER_LEN, Header, IndexOp, Place, check_payload, decode_header, index_op, record_len,
    starts_a_record, starts_a_synced_record,
};
use crate::{CorruptionReason, Error};

/// Reads a record's header into `buf`, copying it straight from the
/// buffer when the buffer holds it whole.
fn read_header<R: Read>(reader: &mut BufReader<R>, buf: &mut [u8; HEADER_LEN]) -> io::Result<()> {
    if let Some(buffered) = reader.buffer().get(..HEADER_LEN) {
        buf.copy_from_slice(buffered);
        reader.consume(HEADER_LEN);
        return Ok(());
    }
    reader.read_exact(buf)
}

const MAX_THREADS: usize = 8;

/// One thread for less `work` than `from`, else up to `MAX_THREADS`.
pub(super) fn threads_for(work: u64, from: u64) -> usize {
    if work < from {
        return 1;
    }
    thread::available_parallelism()
        .map_or(1, NonZero::get)
        .min(MAX_THREADS)
}

/// Scans of fewer bytes than this apply each record as it is read, on one
/// thread.
const PARALLEL_SCAN_FROM: u64 = 16 << 20;

/// Records a parallel scan or hint read takes before applying them.
pub(super) const WINDOW: usize = 1 << 16;

const SCAN_BUFFER: usize = 1 << 20;

/// Where a scan's records end, and how many valid records on their own it
/// found past that in a torn tail: written, never synced, and cut.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Scan {
    pub end: u64,
    pub dropped: u64,
}

/// Applies the records from `start` to `len` to `index`, and returns where
/// they end. In the newest segment, damage at an offset after which no
/// record on its own carrying `SYNCED` starts is a torn tail: the bytes of
/// appends not yet synced when a crash cut them short, in any order. The
/// scan ends where it starts. Any other damage is an error at its offset. A batch is applied only once all of
/// it has been read and checked, and an error inside one is reported at
/// its start, so `repair` moves the whole batch. From `PARALLEL_SCAN_FROM`
/// bytes, the index takes the records a window at a time on up to
/// `MAX_THREADS` threads. Calls `record` with every record read, in log
/// order, Batch records too, including any in a torn tail; an error from
/// it stops the scan.
pub(super) fn scan(
    file: &impl LogFile,
    index: &mut Indexes,
    start: u64,
    len: u64,
    newest: bool,
    record: &mut impl FnMut(Scanned) -> Result<(), Error>,
) -> Result<Scan, Error> {
    let threads = threads_for(len - start, PARALLEL_SCAN_FROM);
    let scanned = scan_on(file, index, start, len, threads, record);
    if let Err(Error::Corruption { offset, .. }) = scanned
        && newest
        && let Some(dropped) = torn_after(file, offset, len)?
    {
        return Ok(Scan {
            end: offset,
            dropped,
        });
    }
    scanned.map(|()| Scan {
        end: len,
        dropped: 0,
    })
}

/// As `scan`, on one thread, handing `sink` each Set and Delete to apply,
/// in order, with the offset of the last record read: its own, or for one
/// in a batch, the batch's last record's. Stops at the first error `sink`
/// returns.
pub(super) fn scan_each(
    file: &impl LogFile,
    start: u64,
    len: u64,
    newest: bool,
    sink: &mut impl FnMut(u64, u32, &[u8], Option<Entry>) -> Result<(), Error>,
    record: &mut impl FnMut(Scanned) -> Result<(), Error>,
) -> Result<Scan, Error> {
    let last = std::cell::Cell::new(start);
    let failed = std::cell::RefCell::new(None);
    let scanned = scan_into(
        file,
        start,
        len,
        SCAN_BUFFER,
        &mut |table, key, entry| {
            let mut failed = failed.borrow_mut();
            if failed.is_none()
                && let Err(err) = sink(last.get(), table, key, entry)
            {
                *failed = Some(err);
            }
        },
        &mut |read: Scanned| {
            last.set(read.offset);
            match &*failed.borrow() {
                Some(_) => Err(Error::Corruption {
                    offset: read.offset,
                    reason: CorruptionReason::IndexPage,
                }),
                None => record(read),
            }
        },
    );
    if let Some(err) = failed.into_inner() {
        return Err(err);
    }
    if let Err(Error::Corruption { offset, .. }) = scanned
        && newest
        && let Some(dropped) = torn_after(file, offset, len)?
    {
        return Ok(Scan {
            end: offset,
            dropped,
        });
    }
    scanned.map(|()| Scan {
        end: len,
        dropped: 0,
    })
}

/// `None` if a record on its own carrying `SYNCED` starts after `offset`
/// and before `len`, by its header checksum and, if it ends by `len`, its
/// payload checksum: every byte before it was durable, so the damage at
/// `offset` is corruption. Its kind and reserved bits don't matter, so a
/// newer version's synced records are never cut. Records inside a batch
/// never carry it, so the bytes of a batch a crash tore never look like a
/// later append. Otherwise the count of valid records on their own after
/// `offset`, which the cut drops.
fn torn_after(file: &impl LogFile, offset: u64, len: u64) -> io::Result<Option<u64>> {
    const CHUNK: u64 = 1 << 20;
    let mut buf = Vec::new();
    let mut start = offset + 1;
    let mut valid = 0;
    while len.saturating_sub(start) >= HEADER_LEN as u64 {
        let n = (len - start).min(CHUNK + HEADER_LEN as u64 - 1) as usize;
        buf.resize(n, 0);
        file.read_exact_at(&mut buf, start)?;
        for (i, window) in buf.windows(HEADER_LEN).enumerate() {
            let window = window.try_into().unwrap();
            let at = start + i as u64;
            if starts_a_synced_record(window, at) && payload_holds(file, window, at, len)? {
                return Ok(None);
            }
            if starts_a_record(window, at) && is_valid(file, window, at, len)? {
                valid += 1;
            }
        }
        start += (n - HEADER_LEN + 1) as u64;
    }
    Ok(Some(valid))
}

/// Whether the record whose header is `header`, at `offset`, ends past
/// `len` or its payload matches its checksum, by the header's lengths
/// whatever its type: random bytes pass a header checksum about once in
/// 2^32 offsets, and an unsynced tail can be most of a segment.
fn payload_holds(
    file: &impl LogFile,
    header: &[u8; HEADER_LEN],
    offset: u64,
    len: u64,
) -> io::Result<bool> {
    let key_len = u16::from_le_bytes([header[5], header[6]]);
    let value_len = u32::from_le_bytes(header[7..11].try_into().unwrap());
    let end = offset + record_len(key_len, value_len);
    if end > len {
        return Ok(true);
    }
    let payload_len = end - offset - HEADER_LEN as u64;
    let mut reader = file.reader_at(offset + HEADER_LEN as u64).take(payload_len);
    let mut buffer = vec![0; buffer_for(payload_len, 1 << 20)];
    let mut checksum = Digest::new(CrcAlgorithm::Crc64Nvme);
    loop {
        let n = reader.read(&mut buffer)?;
        if n == 0 {
            break;
        }
        checksum.update(&buffer[..n]);
    }
    Ok(checksum.finalize().to_le_bytes() == header[11..])
}

/// Whether the record whose header is `header`, at `offset`, decodes and
/// its payload checks before `len`.
fn is_valid(
    file: &impl LogFile,
    header: &[u8; HEADER_LEN],
    offset: u64,
    len: u64,
) -> io::Result<bool> {
    let Ok(header) = decode_header(header, offset) else {
        return Ok(false);
    };
    if len - offset < header.record_len() {
        return Ok(false);
    }
    let mut payload = vec![0u8; header.payload_len()];
    file.read_exact_at(&mut payload, offset + HEADER_LEN as u64)?;
    Ok(check_payload(header, &payload).is_ok())
}

/// On more than one thread, this one reads while another applies what it
/// read, a window at a time, on `threads` more.
pub(super) fn scan_on(
    file: &impl LogFile,
    index: &mut Indexes,
    start: u64,
    len: u64,
    threads: usize,
    record: &mut impl FnMut(Scanned) -> Result<(), Error>,
) -> Result<(), Error> {
    if threads == 1 {
        return scan_into(
            file,
            start,
            len,
            SCAN_BUFFER,
            &mut |table, key, entry| index.apply(table, key, entry),
            record,
        );
    }
    applying(index, threads, |sent| {
        let mut window = Window::default();
        let scanned = scan_into(
            file,
            start,
            len,
            SCAN_BUFFER,
            &mut |table, key, entry| {
                window.push(table, key, entry);
                if window.len() == WINDOW {
                    sent(mem::take(&mut window));
                }
            },
            record,
        );
        // Sent even after an error: the records in it all come before the
        // damage, which may be a torn tail.
        sent(window);
        scanned
    })
}

/// Calls `read` with `sent`, which hands a window to `index`: applied at
/// once on one thread, else applied by `threads` threads while `read`
/// reads on, one window behind.
pub(super) fn applying<T>(
    index: &mut Indexes,
    threads: usize,
    read: impl FnOnce(&mut dyn FnMut(Window)) -> T,
) -> T {
    if threads <= 1 {
        return read(&mut |window| window.apply_to(index, 1));
    }
    let (send, receive) = mpsc::sync_channel::<Window>(1);
    thread::scope(|scope| {
        scope.spawn(move || {
            for window in receive {
                window.apply_to(index, threads);
            }
        });
        let result = read(&mut |window| {
            send.send(window)
                .expect("the applier runs until the sender is dropped");
        });
        // The applier stops once the channel closes, and the scope waits
        // for it.
        drop(send);
        result
    })
}

/// A record a scan read: where it is, its header and operation, and its
/// bytes as read, which the callee may change.
pub(super) struct Scanned<'r> {
    pub offset: u64,
    pub header: Header,
    pub op: &'r IndexOp<'r>,
    pub header_bytes: &'r mut [u8; HEADER_LEN],
    pub payload: &'r [u8],
}

impl Scanned<'_> {
    /// The key as stored, after the table's id if it has one. None for a
    /// Batch.
    pub fn stored_key(&self) -> &[u8] {
        &self.payload[..usize::from(self.header.fields().key_len)]
    }
}

/// Reads the records from `start` to `len` through a buffer of up to
/// `buffer` bytes. Calls `record` with every record read, and `sink` with
/// the key and new index entry, `None` for a Delete, of each Set and Delete
/// to apply, in order: a batch's once all of it has been read.
pub(super) fn scan_into<E: From<Error>>(
    file: &impl LogFile,
    start: u64,
    len: u64,
    buffer: usize,
    sink: &mut impl FnMut(u32, &[u8], Option<Entry>),
    record: &mut impl FnMut(Scanned) -> Result<(), E>,
) -> Result<(), E> {
    let mut reader = Reader {
        inner: BufReader::with_capacity(buffer_for(len - start, buffer), file.reader_at(start)),
        header_bytes: [0u8; HEADER_LEN],
        payload: Vec::new(),
    };
    let mut batch = Window::default();
    let mut offset = start;
    while offset < len {
        let header = reader.next(offset, len, Place::Top)?;
        let op = reader.show(offset, header, record)?;
        let record_len = header.record_len();
        let IndexOp::Batch { body_len } = op else {
            let (table, key, entry) = change(offset, header, op);
            sink(table, key, entry);
            offset += record_len;
            continue;
        };
        let body_start = offset + record_len;
        if len - body_start < body_len {
            return Err(Error::Corruption {
                offset,
                reason: CorruptionReason::CutShort,
            }
            .into());
        }
        let body_end = body_start + body_len;
        let mut at = body_start;
        while at < body_end {
            let header = reader
                .next(at, body_end, Place::Inner)
                .map_err(|err| err.moved_to(offset))?;
            let op = reader.show(at, header, record)?;
            let (table, key, entry) = change(at, header, op);
            batch.push(table, key, entry);
            at += header.record_len();
        }
        for (table, key, entry) in batch.changes() {
            sink(table, key, entry);
        }
        batch.clear();
        offset = body_end;
    }
    Ok(())
}

/// The table and key of the Set or Delete record at `offset`, and its
/// index entry, `None` for a Delete.
fn change(offset: u64, header: Header, op: IndexOp<'_>) -> (u32, &[u8], Option<Entry>) {
    match op {
        IndexOp::Set { table, key } => (table, key, Some(Entry::new(offset, header.fields()))),
        IndexOp::Delete { table, key } => (table, key, None),
        IndexOp::Batch { .. } => unreachable!("scan_into reads a batch's records itself"),
    }
}

fn bad_batch_at(offset: u64) -> Error {
    Error::Corruption {
        offset,
        reason: CorruptionReason::BadBatch,
    }
}

/// Changes a scan or a hint read has read and not yet applied, with
/// their keys' bytes end to end in `keys`, and where each key ends.
#[derive(Default)]
pub(super) struct Window {
    keys: Vec<u8>,
    changes: Vec<(u32, usize, Option<Entry>)>,
    /// Whether a change is to a table other than table 0.
    named: bool,
}

impl Window {
    pub(super) fn len(&self) -> usize {
        self.changes.len()
    }

    pub(super) fn push(&mut self, table: u32, key: &[u8], entry: Option<Entry>) {
        self.keys.extend_from_slice(key);
        self.changes.push((table, self.keys.len(), entry));
        self.named |= table != 0;
    }

    fn changes(&self) -> impl Iterator<Item = (u32, &[u8], Option<Entry>)> {
        let mut start = 0;
        self.changes.iter().map(move |&(table, end, entry)| {
            let key = &self.keys[start..end];
            start = end;
            (table, key, entry)
        })
    }

    fn clear(&mut self) {
        self.keys.clear();
        self.changes.clear();
        self.named = false;
    }

    /// A window of table 0's changes alone goes to its index as it is.
    pub(super) fn apply_to(self, index: &mut Indexes, threads: usize) {
        if self.named {
            let changes: Vec<_> = self.changes().collect();
            index.apply_tables(threads, &changes);
        } else {
            let changes: Vec<_> = self.changes().map(|(_, key, entry)| (key, entry)).collect();
            index.apply_default(threads, &changes);
        }
    }
}

/// Reads records one after another for `scan_into`.
struct Reader<R> {
    inner: BufReader<R>,
    header_bytes: [u8; HEADER_LEN],
    payload: Vec<u8>,
}

impl<R: Read> Reader<R> {
    /// Reads the record at `offset`, which must be where the reader is, and
    /// checks it ends by `end` and sits in `place`. One that runs past the
    /// end of its batch breaks the batch; one past the end of the file was
    /// cut short.
    fn next(&mut self, offset: u64, end: u64, place: Place) -> Result<Header, Error> {
        let cut_short = Error::Corruption {
            offset,
            reason: match place {
                Place::Top => CorruptionReason::CutShort,
                Place::Inner => CorruptionReason::BadBatch,
            },
        };
        if end - offset < HEADER_LEN as u64 {
            return Err(cut_short);
        }
        read_header(&mut self.inner, &mut self.header_bytes)?;
        let header = decode_header(&self.header_bytes, offset).map_err(|err| err.at(offset))?;
        if header.fields().place != place {
            return Err(bad_batch_at(offset));
        }
        if end - offset < header.record_len() {
            return Err(cut_short);
        }
        self.payload.resize(header.payload_len(), 0u8);
        self.inner.read_exact(&mut self.payload)?;
        check_payload(header, &self.payload).map_err(|err| err.at(offset))?;
        Ok(header)
    }

    /// Shows `record` the record `next` just read, and returns what it
    /// does to the index.
    fn show<E>(
        &mut self,
        offset: u64,
        header: Header,
        record: &mut impl FnMut(Scanned) -> Result<(), E>,
    ) -> Result<IndexOp<'_>, E> {
        let op = index_op(header, &self.payload);
        record(Scanned {
            offset,
            header,
            op: &op,
            header_bytes: &mut self.header_bytes,
            payload: &self.payload,
        })?;
        Ok(op)
    }
}
