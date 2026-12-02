//! The leaf, branch and blob pages of `tally.index`.
//!
//! Every page starts with a 16-byte header, little-endian:
//!
//! ```text
//! checksum u32 | kind u8 | height u8 | count u16 | generation u32 | next u32
//! ```
//!
//! The checksum is CRC32C of the page's id, then of the page from byte 4
//! on, so a page written at the wrong place, or read from the wrong one,
//! fails it. `kind` is 1 for a leaf, 2 for a branch and 3 for a blob, so a
//! page of zeros never parses. `generation` is the low 32 bits of the
//! checkpoint that wrote the page, and every pointer to a page carries it,
//! so a page reused while something still pointed at it, or a write that
//! never landed, reads as corruption and never as another node. `next` is
//! a blob page's successor, 0 for the last, and 0 in other pages.
//!
//! ```text
//! leaf:   header | count x (key_len u16 | value_len u32 | offset u64) | keys | zeros
//! branch: header | count x (page u32 | generation u32) | (count - 1) x key_len u16 | keys | zeros
//! blob:   header | count bytes | zeros
//! ```
//!
//! A leaf's `key_len` is the key's length in its table's tree; the entry's
//! stored key is longer by the table id's bytes, which the tree knows. A
//! branch's key `i` separates child `i` from child `i + 1`, as in memory.

#![cfg_attr(not(test), allow(dead_code))]

use std::io;

use crate::fs::PageFile;
use crate::index::{Entry, Keys};
use crate::kv::MAX_KEY_LEN;
use crate::{CorruptionReason, Error};

pub(super) const HEADER: usize = 16;
const LEAF_ENTRY: usize = 14;
const CHILD: usize = 8;
const SEPARATOR: usize = 2;
pub(super) const MIN_PAGE: usize = 128;
pub(super) const MAX_PAGE: usize = 64 * 1024;
/// Pages 0 and 1 are the meta pages.
pub(super) const FIRST_DATA: u32 = 2;
/// The most bytes one write of a run of pages takes.
const MOST_WRITE: usize = 1 << 20;

const LEAF: u8 = 1;
const BRANCH: u8 = 2;
const BLOB: u8 = 3;

/// A page, and the generation of the checkpoint that wrote it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct PageRef {
    pub page: u32,
    pub generation: u32,
}

#[derive(Debug, Clone)]
pub(super) enum Node {
    Leaf { keys: Keys, entries: Vec<Entry> },
    Branch { keys: Keys, children: Vec<PageRef> },
}

pub(super) fn valid_size(page_size: usize) -> bool {
    page_size.is_power_of_two() && (MIN_PAGE..=MAX_PAGE).contains(&page_size)
}

pub(super) fn leaf_size(entries: usize, key_bytes: usize) -> usize {
    HEADER + entries * LEAF_ENTRY + key_bytes
}

pub(super) fn branch_size(children: usize, key_bytes: usize) -> usize {
    HEADER + children * CHILD + children.saturating_sub(1) * SEPARATOR + key_bytes
}

/// The bytes of a blob each page holds.
pub(super) fn blob_room(page_size: usize) -> usize {
    page_size - HEADER
}

/// How many pages a blob of `len` bytes takes.
pub(super) fn blob_pages(len: usize, page_size: usize) -> usize {
    len.div_ceil(blob_room(page_size)).max(1)
}

fn checksum(page: u32, bytes: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&page.to_le_bytes()), &bytes[4..])
}

pub(super) fn seal(page: u32, bytes: &mut [u8]) {
    let sum = checksum(page, bytes);
    bytes[..4].copy_from_slice(&sum.to_le_bytes());
}

pub(super) fn damaged(page: u32, page_size: usize) -> Error {
    Error::Corruption {
        offset: u64::from(page) * page_size as u64,
        reason: CorruptionReason::IndexPage,
    }
}

fn header(out: &mut [u8], kind: u8, height: u8, count: usize, generation: u32, next: u32) {
    out[4] = kind;
    out[5] = height;
    out[6..8].copy_from_slice(&u16::try_from(count).expect("a page's count").to_le_bytes());
    out[8..12].copy_from_slice(&generation.to_le_bytes());
    out[12..16].copy_from_slice(&next.to_le_bytes());
}

/// `node` as page `at` of `page_size` bytes, `height` above the leaves.
/// Each stored key in a leaf is `id_len` bytes longer than its key.
pub(super) fn encode(
    node: &Node,
    at: PageRef,
    height: u8,
    id_len: u16,
    page_size: usize,
) -> Vec<u8> {
    let mut out = vec![0; page_size];
    let mut put = |at: &mut usize, bytes: &[u8]| {
        out[*at..*at + bytes.len()].copy_from_slice(bytes);
        *at += bytes.len();
    };
    let mut i = HEADER;
    let count = match node {
        Node::Leaf { keys, entries } => {
            assert_eq!(height, 0, "a leaf is at height 0");
            assert!(
                leaf_size(entries.len(), keys.bytes.len()) <= page_size,
                "a leaf too big for its page"
            );
            for (k, entry) in entries.iter().enumerate() {
                let len = keys.get(k).len();
                assert_eq!(
                    usize::from(entry.key_len),
                    len + usize::from(id_len),
                    "an entry's key length"
                );
                put(&mut i, &(len as u16).to_le_bytes());
                put(&mut i, &entry.value_len.to_le_bytes());
                put(&mut i, &entry.offset.to_le_bytes());
            }
            put(&mut i, &keys.bytes);
            entries.len()
        }
        Node::Branch { keys, children } => {
            assert!(height > 0, "a branch is above the leaves");
            assert_eq!(
                keys.len() + 1,
                children.len(),
                "a branch's keys and children"
            );
            assert!(
                branch_size(children.len(), keys.bytes.len()) <= page_size,
                "a branch too big for its page"
            );
            for child in children {
                put(&mut i, &child.page.to_le_bytes());
                put(&mut i, &child.generation.to_le_bytes());
            }
            for k in 0..keys.len() {
                put(&mut i, &(keys.get(k).len() as u16).to_le_bytes());
            }
            put(&mut i, &keys.bytes);
            children.len()
        }
    };
    let kind = if height == 0 { LEAF } else { BRANCH };
    header(&mut out, kind, height, count, at.generation, 0);
    seal(at.page, &mut out);
    out
}

/// Reads fields from a page, failing past its end.
struct Reader<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let bytes = self.bytes.get(self.at..self.at.checked_add(n)?)?;
        self.at += n;
        Some(bytes)
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_le_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?))
    }

    /// Whether every byte from here on is zero.
    fn rest_is_zero(&self) -> bool {
        self.bytes[self.at..].iter().all(|&b| b == 0)
    }
}

/// The header's kind, height, count, generation and next page, if the
/// checksum holds.
fn open_page(bytes: &[u8], page: u32) -> Option<(u8, u8, usize, u32, u32)> {
    let mut r = Reader { bytes, at: 0 };
    if r.u32()? != checksum(page, bytes) {
        return None;
    }
    let kind = r.take(1)?[0];
    let height = r.take(1)?[0];
    let count = usize::from(r.u16()?);
    Some((kind, height, count, r.u32()?, r.u32()?))
}

/// `n` keys of the given lengths from `r`, each 1 to `MAX_KEY_LEN` bytes,
/// in strictly increasing order, at least `lower` and below `upper`.
fn keys(
    r: &mut Reader<'_>,
    lens: &[u16],
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Option<Keys> {
    let mut keys = Keys::default();
    keys.heads.reserve(lens.len());
    keys.ends.reserve(lens.len());
    for &len in lens {
        let len = usize::from(len);
        if len == 0 || len > MAX_KEY_LEN {
            return None;
        }
        let key = r.take(len)?;
        if keys.len() > 0 && keys.last() >= key {
            return None;
        }
        keys.push(key);
    }
    if keys.len() > 0 {
        let (first, last) = (keys.get(0), keys.last());
        if lower.is_some_and(|lower| first < lower) || upper.is_some_and(|upper| last >= upper) {
            return None;
        }
    }
    Some(keys)
}

#[cfg(test)]
thread_local! {
    /// The most entries or children a decode has made room for.
    static RESERVED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Page `at`, which its parent says is `height` above the leaves, and
/// whose keys are at least `lower` and below `upper`. Each stored key in a
/// leaf is `id_len` bytes longer than its key.
pub(super) fn decode(
    bytes: &[u8],
    at: PageRef,
    height: u8,
    id_len: u16,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<Node, Error> {
    parse(bytes, at, height, id_len, lower, upper).ok_or_else(|| damaged(at.page, bytes.len()))
}

fn parse(
    bytes: &[u8],
    at: PageRef,
    height: u8,
    id_len: u16,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Option<Node> {
    let (kind, stored_height, count, generation, next) = open_page(bytes, at.page)?;
    let expected = if height == 0 { LEAF } else { BRANCH };
    if kind != expected || stored_height != height || generation != at.generation || next != 0 {
        return None;
    }
    let room = bytes.len() - HEADER;
    let fixed = if height == 0 {
        count * LEAF_ENTRY
    } else {
        count * CHILD + count.saturating_sub(1) * SEPARATOR
    };
    if fixed > room {
        return None;
    }
    #[cfg(test)]
    RESERVED.with(|most| most.set(most.get().max(count)));
    let mut r = Reader { bytes, at: HEADER };
    let node = if height == 0 {
        if count == 0 {
            return None;
        }
        let mut lens = Vec::with_capacity(count);
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let len = r.u16()?;
            let value_len = r.u32()?;
            let offset = r.u64()?;
            lens.push(len);
            entries.push(Entry {
                offset,
                value_len,
                key_len: len.checked_add(id_len)?,
            });
        }
        let keys = keys(&mut r, &lens, lower, upper)?;
        Node::Leaf { keys, entries }
    } else {
        if count < 2 {
            return None;
        }
        let mut children = Vec::with_capacity(count);
        for _ in 0..count {
            let child = PageRef {
                page: r.u32()?,
                generation: r.u32()?,
            };
            if child.page < FIRST_DATA || child.generation == 0 {
                return None;
            }
            children.push(child);
        }
        let lens = (1..count).map(|_| r.u16()).collect::<Option<Vec<u16>>>()?;
        let keys = keys(&mut r, &lens, lower, upper)?;
        Node::Branch { keys, children }
    };
    r.rest_is_zero().then_some(node)
}

/// `blob` as the pages `pages` of `page_size` bytes, each written by
/// generation `generation` and naming the next.
pub(super) fn encode_blob(
    blob: &[u8],
    pages: &[u32],
    generation: u32,
    page_size: usize,
) -> Vec<Vec<u8>> {
    assert_eq!(
        pages.len(),
        blob_pages(blob.len(), page_size),
        "a blob's pages"
    );
    let mut chunks = blob.chunks(blob_room(page_size));
    pages
        .iter()
        .enumerate()
        .map(|(i, &page)| {
            let chunk = chunks.next().unwrap_or(&[]);
            let mut out = vec![0; page_size];
            out[HEADER..HEADER + chunk.len()].copy_from_slice(chunk);
            let next = pages.get(i + 1).copied().unwrap_or(0);
            header(&mut out, BLOB, 0, chunk.len(), generation, next);
            seal(page, &mut out);
            out
        })
        .collect()
}

/// The `len` bytes of the blob whose first page is `first`, reading each
/// page of `page_size` bytes with `read`.
pub(super) fn decode_blob(
    first: PageRef,
    len: usize,
    page_size: usize,
    mut read: impl FnMut(u32, &mut [u8]) -> Result<(), Error>,
) -> Result<Vec<u8>, Error> {
    let room = blob_room(page_size);
    let mut blob = Vec::with_capacity(len.min(1 << 20));
    let mut page = first.page;
    let mut linked_from = first.page;
    let mut buf = vec![0; page_size];
    loop {
        if page < FIRST_DATA {
            return Err(damaged(linked_from, page_size));
        }
        read(page, &mut buf)?;
        let left = len - blob.len();
        let (kind, height, count, generation, next) =
            open_page(&buf, page).ok_or_else(|| damaged(page, page_size))?;
        let last = left <= room;
        let fits = kind == BLOB
            && height == 0
            && generation == first.generation
            && count == left.min(room)
            && count > 0
            && (next == 0) == last
            && buf[HEADER + count..].iter().all(|&b| b == 0);
        if !fits {
            return Err(damaged(page, page_size));
        }
        blob.extend_from_slice(&buf[HEADER..HEADER + count]);
        if last {
            return Ok(blob);
        }
        linked_from = page;
        page = next;
    }
}

/// Reads page `page` of `page_size` bytes into `buf`. A page past the
/// file's end is damage, not an I/O error: a pointer names it.
pub(super) fn read<P: PageFile>(file: &P, page: u32, buf: &mut [u8]) -> Result<(), Error> {
    let offset = u64::from(page) * buf.len() as u64;
    file.read_exact_at(buf, offset)
        .map_err(|err| match err.kind() {
            io::ErrorKind::UnexpectedEof => damaged(page, buf.len()),
            _ => Error::Io(err),
        })
}

/// Writes each page at its id, a run of consecutive ids at a time, in
/// order of id, at most `MOST_WRITE` bytes a write.
pub(super) fn write<P: PageFile>(file: &P, pages: &mut [(u32, Vec<u8>)]) -> io::Result<()> {
    pages.sort_unstable_by_key(|(page, _)| *page);
    let mut run: Vec<u8> = Vec::new();
    let mut start = 0;
    let mut next = 0;
    for (page, bytes) in pages.iter() {
        let size = bytes.len();
        if !run.is_empty() && (*page != next || run.len() + size > MOST_WRITE) {
            file.write_all_at(&run, u64::from(start) * size as u64)?;
            run.clear();
        }
        if run.is_empty() {
            start = *page;
        }
        run.extend_from_slice(bytes);
        next = page.wrapping_add(1);
    }
    if let Some((_, bytes)) = pages.first() {
        file.write_all_at(&run, u64::from(start) * bytes.len() as u64)?;
    }
    Ok(())
}

/// Decodes `bytes` as page `page` every way it could be read, and checks
/// that whatever decodes encodes back to the same bytes. With `fix`, the
/// checksum is set first, so the checks behind it are reached.
pub(crate) fn round_trip(page: u32, mut bytes: Vec<u8>, fix: bool) {
    let size = bytes.len();
    assert!(valid_size(size));
    if fix {
        seal(page, &mut bytes);
    }
    let generation = u32::from_le_bytes(bytes[8..12].try_into().unwrap());
    let height = bytes[5];
    let at = PageRef { page, generation };
    for id_len in [0, 1, 5] {
        let Ok(node) = decode(&bytes, at, height, id_len, None, None) else {
            continue;
        };
        let (keys, len) = match &node {
            Node::Leaf { keys, entries } => {
                assert!(entries.iter().zip(0..).all(
                    |(e, k)| usize::from(e.key_len) == keys.get(k).len() + usize::from(id_len)
                ));
                (keys, entries.len())
            }
            Node::Branch { keys, children } => (keys, children.len() - 1),
        };
        assert_eq!(keys.len(), len);
        assert_eq!(keys.prefix, keys.all_share());
        for k in 0..keys.len() {
            assert_eq!(
                keys.heads[k],
                crate::index::head(&keys.get(k)[keys.prefix..])
            );
            assert!(k == 0 || keys.get(k - 1) < keys.get(k));
        }
        assert_eq!(encode(&node, at, height, id_len, size), bytes);
        if keys.len() > 1 {
            let (lower, upper) = (keys.get(1), keys.last());
            assert!(decode(&bytes, at, height, id_len, Some(lower), None).is_err());
            assert!(decode(&bytes, at, height, id_len, None, Some(upper)).is_err());
        }
        let wrong = PageRef {
            page,
            generation: generation.wrapping_add(1),
        };
        assert!(decode(&bytes, wrong, height, id_len, None, None).is_err());
        assert!(
            decode(
                &bytes,
                PageRef {
                    page: page ^ 1,
                    generation
                },
                height,
                id_len,
                None,
                None
            )
            .is_err()
        );
    }
    let len = usize::from(u16::from_le_bytes(bytes[6..8].try_into().unwrap()));
    let read = |p: u32, buf: &mut [u8]| {
        assert_eq!(p, page);
        buf.copy_from_slice(&bytes);
        Ok(())
    };
    if page >= FIRST_DATA
        && let Ok(blob) = decode_blob(at, len, size, read)
    {
        assert_eq!(
            encode_blob(&blob, &[page], generation, size),
            [bytes.clone()]
        );
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::fs::Fs;
    use crate::mem_fs::MemFs;

    fn keys_of(keys: &[&[u8]]) -> Keys {
        let mut out = Keys::default();
        for key in keys {
            out.push(key);
        }
        out
    }

    fn entry(offset: u64, value_len: u32, key_len: u16) -> Entry {
        Entry {
            offset,
            value_len,
            key_len,
        }
    }

    const AT: PageRef = PageRef {
        page: 7,
        generation: 3,
    };

    fn leaf() -> Node {
        Node::Leaf {
            keys: keys_of(&[b"apple", b"apricot", b"b"]),
            entries: vec![entry(10, 1, 6), entry(1 << 40, 0, 8), entry(99, 4096, 2)],
        }
    }

    fn same(a: &Node, b: &Node) -> bool {
        match (a, b) {
            (
                Node::Leaf {
                    keys: k,
                    entries: e,
                },
                Node::Leaf {
                    keys: l,
                    entries: f,
                },
            ) => k.bytes == l.bytes && k.ends == l.ends && k.heads == l.heads && e == f,
            (
                Node::Branch {
                    keys: k,
                    children: c,
                },
                Node::Branch {
                    keys: l,
                    children: d,
                },
            ) => k.bytes == l.bytes && k.ends == l.ends && k.heads == l.heads && c == d,
            _ => false,
        }
    }

    #[test]
    fn a_leaf_is_laid_out_as_the_format_says() {
        let page = encode(&leaf(), AT, 0, 1, 128);
        let mut expected = vec![0u8; 128];
        expected[4..16].copy_from_slice(&[1, 0, 3, 0, 3, 0, 0, 0, 0, 0, 0, 0]);
        expected[16..30].copy_from_slice(&[5, 0, 1, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0]);
        expected[30..44].copy_from_slice(&[7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0]);
        expected[44..58].copy_from_slice(&[1, 0, 0, 16, 0, 0, 99, 0, 0, 0, 0, 0, 0, 0]);
        expected[58..71].copy_from_slice(b"appleapricotb");
        let sum = crc32c::crc32c_append(crc32c::crc32c(&7u32.to_le_bytes()), &expected[4..]);
        expected[..4].copy_from_slice(&sum.to_le_bytes());
        assert_eq!(page, expected);
        assert!(same(&decode(&page, AT, 0, 1, None, None).unwrap(), &leaf()));
    }

    #[test]
    fn a_branch_is_laid_out_as_the_format_says() {
        let branch = Node::Branch {
            keys: keys_of(&[b"m", b"t"]),
            children: vec![
                PageRef {
                    page: 2,
                    generation: 1,
                },
                PageRef {
                    page: 9,
                    generation: 3,
                },
                PageRef {
                    page: 300,
                    generation: 2,
                },
            ],
        };
        let page = encode(&branch, AT, 2, 0, 128);
        assert_eq!(&page[4..16], &[2, 2, 3, 0, 3, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(
            &page[16..46],
            &[
                2, 0, 0, 0, 1, 0, 0, 0, 9, 0, 0, 0, 3, 0, 0, 0, 44, 1, 0, 0, 2, 0, 0, 0, 1, 0, 1,
                0, b'm', b't'
            ]
        );
        assert!(page[46..].iter().all(|&b| b == 0));
        assert!(same(&decode(&page, AT, 2, 0, None, None).unwrap(), &branch));
        assert!(decode(&page, AT, 1, 0, None, None).is_err());
        assert!(decode(&page, AT, 0, 0, None, None).is_err());
    }

    #[test]
    fn a_page_read_as_another_or_from_another_place_is_damage() {
        let page = encode(&leaf(), AT, 0, 1, 128);
        let err = |at: PageRef, bytes: &[u8]| match decode(bytes, at, 0, 1, None, None) {
            Err(Error::Corruption {
                offset,
                reason: CorruptionReason::IndexPage,
            }) => offset,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            err(
                PageRef {
                    page: 8,
                    generation: 3
                },
                &page
            ),
            8 * 128
        );
        assert_eq!(
            err(
                PageRef {
                    page: 7,
                    generation: 4
                },
                &page
            ),
            7 * 128
        );
        for i in [0, 4, 6, 20, 60, 127] {
            let mut bad = page.clone();
            bad[i] ^= 1;
            assert_eq!(err(AT, &bad), 7 * 128, "byte {i}");
        }
        assert_eq!(err(AT, &[0; 128]), 7 * 128);
    }

    /// `node` as page `AT`, with its checksum fixed after `change`.
    fn changed(node: &Node, height: u8, change: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
        let mut page = encode(node, AT, height, 0, 128);
        change(&mut page);
        seal(AT.page, &mut page);
        page
    }

    #[test]
    fn a_page_that_passes_its_checksum_is_still_checked() {
        let one = Node::Leaf {
            keys: keys_of(&[b"a", b"b"]),
            entries: vec![entry(1, 1, 1), entry(2, 1, 1)],
        };
        let bad = |page: Vec<u8>| decode(&page, AT, 0, 0, None, None).is_err();
        assert!(!bad(changed(&one, 0, |_| {})));
        assert!(
            bad(changed(&one, 0, |p| p[12] = 1)),
            "a next page in a leaf"
        );
        assert!(bad(changed(&one, 0, |p| p[6] = 0)), "an empty leaf");
        assert!(bad(changed(&one, 0, |p| p[6] = 3)), "a count past the keys");
        assert!(bad(changed(&one, 0, |p| p[45] = b'a')), "keys out of order");
        assert!(bad(changed(&one, 0, |p| p[16] = 0)), "an empty key");
        assert!(
            bad(changed(&one, 0, |p| p[16..18]
                .copy_from_slice(&1025u16.to_le_bytes()))),
            "a key too long"
        );
        assert!(bad(changed(&one, 0, |p| p[127] = 1)), "bytes past the keys");
        assert!(bad(changed(&one, 0, |p| p[4] = 3)), "a blob read as a leaf");
        let branch = Node::Branch {
            keys: keys_of(&[b"m"]),
            children: vec![
                PageRef {
                    page: 2,
                    generation: 1,
                },
                PageRef {
                    page: 3,
                    generation: 1,
                },
            ],
        };
        assert!(!bad_branch(changed(&branch, 1, |_| {})));
        assert!(
            bad_branch(changed(&branch, 1, |p| p[16] = 1)),
            "a child at a meta page"
        );
        assert!(
            bad_branch(changed(&branch, 1, |p| p[20] = 0)),
            "a child of generation 0"
        );
        assert!(
            bad_branch(changed(&branch, 1, |p| p[6] = 1)),
            "a branch of one child"
        );
    }

    fn bad_branch(page: Vec<u8>) -> bool {
        decode(&page, AT, 1, 0, None, None).is_err()
    }

    #[test]
    fn keys_outside_the_parents_bounds_are_damage() {
        let page = encode(&leaf(), AT, 0, 1, 128);
        let ok = |lower: Option<&[u8]>, upper: Option<&[u8]>| {
            decode(&page, AT, 0, 1, lower, upper).is_ok()
        };
        assert!(ok(Some(b"apple"), Some(b"b\0")));
        assert!(!ok(Some(b"apple\0"), None));
        assert!(!ok(None, Some(b"b")));
    }

    #[test]
    fn a_leaf_of_two_longest_keys_fits_a_4096_byte_page() {
        let (a, b) = (vec![1u8; MAX_KEY_LEN], vec![2u8; MAX_KEY_LEN]);
        let node = Node::Leaf {
            keys: keys_of(&[&a, &b]),
            entries: vec![entry(0, 0, 1029), entry(1, 0, 1029)],
        };
        assert_eq!(leaf_size(2, 2 * MAX_KEY_LEN), 2092);
        let page = encode(&node, AT, 0, 5, 4096);
        assert!(same(&decode(&page, AT, 0, 5, None, None).unwrap(), &node));
        assert_eq!(branch_size(4, 3 * MAX_KEY_LEN), 3126);
    }

    #[test]
    fn a_blob_spans_pages_that_name_the_next() {
        let blob: Vec<u8> = (0..250u8).collect();
        let pages = encode_blob(&blob, &[5, 3, 9], 4, 128);
        assert_eq!(blob_pages(250, 128), 3);
        assert_eq!(pages.len(), 3);
        assert_eq!(&pages[0][4..16], &[3, 0, 112, 0, 4, 0, 0, 0, 3, 0, 0, 0]);
        assert_eq!(&pages[1][4..16], &[3, 0, 112, 0, 4, 0, 0, 0, 9, 0, 0, 0]);
        assert_eq!(&pages[2][4..16], &[3, 0, 26, 0, 4, 0, 0, 0, 0, 0, 0, 0]);
        let file = |p: u32, buf: &mut [u8]| {
            let i = [5, 3, 9].iter().position(|&q| q == p).unwrap();
            buf.copy_from_slice(&pages[i]);
            Ok(())
        };
        let first = PageRef {
            page: 5,
            generation: 4,
        };
        assert_eq!(decode_blob(first, 250, 128, file).unwrap(), blob);
        let wrong = |r: Result<Vec<u8>, Error>| match r {
            Err(Error::Corruption {
                offset,
                reason: CorruptionReason::IndexPage,
            }) => offset / 128,
            other => panic!("{other:?}"),
        };
        assert_eq!(wrong(decode_blob(first, 251, 128, file)), 9);
        assert_eq!(wrong(decode_blob(first, 200, 128, file)), 3);
        assert_eq!(wrong(decode_blob(first, 112, 128, file)), 5);
        assert_eq!(
            wrong(decode_blob(
                PageRef {
                    page: 5,
                    generation: 3
                },
                250,
                128,
                file
            )),
            5
        );
    }

    #[test]
    fn a_link_below_the_first_data_page_is_damage_at_the_page_holding_it() {
        let blob: Vec<u8> = (0..250u8).collect();
        let pages = encode_blob(&blob, &[5, 3, 1], 4, 128);
        let file = |p: u32, buf: &mut [u8]| {
            let i = [5, 3].iter().position(|&q| q == p).unwrap();
            buf.copy_from_slice(&pages[i]);
            Ok(())
        };
        let first = PageRef {
            page: 5,
            generation: 4,
        };
        match decode_blob(first, 250, 128, file) {
            Err(Error::Corruption {
                offset,
                reason: CorruptionReason::IndexPage,
            }) => assert_eq!(offset, 3 * 128),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_count_the_page_cannot_hold_is_damage_before_room_is_made_for_it() {
        let one = Node::Leaf {
            keys: keys_of(&[b"a"]),
            entries: vec![entry(1, 1, 1)],
        };
        let leaf = changed(&one, 0, |p| {
            p[6..8].copy_from_slice(&u16::MAX.to_le_bytes())
        });
        let branch = Node::Branch {
            keys: keys_of(&[b"m"]),
            children: vec![
                PageRef {
                    page: 2,
                    generation: 1,
                },
                PageRef {
                    page: 3,
                    generation: 1,
                },
            ],
        };
        let wide = changed(&branch, 1, |p| {
            p[6..8].copy_from_slice(&12u16.to_le_bytes())
        });
        RESERVED.with(|most| most.set(0));
        assert!(decode(&leaf, AT, 0, 0, None, None).is_err());
        assert!(decode(&wide, AT, 1, 0, None, None).is_err());
        assert_eq!(RESERVED.with(|most| most.get()), 0);
        let fits = changed(&branch, 1, |p| {
            p[6..8].copy_from_slice(&11u16.to_le_bytes())
        });
        assert!(decode(&fits, AT, 1, 0, None, None).is_err());
        assert_eq!(RESERVED.with(|most| most.get()), 11);
    }

    #[test]
    fn pages_are_written_in_runs_of_consecutive_ids() {
        let fs = MemFs::new();
        let file = fs.open_or_create_pages(std::path::Path::new("/i")).unwrap();
        let page = |b: u8| vec![b; 128];
        let mut pages = vec![(4, page(4)), (2, page(2)), (3, page(3)), (9, page(9))];
        let steps = fs.steps();
        write(&file, &mut pages).unwrap();
        assert_eq!(fs.steps() - steps, 2);
        let data = fs.read(std::path::Path::new("/i")).unwrap();
        assert_eq!(data.len(), 10 * 128);
        assert!(data[..256].iter().all(|&b| b == 0));
        for p in [2u8, 3, 4, 9] {
            assert!(data[usize::from(p) * 128..][..128].iter().all(|&b| b == p));
        }
        let mut buf = vec![0; 128];
        read(&file, 9, &mut buf).unwrap();
        assert_eq!(buf, page(9));
        assert!(matches!(
            read(&file, 10, &mut buf),
            Err(Error::Corruption { offset: 1280, .. })
        ));
    }

    #[test]
    fn a_write_of_more_than_a_mebibyte_of_pages_is_split() {
        let fs = MemFs::new();
        let file = fs.open_or_create_pages(std::path::Path::new("/i")).unwrap();
        let mut pages: Vec<(u32, Vec<u8>)> = (2..2 + 300).map(|p| (p, vec![1; 4096])).collect();
        let steps = fs.steps();
        write(&file, &mut pages).unwrap();
        assert_eq!(fs.steps() - steps, 2);
        assert_eq!(
            fs.read(std::path::Path::new("/i")).unwrap().len(),
            302 * 4096
        );
    }

    fn key() -> impl Strategy<Value = Vec<u8>> {
        prop_oneof![
            prop::collection::vec(0..3u8, 1..10),
            prop::collection::vec(any::<u8>(), 1..40),
        ]
    }

    proptest! {
        #[test]
        fn any_node_that_fits_round_trips(
            mut ks in prop::collection::btree_set(key(), 1..20),
            offsets in prop::collection::vec(any::<u64>(), 20),
            id_len in 0..=5u16,
            size in prop::sample::select(vec![128usize, 256, 4096]),
            height in 0..3u8,
        ) {
            let mut bytes = 0;
            ks.retain(|k| { bytes += k.len() + 14; bytes + 16 <= size });
            prop_assume!(ks.len() >= 2);
            let keys: Vec<&[u8]> = ks.iter().map(Vec::as_slice).collect();
            let node = if height == 0 {
                Node::Leaf {
                    keys: keys_of(&keys),
                    entries: keys.iter().zip(&offsets).map(|(k, &o)| entry(o, o as u32, k.len() as u16 + id_len)).collect(),
                }
            } else {
                Node::Branch {
                    keys: keys_of(&keys[1..]),
                    children: offsets[..keys.len()].iter().map(|&o| PageRef { page: (o as u32).max(2), generation: (o >> 32) as u32 | 1 }).collect(),
                }
            };
            let page = encode(&node, AT, height, id_len, size);
            prop_assert!(same(&decode(&page, AT, height, id_len, None, None).unwrap(), &node));
            round_trip(AT.page, page, false);
        }
    }
}
