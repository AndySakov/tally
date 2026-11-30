//! The meta pages of `tally.index`, and the state a meta page names.
//!
//! Pages 0 and 1 are meta pages. Checkpoint `g` writes page `g & 1`, so it
//! never writes over the meta `open` would use if it failed, and `open`
//! takes the valid one of the higher generation. Only the first 128 bytes
//! are covered by the checksum, little-endian:
//!
//! ```text
//! 0   checksum u32    CRC32C of the page id, then bytes 4 to 128
//! 4   magic "TLYI"
//! 8   version u8      4
//! 9   slot u8         the page id
//! 10  zero u16
//! 12  page_size u32
//! 16  generation u64  from 1, never with its low 32 bits 0
//! 24  end u64         the log's end the roots reflect
//! 32  replay u64      where replay starts: end, or base if lower
//! 40  base u64        the unrepointed reservation's base, or u64::MAX
//! 48  copies_end u64  where its copies end, or 0
//! 56  pages u32       every page at or past it is free
//! 60  state page u32, generation u32, length u32
//! 72  zeros to 128
//! ```
//!
//! The state is a blob: the root and count of every table, the length and
//! live bytes of every segment, and the bases of the segments the
//! unrepointed reservation cleans, then the CRC-64/NVME of all of it.

#![cfg_attr(not(test), allow(dead_code))]

use crc_fast::CrcAlgorithm;

use super::page::{self, FIRST_DATA, MAX_PAGE, MIN_PAGE, PageRef};
use crate::fs::PageFile;
use crate::{CorruptionReason, Error, UnsupportedReason};

pub(super) const VERSION: u8 = 4;
const MAGIC: &[u8; 4] = b"TLYI";
const COVERED: usize = 128;

/// A compaction's copies that the index does not point at yet: they sit
/// at `base` to `copies_end` in the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Unrepointed {
    pub base: u64,
    pub copies_end: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Meta {
    pub page_size: u32,
    pub generation: u64,
    pub end: u64,
    pub unrepointed: Option<Unrepointed>,
    pub pages: u32,
    pub state: PageRef,
    pub state_len: u32,
}

impl Meta {
    /// Where replay starts: the log's end the roots reflect, or the base
    /// of copies they don't point at yet, if lower.
    pub(super) fn replay(&self) -> u64 {
        self.unrepointed.map_or(self.end, |u| u.base.min(self.end))
    }

    fn slot(&self) -> u32 {
        (self.generation & 1) as u32
    }

    /// The meta page, `page_size` bytes.
    pub(super) fn encode(&self) -> Vec<u8> {
        let slot = self.slot();
        let mut out = vec![0; self.page_size as usize];
        let (base, copies_end) = self
            .unrepointed
            .map_or((u64::MAX, 0), |u| (u.base, u.copies_end));
        out[4..8].copy_from_slice(MAGIC);
        out[8] = VERSION;
        out[9] = slot as u8;
        out[12..16].copy_from_slice(&self.page_size.to_le_bytes());
        for (at, value) in [
            (16, self.generation),
            (24, self.end),
            (32, self.replay()),
            (40, base),
            (48, copies_end),
        ] {
            out[at..at + 8].copy_from_slice(&value.to_le_bytes());
        }
        for (at, value) in [
            (56, self.pages),
            (60, self.state.page),
            (64, self.state.generation),
            (68, self.state_len),
        ] {
            out[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
        let sum = checksum(slot, &out);
        out[..4].copy_from_slice(&sum.to_le_bytes());
        out
    }
}

fn checksum(slot: u32, page: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(&slot.to_le_bytes()), &page[4..COVERED])
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

/// The meta page in `slot`, read from `offset`: its first `COVERED` bytes.
pub(super) fn decode(slot: u32, offset: u64, bytes: &[u8]) -> Result<Meta, Error> {
    let damaged = Error::Corruption {
        offset,
        reason: CorruptionReason::IndexPage,
    };
    if bytes.len() < COVERED || u32_at(bytes, 0) != checksum(slot, bytes) || &bytes[4..8] != MAGIC {
        return Err(damaged);
    }
    if bytes[8] != VERSION {
        return Err(Error::Unsupported {
            offset,
            reason: UnsupportedReason::OtherFormat,
        });
    }
    let page_size = u32_at(bytes, 12);
    let generation = u64_at(bytes, 16);
    let end = u64_at(bytes, 24);
    let (base, copies_end) = (u64_at(bytes, 40), u64_at(bytes, 48));
    let unrepointed = (base != u64::MAX).then_some(Unrepointed { base, copies_end });
    let meta = Meta {
        page_size,
        generation,
        end,
        unrepointed,
        pages: u32_at(bytes, 56),
        state: PageRef {
            page: u32_at(bytes, 60),
            generation: u32_at(bytes, 64),
        },
        state_len: u32_at(bytes, 68),
    };
    let size = page_size as usize;
    let valid = u32::from(bytes[9]) == slot
        && bytes[10..12] == [0, 0]
        && page::valid_size(size)
        && offset == u64::from(slot) * u64::from(page_size)
        && generation as u32 != 0
        && meta.slot() == slot
        && u64_at(bytes, 32) == meta.replay()
        && unrepointed.map_or(copies_end == 0, |u| u.copies_end >= u.base)
        && meta.pages >= FIRST_DATA
        && meta.state.page >= FIRST_DATA
        && meta.state.generation == generation as u32
        && meta.state.page < meta.pages
        && meta.state_len > 0
        && page::blob_pages(meta.state_len as usize, size) as u64
            <= u64::from(meta.pages - FIRST_DATA)
        && bytes[72..COVERED].iter().all(|&b| b == 0);
    if valid { Ok(meta) } else { Err(damaged) }
}

/// The generation of the checkpoint after one of `generation`. Pages name
/// theirs by its low 32 bits, and 0 there means no page, so a generation
/// whose low 32 bits are 0 is skipped, with the one after it, so that the
/// slot still alternates and a checkpoint never overwrites the last meta.
pub(super) fn after(generation: u64) -> u64 {
    let next = generation + 1;
    if next as u32 == 0 { next + 2 } else { next }
}

/// The meta page a file's `open` uses: the valid one of the higher
/// generation, among those whose pages the file is long enough to hold. When page 0 is not valid, page 1 is looked for at every
/// page size. Otherwise, why none is: a failed read, or another version,
/// if either meta page gives one, since then which is newer is unknown.
pub(super) fn newest<P: PageFile>(file: &P) -> Result<Meta, Error> {
    let len = file.size()?;
    let read = |slot: u32, offset: u64| {
        let mut buf = [0; COVERED];
        match file.read_exact_at(&mut buf, offset) {
            Ok(()) => decode(slot, offset, &buf).and_then(|meta| {
                let used = u64::from(meta.pages) * u64::from(meta.page_size);
                if used <= len {
                    Ok(meta)
                } else {
                    Err(Error::Corruption {
                        offset,
                        reason: CorruptionReason::IndexPage,
                    })
                }
            }),
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => Err(Error::Corruption {
                offset,
                reason: CorruptionReason::IndexPage,
            }),
            Err(err) => Err(Error::Io(err)),
        }
    };
    let first = read(0, 0);
    let second = match &first {
        Ok(meta) => read(1, u64::from(meta.page_size)),
        Err(_) => (MIN_PAGE.ilog2()..=MAX_PAGE.ilog2())
            .map(|log| read(1, 1 << log))
            .find(|found| !matches!(found, Err(Error::Corruption { .. })))
            .unwrap_or(Err(Error::Corruption {
                offset: MIN_PAGE as u64,
                reason: CorruptionReason::IndexPage,
            })),
    };
    match (first, second) {
        (Err(err @ (Error::Io(_) | Error::Unsupported { .. })), _)
        | (_, Err(err @ (Error::Io(_) | Error::Unsupported { .. }))) => Err(err),
        (Ok(a), Ok(b)) => Ok(if a.generation > b.generation { a } else { b }),
        (Ok(meta), Err(_)) | (Err(_), Ok(meta)) => Ok(meta),
        (Err(err), Err(_)) => Err(err),
    }
}

/// A table's root page, its height and how many keys it holds. An empty
/// table has no root page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Root {
    pub id: u32,
    pub root: Option<PageRef>,
    pub height: u8,
    pub len: u64,
}

/// A segment's base, its length and how many of its bytes are live.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Live {
    pub base: u64,
    pub len: u64,
    pub live: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct State {
    pub tables: Vec<Root>,
    pub segments: Vec<Live>,
    /// The bases of the segments the unrepointed reservation cleans.
    pub chosen: Vec<u64>,
}

const ROOT: usize = 21;
const LIVE: usize = 24;

impl State {
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(
            13 + self.tables.len() * ROOT + self.segments.len() * LIVE + self.chosen.len() * 8 + 8,
        );
        out.push(VERSION);
        out.extend_from_slice(&(self.tables.len() as u32).to_le_bytes());
        for root in &self.tables {
            let at = root.root.unwrap_or(PageRef {
                page: 0,
                generation: 0,
            });
            out.extend_from_slice(&root.id.to_le_bytes());
            out.extend_from_slice(&at.page.to_le_bytes());
            out.extend_from_slice(&at.generation.to_le_bytes());
            out.push(root.height);
            out.extend_from_slice(&root.len.to_le_bytes());
        }
        out.extend_from_slice(&(self.segments.len() as u32).to_le_bytes());
        for segment in &self.segments {
            for value in [segment.base, segment.len, segment.live] {
                out.extend_from_slice(&value.to_le_bytes());
            }
        }
        out.extend_from_slice(&(self.chosen.len() as u32).to_le_bytes());
        for base in &self.chosen {
            out.extend_from_slice(&base.to_le_bytes());
        }
        let sum = crc_fast::checksum(CrcAlgorithm::Crc64Nvme, &out);
        out.extend_from_slice(&sum.to_le_bytes());
        out
    }

    /// The state in `bytes`, read from the blob at `offset` in the file.
    pub(super) fn decode(bytes: &[u8], offset: u64) -> Result<State, Error> {
        parse(bytes).ok_or(Error::Corruption {
            offset,
            reason: CorruptionReason::IndexPage,
        })
    }
}

/// Reads fields, failing past the end.
struct Fields<'a>(&'a [u8]);

impl Fields<'_> {
    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }

    fn u32(&mut self) -> Option<u32> {
        self.take().map(u32::from_le_bytes)
    }

    fn u64(&mut self) -> Option<u64> {
        self.take().map(u64::from_le_bytes)
    }

    /// A count of items of `size` bytes each, if that many could follow.
    fn count(&mut self, size: usize) -> Option<usize> {
        let n = self.u32()? as usize;
        (n.checked_mul(size)? <= self.0.len()).then_some(n)
    }
}

fn increasing<T: PartialOrd>(items: impl IntoIterator<Item = T>) -> bool {
    let mut last = None;
    items.into_iter().all(|item| {
        let ok = last.as_ref().is_none_or(|last| *last < item);
        last = Some(item);
        ok
    })
}

fn parse(bytes: &[u8]) -> Option<State> {
    let (body, sum) = bytes.split_last_chunk::<8>()?;
    if crc_fast::checksum(CrcAlgorithm::Crc64Nvme, body) != u64::from_le_bytes(*sum) {
        return None;
    }
    let mut f = Fields(body);
    if f.take::<1>()? != [VERSION] {
        return None;
    }
    let mut state = State::default();
    for _ in 0..f.count(ROOT)? {
        let id = f.u32()?;
        let at = PageRef {
            page: f.u32()?,
            generation: f.u32()?,
        };
        let height = f.take::<1>()?[0];
        let len = f.u64()?;
        let root = match (at.page, at.generation, height, len) {
            (0, 0, 0, 0) => None,
            (page, generation, height, len)
                if page >= FIRST_DATA && generation > 0 && height < 64 && len > 0 =>
            {
                Some(at)
            }
            _ => return None,
        };
        state.tables.push(Root {
            id,
            root,
            height,
            len,
        });
    }
    for _ in 0..f.count(LIVE)? {
        let (base, len, live) = (f.u64()?, f.u64()?, f.u64()?);
        if live > len {
            return None;
        }
        state.segments.push(Live { base, len, live });
    }
    for _ in 0..f.count(8)? {
        state.chosen.push(f.u64()?);
    }
    let listed = |base: &u64| {
        state
            .segments
            .binary_search_by_key(base, |s| s.base)
            .is_ok()
    };
    let valid = f.0.is_empty()
        && increasing(state.tables.iter().map(|t| t.id))
        && increasing(state.segments.iter().map(|s| s.base))
        && increasing(state.chosen.iter())
        && state.chosen.iter().all(listed);
    valid.then_some(state)
}

/// Decodes `page` as a meta page in either slot, and `state` as a state,
/// and checks that whatever decodes encodes back to the same bytes. With
/// `fix`, their checksums are set first.
pub(crate) fn round_trip(page: &[u8], state: &[u8], fix: bool) {
    for slot in [0, 1] {
        if page.len() < COVERED {
            break;
        }
        let mut page = page.to_vec();
        if fix {
            let sum = checksum(slot, &page);
            page[..4].copy_from_slice(&sum.to_le_bytes());
        }
        let offset = u64::from(slot) * u64::from(u32_at(&page, 12));
        if let Ok(meta) = decode(slot, offset, &page) {
            assert_eq!(&meta.encode()[..COVERED], &page[..COVERED]);
        }
    }
    let mut state = state.to_vec();
    if fix && let Some(at) = state.len().checked_sub(8) {
        let sum = crc_fast::checksum(CrcAlgorithm::Crc64Nvme, &state[..at]);
        state[at..].copy_from_slice(&sum.to_le_bytes());
    }
    if let Ok(decoded) = State::decode(&state, 0) {
        assert_eq!(decoded.encode(), state);
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::fs::Fs;
    use crate::mem_fs::MemFs;

    fn meta(generation: u64) -> Meta {
        Meta {
            page_size: 256,
            generation,
            end: 1000,
            unrepointed: Some(Unrepointed {
                base: 700,
                copies_end: 900,
            }),
            pages: 40,
            state: PageRef {
                page: 30,
                generation: generation as u32,
            },
            state_len: 600,
        }
    }

    #[test]
    fn a_meta_page_is_laid_out_as_the_format_says() {
        let page = meta(5).encode();
        assert_eq!(page.len(), 256);
        assert_eq!(&page[4..12], b"TLYI\x04\x01\0\0");
        assert_eq!(u32_at(&page, 12), 256);
        assert_eq!(
            [16, 24, 32, 40, 48].map(|at| u64_at(&page, at)),
            [5, 1000, 700, 700, 900]
        );
        assert_eq!(
            [56, 60, 64, 68].map(|at| u32_at(&page, at)),
            [40, 30, 5, 600]
        );
        assert!(page[72..].iter().all(|&b| b == 0));
        assert_eq!(decode(1, 256, &page).unwrap(), meta(5));
        let none = Meta {
            unrepointed: None,
            ..meta(4)
        }
        .encode();
        assert_eq!(
            [32, 40, 48].map(|at| u64_at(&none, at)),
            [1000, u64::MAX, 0]
        );
        assert_eq!(decode(0, 0, &none).unwrap().replay(), 1000);
    }

    #[test]
    fn a_meta_page_is_checked() {
        let damaged = |r: Result<Meta, Error>| {
            matches!(
                r,
                Err(Error::Corruption {
                    reason: CorruptionReason::IndexPage,
                    ..
                })
            )
        };
        let page = meta(5).encode();
        assert!(damaged(decode(0, 0, &page)), "in the other slot");
        assert!(
            damaged(decode(1, 128, &page)),
            "at another page size's offset"
        );
        let mut torn = page.clone();
        torn[100] = 1;
        assert!(damaged(decode(1, 256, &torn)));
        let mut odd_in_0 = page.clone();
        odd_in_0[9] = 0;
        let sum = checksum(0, &odd_in_0);
        odd_in_0[..4].copy_from_slice(&sum.to_le_bytes());
        assert!(damaged(decode(0, 0, &odd_in_0)), "generation 5 in slot 0");
        let mut past = page.clone();
        past[200] = 1;
        assert_eq!(
            decode(1, 256, &past).unwrap(),
            meta(5),
            "past the covered bytes"
        );
        let mut other = page.clone();
        other[8] = 5;
        let sum = checksum(1, &other);
        other[..4].copy_from_slice(&sum.to_le_bytes());
        assert!(matches!(
            decode(1, 256, &other),
            Err(Error::Unsupported {
                offset: 256,
                reason: UnsupportedReason::OtherFormat
            })
        ));
        let sealed = |change: fn(&mut Meta)| {
            let mut m = meta(5);
            change(&mut m);
            let page = m.encode();
            decode(1, 256, &page)
        };
        assert!(damaged(sealed(|m| m.state.generation = 4)));
        assert!(damaged(sealed(|m| m.state_len = 0)));
        assert!(damaged(sealed(|m| m.state.page = 1)));
        assert!(
            damaged(sealed(|m| m.state.page = 40)),
            "a state past the last page"
        );
        assert!(
            damaged(sealed(|m| m.state_len = 39 * 240)),
            "a state longer than the file"
        );
        assert!(damaged(sealed(|m| m.pages = 1)));
        assert!(damaged(sealed(|m| m.unrepointed = Some(Unrepointed {
            base: 700,
            copies_end: 600
        }))));
        assert!(sealed(|m| m.state.page = 39).is_ok());
        assert!(sealed(|m| m.state_len = 38 * 240).is_ok());
    }

    /// A file of the 40 pages of 256 bytes `meta` says, with `pages` at
    /// their offsets.
    fn file_with(pages: &[(u64, Vec<u8>)]) -> (MemFs, crate::mem_fs::MemPages) {
        let fs = MemFs::new();
        let file = fs.open_or_create_pages(Path::new("/i")).unwrap();
        page_file_write(&file, &[0; 40 * 256], 0);
        for (offset, bytes) in pages {
            page_file_write(&file, bytes, *offset);
        }
        (fs, file)
    }

    fn page_file_write(file: &crate::mem_fs::MemPages, bytes: &[u8], offset: u64) {
        PageFile::write_all_at(file, bytes, offset).unwrap();
    }

    #[test]
    fn a_generation_whose_low_32_bits_are_0_is_never_valid() {
        let wrapped = Meta {
            generation: 1 << 32,
            state: PageRef {
                page: 30,
                generation: 0,
            },
            ..meta(4)
        };
        assert!(matches!(
            decode(0, 0, &wrapped.encode()),
            Err(Error::Corruption {
                offset: 0,
                reason: CorruptionReason::IndexPage
            })
        ));
        let next = Meta {
            generation: (1 << 32) + 1,
            state: PageRef {
                page: 30,
                generation: 1,
            },
            ..meta(5)
        };
        assert_eq!(decode(1, 256, &next.encode()).unwrap(), next);
        assert_eq!(after(5), 6);
        assert_eq!(after(u64::from(u32::MAX)), (1 << 32) + 2);
        assert_eq!(after((1 << 32) + 2), (1 << 32) + 3);
    }

    fn slot_of(generation: u64) -> u32 {
        Meta {
            generation,
            ..meta(4)
        }
        .slot()
    }

    #[test]
    fn the_checkpoint_after_the_wrap_takes_the_other_slot() {
        let last = u64::from(u32::MAX);
        assert_eq!((slot_of(last), slot_of(after(last))), (1, 0));
    }

    proptest::proptest! {
        #[test]
        fn every_checkpoint_takes_the_other_slot_with_a_page_generation(
            wraps in 0..u64::from(u32::MAX),
            back in 1..9u64,
        ) {
            let generation = (wraps << 32) + (1 << 32) - back;
            let next = after(generation);
            proptest::prop_assert_ne!(slot_of(generation), slot_of(next));
            proptest::prop_assert_ne!(next as u32, 0);
            proptest::prop_assert!(next > generation);
        }
    }

    #[test]
    fn a_meta_naming_more_pages_than_the_file_holds_is_not_used() {
        let past = Meta {
            pages: u32::MAX,
            ..meta(5)
        };
        let (_, file) = file_with(&[(0, meta(4).encode()), (256, past.encode())]);
        assert_eq!(newest(&file).unwrap().generation, 4);
        let (_, file) = file_with(&[(256, past.encode())]);
        assert!(matches!(
            newest(&file),
            Err(Error::Corruption { offset: 0, .. })
        ));
        let one_short = Meta {
            pages: 41,
            ..meta(5)
        };
        let (_, file) = file_with(&[(0, meta(4).encode()), (256, one_short.encode())]);
        assert_eq!(newest(&file).unwrap().generation, 4);
    }

    #[test]
    fn open_takes_the_newer_valid_meta() {
        let (_, file) = file_with(&[(0, meta(4).encode()), (256, meta(5).encode())]);
        assert_eq!(newest(&file).unwrap().generation, 5);
        let (_, file) = file_with(&[(0, meta(6).encode()), (256, meta(5).encode())]);
        assert_eq!(newest(&file).unwrap().generation, 6);
        let mut torn = meta(6).encode();
        torn[20] ^= 1;
        let (_, file) = file_with(&[(0, torn.clone()), (256, meta(5).encode())]);
        assert_eq!(
            newest(&file).unwrap().generation,
            5,
            "page 1 found with page 0 torn"
        );
        let (_, file) = file_with(&[(0, meta(6).encode()), (256, vec![0; 256])]);
        assert_eq!(newest(&file).unwrap().generation, 6);
        let (_, file) = file_with(&[(256, meta(1).encode())]);
        assert_eq!(
            newest(&file).unwrap().generation,
            1,
            "a first checkpoint, page 0 still zeros"
        );
        let (_, file) = file_with(&[(0, torn), (256, vec![0; 256])]);
        assert!(matches!(
            newest(&file),
            Err(Error::Corruption { offset: 0, .. })
        ));
        let (_, file) = file_with(&[]);
        assert!(matches!(
            newest(&file),
            Err(Error::Corruption { offset: 0, .. })
        ));
        let mut other = meta(4).encode();
        other[8] = 5;
        let sum = checksum(0, &other);
        other[..4].copy_from_slice(&sum.to_le_bytes());
        let (_, file) = file_with(&[(0, other), (256, meta(5).encode())]);
        assert!(matches!(
            newest(&file),
            Err(Error::Unsupported { offset: 0, .. })
        ));
    }

    fn state() -> State {
        State {
            tables: vec![
                Root {
                    id: 0,
                    root: Some(PageRef {
                        page: 9,
                        generation: 3,
                    }),
                    height: 2,
                    len: 5000,
                },
                Root {
                    id: 1,
                    root: None,
                    height: 0,
                    len: 0,
                },
                Root {
                    id: 7,
                    root: Some(PageRef {
                        page: 2,
                        generation: 1,
                    }),
                    height: 0,
                    len: 1,
                },
            ],
            segments: vec![
                Live {
                    base: 0,
                    len: 4096,
                    live: 100,
                },
                Live {
                    base: 4096,
                    len: 800,
                    live: 800,
                },
            ],
            chosen: vec![4096],
        }
    }

    #[test]
    fn a_state_round_trips_and_is_checked() {
        let bytes = state().encode();
        assert_eq!(bytes.len(), 1 + 4 + 3 * 21 + 4 + 2 * 24 + 4 + 8 + 8);
        assert_eq!(&bytes[..9], &[4, 3, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(State::decode(&bytes, 0).unwrap(), state());
        round_trip(&meta(5).encode(), &bytes, false);
        round_trip(&meta(5).encode(), &bytes, true);
        let bad = |change: fn(&mut State)| {
            let mut s = state();
            change(&mut s);
            State::decode(&s.encode(), 512).unwrap_err()
        };
        let at = |err: Error| match err {
            Error::Corruption {
                offset,
                reason: CorruptionReason::IndexPage,
            } => offset,
            other => panic!("{other:?}"),
        };
        assert_eq!(at(bad(|s| s.tables.swap(0, 1))), 512);
        assert_eq!(at(bad(|s| s.tables[1].len = 3)), 512);
        assert_eq!(
            at(bad(|s| s.tables[0].root = Some(PageRef {
                page: 1,
                generation: 3
            }))),
            512
        );
        assert_eq!(at(bad(|s| s.segments[0].live = 4097)), 512);
        assert_eq!(at(bad(|s| s.chosen = vec![8])), 512);
        assert_eq!(at(bad(|s| s.chosen = vec![4096, 0])), 512);
        let mut flipped = bytes.clone();
        flipped[20] ^= 1;
        assert!(State::decode(&flipped, 0).is_err());
        assert!(State::decode(&bytes[..bytes.len() - 1], 0).is_err());
        assert!(State::decode(&[], 0).is_err());
        let mut huge = vec![4, 255, 255, 255, 255];
        let sum = crc_fast::checksum(CrcAlgorithm::Crc64Nvme, &huge);
        huge.extend_from_slice(&sum.to_le_bytes());
        assert!(State::decode(&huge, 0).is_err());
    }
}
