//! What the `page` fuzz target runs: meta pages read from a file, blobs
//! over several pages, and the free pages against a model.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::free::Free;
use super::meta;
use super::page::{self, FIRST_DATA, PageRef};
use crate::fs::{Fs, PageFile};
use crate::mem_fs::MemFs;

/// Reads the meta pages of a file holding `first` at offset 0 and `second`
/// at `second_at`, `len` bytes long, and checks that a meta page `newest`
/// takes is where its slot says, and that the file holds its pages.
pub(crate) fn newest(first: &[u8], second: &[u8], second_at: u64, len: u64) {
    let fs = MemFs::new();
    let file = fs.open_or_create_pages(Path::new("/i")).unwrap();
    file.write_all_at(first, 0).unwrap();
    file.write_all_at(second, second_at).unwrap();
    if file.size().unwrap() < len {
        file.write_all_at(&[0], len - 1).unwrap();
    }
    let size = file.size().unwrap();
    let Ok(found) = meta::newest(&file) else {
        return;
    };
    let offset = (found.generation & 1) * u64::from(found.page_size);
    let mut bytes = vec![0; found.page_size as usize];
    file.read_exact_at(&mut bytes[..128], offset).unwrap();
    assert_eq!(&found.encode()[..128], &bytes[..128]);
    assert!(u64::from(found.pages) * u64::from(found.page_size) <= size);
}

/// Decodes a blob of `len` bytes from the first of `pages`, page `i`
/// having id `i + 2`, and checks that what decodes encodes back to the
/// pages it was read from. With `fix`, each page's checksum is set first.
pub(crate) fn blob(page_size: usize, mut pages: Vec<Vec<u8>>, first: u32, len: usize, fix: bool) {
    for (i, bytes) in pages.iter_mut().enumerate() {
        bytes.resize(page_size, 0);
        if fix {
            page::seal(i as u32 + FIRST_DATA, bytes);
        }
    }
    let Some(first_page) = pages.get(first as usize) else {
        return;
    };
    let generation = u32::from_le_bytes(first_page[8..12].try_into().unwrap());
    let mut read = Vec::new();
    let decoded = page::decode_blob(
        PageRef {
            page: first + FIRST_DATA,
            generation,
        },
        len,
        page_size,
        |p, buf| {
            let bytes = p
                .checked_sub(FIRST_DATA)
                .and_then(|i| pages.get(i as usize))
                .ok_or_else(|| page::damaged(p, page_size))?;
            buf.copy_from_slice(bytes);
            read.push(p);
            Ok(())
        },
    );
    let Ok(blob) = decoded else {
        return;
    };
    let read_pages: Vec<Vec<u8>> = read
        .iter()
        .map(|&p| pages[(p - FIRST_DATA) as usize].clone())
        .collect();
    assert_eq!(
        page::encode_blob(&blob, &read, generation, page_size),
        read_pages
    );
}

#[derive(arbitrary::Arbitrary, Debug)]
pub enum FreeOp {
    Take(u8),
    PutBack(u8),
    Retire { generation: u8, held: u8 },
    Release(u8),
}

/// Runs `ops` on the free pages of a file of `end` pages, none free, and
/// on a model: the free pages a set, taken lowest first, then past the
/// end, which falls back over free pages that reach it.
pub(crate) fn free(end: u8, ops: &[FreeOp]) {
    let mut free = Free::new(u32::from(end));
    let mut model_end = u32::from(end).max(FIRST_DATA);
    let mut model: BTreeSet<u32> = BTreeSet::new();
    let mut retired: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    let mut held: Vec<Vec<std::ops::Range<u32>>> = Vec::new();
    let settle = |model: &mut BTreeSet<u32>, model_end: &mut u32| {
        while model.last().is_some_and(|&p| p + 1 == *model_end) {
            *model_end = model.pop_last().unwrap();
        }
    };
    for op in ops {
        match *op {
            FreeOp::Take(n) => {
                let n = u64::from(n % 64);
                let runs = free.take(n).expect("far below u32::MAX");
                let got: Vec<u32> = runs.iter().cloned().flatten().collect();
                let mut expected: Vec<u32> = model.iter().copied().take(n as usize).collect();
                for p in &expected {
                    model.remove(p);
                }
                while (expected.len() as u64) < n {
                    expected.push(model_end);
                    model_end += 1;
                }
                assert_eq!(got, expected);
                assert!(runs.iter().all(|r| !r.is_empty()));
                assert!(runs.windows(2).all(|w| w[0].end < w[1].start));
                if !runs.is_empty() {
                    held.push(runs);
                }
            }
            FreeOp::PutBack(i) if !held.is_empty() => {
                let runs = held.remove(usize::from(i) % held.len());
                free.put_back(&runs);
                model.extend(runs.into_iter().flatten());
                settle(&mut model, &mut model_end);
            }
            FreeOp::Retire {
                generation,
                held: i,
            } if !held.is_empty() => {
                let runs = held.remove(usize::from(i) % held.len());
                let pages: Vec<u32> = runs.into_iter().flatten().collect();
                free.retire(u64::from(generation), pages.iter().copied());
                retired
                    .entry(u64::from(generation))
                    .or_default()
                    .extend(pages);
            }
            FreeOp::Release(generation) => {
                free.release(u64::from(generation));
                let later = retired.split_off(&(u64::from(generation) + 1));
                for pages in std::mem::replace(&mut retired, later).into_values() {
                    model.extend(pages);
                }
                settle(&mut model, &mut model_end);
            }
            _ => {}
        }
        let waiting = retired.values().map(|p| p.len() as u64).sum();
        assert_eq!(free.counts(), (model.len() as u64, waiting));
        assert_eq!(free.end(), model_end);
    }
}
