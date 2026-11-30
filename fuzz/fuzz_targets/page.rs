//! The pages of `tally.index`, from arbitrary bytes:
//!
//! - one page decoded as a leaf, a branch, a page of the state blob, a
//!   meta page and the state;
//! - the meta pages of a file, page 1 looked for at every page size when
//!   page 0 is not valid;
//! - a blob over several pages;
//! - the free pages, under takes, put-backs, retires and releases, against
//!   a model.
//!
//! Decoding must never panic, and whatever decodes must meet every
//! invariant and encode back to the same bytes. With `fix`, checksums are
//! set first, so the fuzzer reaches the checks behind them.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use tally::fuzz::FreeOp;

#[derive(Arbitrary, Debug)]
enum Input {
    Page {
        size: u8,
        page: u32,
        fix: bool,
        bytes: Vec<u8>,
    },
    Newest {
        first: Vec<u8>,
        second: Vec<u8>,
        second_size: u8,
        len: u16,
    },
    Blob {
        size: u8,
        pages: Vec<Vec<u8>>,
        first: u8,
        len: u16,
        fix: bool,
    },
    Free {
        end: u8,
        ops: Vec<FreeOp>,
    },
}

fn size(log: u8) -> usize {
    128 << (log % 10)
}

fuzz_target!(|input: Input| {
    match input {
        Input::Page {
            size: log,
            page,
            fix,
            mut bytes,
        } => {
            bytes.truncate(size(log));
            tally::fuzz::index_page(page, size(log), &bytes, fix);
        }
        Input::Newest {
            first,
            second,
            second_size,
            len,
        } => {
            let second_at = size(second_size) as u64;
            tally::fuzz::index_newest(&first, &second, second_at, u64::from(len) * 64);
        }
        Input::Blob {
            size: log,
            mut pages,
            first,
            len,
            fix,
        } => {
            pages.truncate(16);
            tally::fuzz::index_blob(
                size(log % 3),
                pages,
                u32::from(first % 16),
                usize::from(len),
                fix,
            );
        }
        Input::Free { end, ops } => tally::fuzz::index_free(end, &ops),
    }
});
