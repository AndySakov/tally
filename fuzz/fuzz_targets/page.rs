//! Decodes arbitrary bytes as a page of `tally.index`: a leaf, a branch, a
//! page of the state blob, a meta page, and the state itself.
//!
//! Decoding must never panic, and whatever decodes must meet every
//! invariant and encode back to the same bytes. With `fix`, the page's
//! checksum is set first, so the fuzzer reaches the checks behind it.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
struct Input {
    size: u8,
    page: u32,
    fix: bool,
    bytes: Vec<u8>,
}

fuzz_target!(|input: Input| {
    let size = 128usize << (input.size % 10);
    let mut bytes = input.bytes;
    bytes.truncate(size);
    tally::fuzz::index_page(input.page, size, &bytes, input.fix);
});
