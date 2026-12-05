#![forbid(unsafe_code)]

mod batch;
mod error;
mod filter;
pub mod fs;
mod hint;
mod index;
mod kv;
mod manifest;
#[cfg(any(test, fuzzing))]
mod mem_fs;
#[cfg(any(test, fuzzing))]
mod model;
mod options;
mod parity;
#[cfg(test)]
mod power_cut;
mod record;
mod segment;
mod store;

pub use batch::Batch;
pub use error::{CorruptionReason, Error, Field, UnsupportedReason};
pub use kv::{Key, MAX_KEY_LEN, MAX_VALUE_LEN, Value};
pub use options::{AutoCompact, Compression, Options, SyncMode};
pub use store::{
    Cut, ExtractIf, Iter, Repaired, SideFile, Snapshot, Stalls, Store, Table, Transaction, TxIter,
    TxTable,
};

/// The codec and the model, for the fuzz targets in `fuzz/`. Only built under cargo-fuzz.
#[cfg(fuzzing)]
#[doc(hidden)]
pub mod fuzz {
    pub use crate::mem_fs::MemFs;
    pub use crate::model::{Joined, Model, Op, options};
    pub use crate::record::{
        HEADER_LEN, Place, Record, SYNCED, compress, decode_header, decode_payload, decompress,
        encode, mark_synced, seal,
    };
    pub use crate::segment::segment_file;

    /// Decodes `bytes`, padded with zeros to `page_size`, as page `page`
    /// of `tally.index` every way it could be read and as a meta page, and
    /// as they are as the state a meta page names, and checks that
    /// whatever decodes encodes back to the same bytes. With `fix`, the
    /// checksums are set first. `bytes` must be at most `page_size`, a
    /// power of two from 128 to 65536.
    pub fn index_page(page: u32, page_size: usize, bytes: &[u8], fix: bool) {
        crate::index::round_trip(page, page_size, bytes, fix);
    }

    pub use crate::index::fuzz::FreeOp;

    /// Reads the meta pages of a `len`-byte file holding `first` at 0 and
    /// `second` at `second_at`, and checks what `open` would take.
    pub fn index_newest(first: &[u8], second: &[u8], second_at: u64, len: u64) {
        crate::index::fuzz::newest(first, second, second_at, len);
    }

    /// Decodes a blob from `pages`, page `i` having id `i + 2`, and checks
    /// it encodes back to the pages it was read from.
    pub fn index_blob(page_size: usize, pages: Vec<Vec<u8>>, first: u32, len: usize, fix: bool) {
        crate::index::fuzz::blob(page_size, pages, first, len, fix);
    }

    /// Writes `writes` to a store, checkpointing after write `i` if bit
    /// `i % 64` of `checkpoints` is set and at the end, lets `damage`
    /// change `tally.index`, and checks what `open` and `repair` make of
    /// it.
    pub fn index_damaged(
        writes: &[(u8, Option<u8>)],
        checkpoints: u64,
        damage: impl FnOnce(&mut Vec<u8>),
    ) {
        crate::store::fuzz_index(writes, checkpoints, damage);
    }

    /// Runs `ops` on the free pages of a file of `end` pages and on a model.
    pub fn index_free(end: u8, ops: &[FreeOp]) {
        crate::index::fuzz::free(end, ops);
    }

    /// `Store::open_with`, with compaction and parity run on the calling
    /// thread, so a store's parity is written before the call that sealed
    /// its segment returns.
    pub fn open_inline(
        dir: &std::path::Path,
        options: crate::Options,
    ) -> Result<crate::Store, crate::Error> {
        crate::Store::open_in(crate::fs::OsFs, dir, options)
    }
}
