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
