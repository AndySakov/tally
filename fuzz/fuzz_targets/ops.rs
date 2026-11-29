//! Coverage-guided version of the model test in `src/model.rs`, on the
//! in-memory disk: on the real one, file syscalls took most of the time.

#![no_main]

use std::path::Path;

use libfuzzer_sys::fuzz_target;
use tally::fuzz::{MemFs, Model, Op, options};

fuzz_target!(|input: (bool, u8, Vec<Op>)| {
    let (auto, cap, ops) = input;
    let cap = [0, 300, 16 << 20][usize::from(cap % 3)];
    Model::run(MemFs::new(), Path::new("/db"), options(auto), cap, &ops);
});
