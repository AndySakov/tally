//! A checkpointed store whose `tally.index` is damaged, truncated or
//! replaced by arbitrary bytes (DESIGN 12, fuzz). `open` must fail with
//! `IndexPage` or read every key's last value or `IndexPage`, never a
//! wrong one; after `repair`, every key reads its last value.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;

#[derive(Arbitrary, Debug)]
enum Damage {
    Flip { at: u32, mask: u8 },
    Zero { at: u32, len: u16 },
    Truncate { at: u32 },
    Replace(Vec<u8>),
}

#[derive(Arbitrary, Debug)]
struct Input {
    writes: Vec<(u8, Option<u8>)>,
    checkpoints: u64,
    damage: Damage,
}

fuzz_target!(|input: Input| {
    let mut writes = input.writes;
    writes.truncate(512);
    tally::fuzz::index_damaged(&writes, input.checkpoints, |bytes| {
        let len = bytes.len();
        match input.damage {
            Damage::Flip { at, mask } => bytes[at as usize % len] ^= mask,
            Damage::Zero { at, len: n } => {
                let at = at as usize % len;
                let end = (at + n as usize).min(len);
                bytes[at..end].fill(0);
            }
            Damage::Truncate { at } => bytes.truncate(at as usize % len),
            Damage::Replace(replaced) => *bytes = replaced,
        }
    });
});
