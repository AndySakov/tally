//! Parity of a sealed segment (REDUNDANCY.md): Reed-Solomon over the 4 KiB
//! blocks of its file, so `repair` can give back blocks that went bad.
//!
//! `tally.<base>.parity`, little-endian:
//!
//! ```text
//! header  | parity chunks | table | trailer
//! header: magic "TLYP" | version u8 | base u64 | file_len u64 | file_crc u64
//! chunk:  for each batch of 64 rows, the m parity shards' blocks of those rows, shard by shard
//! table:  CRC32C of each of the N data blocks, then of each of the m × S parity blocks
//! trailer: CRC-64/NVME of the header and the table
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::ops::Range;

use crc_fast::{CrcAlgorithm, Digest};
use reed_solomon_simd::{ReedSolomonDecoder, ReedSolomonEncoder};

use crate::fs::LogFile;

pub(crate) const BLOCK: u64 = 4096;
const MOST_DATA_SHARDS: u64 = 64;
const MOST_PARITY_SHARDS: u64 = 4;
/// Rows encoded together, and laid out together in the file.
const CHUNK_ROWS: u64 = 64;
const MAGIC: &[u8; 4] = b"TLYP";
const VERSION: u8 = 1;
const HEADER_LEN: u64 = 29;
const TRAILER_LEN: u64 = 8;
/// A larger `file_len` is not a segment's: the shape would overflow.
const MOST_FILE_LEN: u64 = 1 << 48;
const READ_BUFFER: u64 = 1 << 20;
const ZEROS: [u8; BLOCK as usize] = [0; BLOCK as usize];

/// Everything about a parity file that follows from its segment file's
/// length: none of it is stored.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Shape {
    /// The segment file's length, its file header included.
    pub file_len: u64,
    /// Its 4 KiB blocks, the last padded with zeros.
    blocks: u64,
    /// Data shards: each is `rows` consecutive blocks.
    k: u64,
    /// Parity shards.
    m: u64,
    /// Blocks per shard, and rows: row `r` is block `r` of every shard.
    rows: u64,
}

impl Shape {
    pub(crate) fn of(file_len: u64) -> Shape {
        let blocks = file_len.div_ceil(BLOCK);
        let k = blocks.min(MOST_DATA_SHARDS);
        Shape {
            file_len,
            blocks,
            k,
            m: k.min(MOST_PARITY_SHARDS),
            rows: blocks.div_ceil(k),
        }
    }

    fn parity_blocks(&self) -> u64 {
        self.m * self.rows
    }

    fn table_at(&self) -> u64 {
        HEADER_LEN + self.parity_blocks() * BLOCK
    }

    fn table_len(&self) -> u64 {
        4 * (self.blocks + self.parity_blocks())
    }

    /// The parity file's length.
    pub(crate) fn len(&self) -> u64 {
        self.table_at() + self.table_len() + TRAILER_LEN
    }

    /// The data block of shard `shard` in row `row`. Past `blocks`, it is
    /// padding.
    fn block(&self, shard: u64, row: u64) -> u64 {
        shard * self.rows + row
    }

    /// Where parity block `row` of parity shard `shard` is in the file.
    fn parity_at(&self, shard: u64, row: u64) -> u64 {
        let first = row / CHUNK_ROWS * CHUNK_ROWS;
        let rows = CHUNK_ROWS.min(self.rows - first);
        HEADER_LEN + (first * self.m + shard * rows + row - first) * BLOCK
    }

    /// The bytes of data block `block` in the segment file.
    fn bytes_of(&self, block: u64) -> Range<u64> {
        block * BLOCK..((block + 1) * BLOCK).min(self.file_len)
    }
}

fn crc64() -> Digest {
    Digest::new(CrcAlgorithm::Crc64Nvme)
}

/// The CRC32C of a block, padded with zeros to 4 KiB.
fn block_crc(bytes: &[u8]) -> u32 {
    crc32c::crc32c_append(crc32c::crc32c(bytes), &ZEROS[bytes.len()..])
}

fn coding(err: reed_solomon_simd::Error) -> io::Error {
    io::Error::other(format!("parity coding: {err}"))
}

/// Encodes the parity of the segment file `file`, `file_len` bytes of the
/// segment at `base`, and hands its header, chunks and table to `out` in
/// order. Returns the trailer, to be written once they are durable, or
/// `None` if `stopping` said to stop, checked after each MiB read and each
/// chunk handed out.
pub(crate) fn encode(
    file: &impl LogFile,
    base: u64,
    file_len: u64,
    out: &mut dyn FnMut(&[u8]) -> io::Result<()>,
    stopping: &dyn Fn() -> bool,
) -> io::Result<Option<[u8; 8]>> {
    let shape = Shape::of(file_len);
    let mut buf = vec![0u8; READ_BUFFER as usize];
    let mut table = Vec::with_capacity(shape.table_len() as usize);
    let mut file_crc = crc64();
    let mut at = 0;
    while at < file_len {
        let piece = &mut buf[..(file_len - at).min(READ_BUFFER) as usize];
        file.read_exact_at(piece, at)?;
        file_crc.update(piece);
        for block in piece.chunks(BLOCK as usize) {
            table.extend_from_slice(&block_crc(block).to_le_bytes());
        }
        at += piece.len() as u64;
        if stopping() {
            return Ok(None);
        }
    }
    let mut header = Vec::with_capacity(HEADER_LEN as usize);
    header.extend_from_slice(MAGIC);
    header.push(VERSION);
    header.extend_from_slice(&base.to_le_bytes());
    header.extend_from_slice(&file_len.to_le_bytes());
    header.extend_from_slice(&file_crc.finalize().to_le_bytes());
    out(&header)?;

    let (k, m) = (shape.k as usize, shape.m as usize);
    let mut parity_crcs = vec![0u32; shape.parity_blocks() as usize];
    let mut encoder: Option<(ReedSolomonEncoder, usize)> = None;
    for first in (0..shape.rows).step_by(CHUNK_ROWS as usize) {
        let rows = CHUNK_ROWS.min(shape.rows - first);
        let bytes = (rows * BLOCK) as usize;
        let encoder = match &mut encoder {
            Some((encoder, size)) if *size == bytes => encoder,
            Some((encoder, size)) => {
                encoder.reset(k, m, bytes).map_err(coding)?;
                *size = bytes;
                encoder
            }
            None => {
                &mut encoder
                    .insert((ReedSolomonEncoder::new(k, m, bytes).map_err(coding)?, bytes))
                    .0
            }
        };
        for shard in 0..shape.k {
            let start = shape.block(shard, first) * BLOCK;
            let piece = &mut buf[..bytes];
            let have = file_len.saturating_sub(start).min(bytes as u64) as usize;
            if have > 0 {
                file.read_exact_at(&mut piece[..have], start)?;
            }
            piece[have..].fill(0);
            encoder.add_original_shard(&*piece).map_err(coding)?;
        }
        let encoded = encoder.encode().map_err(coding)?;
        for (shard, recovery) in encoded.recovery_iter().enumerate() {
            out(recovery)?;
            for (row, block) in recovery.chunks(BLOCK as usize).enumerate() {
                let at = shard as u64 * shape.rows + first + row as u64;
                parity_crcs[at as usize] = crc32c::crc32c(block);
            }
        }
        drop(encoded);
        if stopping() {
            return Ok(None);
        }
    }
    for crc in parity_crcs {
        table.extend_from_slice(&crc.to_le_bytes());
    }
    out(&table)?;
    let mut trailer = crc64();
    trailer.update(&header);
    trailer.update(&table);
    Ok(Some(trailer.finalize().to_le_bytes()))
}

/// Why a parity file can't be used.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Invalid(pub &'static str);

/// A usable parity file: magic, version, base, length and trailer hold.
pub(crate) struct Parity<L> {
    file: L,
    pub shape: Shape,
    file_crc: u64,
    table: Vec<u32>,
}

/// Reads the header, table and trailer of `file`, the parity of the
/// segment at `base`, and checks them. A read that fails is `Invalid` too:
/// parity is best effort.
pub(crate) fn read<L: LogFile>(file: L, base: u64) -> Result<Parity<L>, Invalid> {
    let unreadable = |_| Invalid("it fails to read");
    let size = file.size().map_err(unreadable)?;
    if size < HEADER_LEN + TRAILER_LEN {
        return Err(Invalid("it is cut short"));
    }
    let mut header = [0u8; HEADER_LEN as usize];
    file.read_exact_at(&mut header, 0).map_err(unreadable)?;
    if header[..4] != *MAGIC {
        return Err(Invalid("it is not a parity file"));
    }
    if header[4] != VERSION {
        return Err(Invalid("it is of another version"));
    }
    let field = |at: usize| u64::from_le_bytes(header[at..at + 8].try_into().unwrap());
    let file_len = field(13);
    if file_len == 0 || file_len > MOST_FILE_LEN {
        return Err(Invalid("its length does not match its header"));
    }
    let shape = Shape::of(file_len);
    if size != shape.len() {
        return Err(Invalid("its length does not match its header"));
    }
    let mut table = vec![0u8; shape.table_len() as usize];
    file.read_exact_at(&mut table, shape.table_at())
        .map_err(unreadable)?;
    let mut trailer = [0u8; TRAILER_LEN as usize];
    file.read_exact_at(&mut trailer, size - TRAILER_LEN)
        .map_err(unreadable)?;
    let mut crc = crc64();
    crc.update(&header);
    crc.update(&table);
    if crc.finalize() != u64::from_le_bytes(trailer) {
        return Err(Invalid("its checksum fails"));
    }
    if field(5) != base {
        return Err(Invalid("it names another segment"));
    }
    Ok(Parity {
        file,
        shape,
        file_crc: field(21),
        table: table
            .chunks(4)
            .map(|c| u32::from_le_bytes(c.try_into().unwrap()))
            .collect(),
    })
}

/// What `Parity::write_restored` wrote.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Written {
    /// Exactly the file the parity was computed from.
    Exact,
    /// Another file: some damaged block was not restored.
    Partial,
    /// Nothing usable: a block it did not restore fails to read.
    Unreadable,
}

/// What `Parity::restore` found and gave back.
pub(crate) struct Restoration {
    /// The blocks restored, each checked against its CRC32C.
    pub blocks: BTreeMap<u64, Vec<u8>>,
    /// Whether some damaged block could not be restored.
    pub lost: bool,
    /// Whether a data block failed its CRC32C or to read.
    pub damaged_data: bool,
    /// Whether a parity block failed its CRC32C or to read.
    pub damaged_parity: bool,
}

impl<L: LogFile> Parity<L> {
    /// Reads data block `block` of `data` into `buf`, padded with zeros,
    /// or fails.
    fn read_data(&self, data: &impl LogFile, block: u64, buf: &mut [u8]) -> io::Result<()> {
        let bytes = self.shape.bytes_of(block);
        let len = (bytes.end - bytes.start) as usize;
        data.read_exact_at(&mut buf[..len], bytes.start)?;
        buf[len..].fill(0);
        Ok(())
    }

    /// Whether data block `block` of `data` reads and matches its CRC32C.
    fn data_intact(&self, data: &impl LogFile, block: u64, buf: &mut [u8]) -> bool {
        self.read_data(data, block, buf).is_ok()
            && crc32c::crc32c(buf) == self.table[block as usize]
    }

    /// Whether parity block `row` of parity shard `shard` reads into `buf`
    /// and matches its CRC32C.
    fn parity_intact(&self, shard: u64, row: u64, buf: &mut [u8]) -> bool {
        let at = self.shape.blocks + shard * self.shape.rows + row;
        self.file
            .read_exact_at(buf, self.shape.parity_at(shard, row))
            .is_ok()
            && crc32c::crc32c(buf) == self.table[at as usize]
    }

    /// Whether every block of `data` and of the parity matches its CRC32C.
    /// A data block that fails to read is the read's error; a parity block
    /// that does is damage.
    pub(crate) fn matches(&self, data: &impl LogFile) -> io::Result<bool> {
        let mut buf = vec![0u8; BLOCK as usize];
        for block in 0..self.shape.blocks {
            self.read_data(data, block, &mut buf)?;
            if crc32c::crc32c(&buf) != self.table[block as usize] {
                return Ok(false);
            }
        }
        Ok(self.parity_damage(&mut buf).is_empty())
    }

    /// The parity blocks that fail to read or their CRC32C.
    fn parity_damage(&self, buf: &mut [u8]) -> BTreeSet<(u64, u64)> {
        let mut damaged = BTreeSet::new();
        for shard in 0..self.shape.m {
            for row in 0..self.shape.rows {
                if !self.parity_intact(shard, row, buf) {
                    damaged.insert((shard, row));
                }
            }
        }
        damaged
    }

    /// Finds the blocks of `data` that fail to read, lie past its end or
    /// fail their CRC32C, and decodes each row with at most `m` such blocks,
    /// counting damaged parity blocks. A restored block must match its
    /// CRC32C, or its row counts as lost.
    pub(crate) fn restore(&self, data: &impl LogFile) -> Restoration {
        let shape = self.shape;
        let mut buf = vec![0u8; BLOCK as usize];
        let erased: BTreeSet<u64> = (0..shape.blocks)
            .filter(|&block| !self.data_intact(data, block, &mut buf))
            .collect();
        let bad_parity = self.parity_damage(&mut buf);
        let mut restoration = Restoration {
            blocks: BTreeMap::new(),
            lost: false,
            damaged_data: !erased.is_empty(),
            damaged_parity: !bad_parity.is_empty(),
        };
        let rows: BTreeSet<u64> = erased.iter().map(|block| block % shape.rows).collect();
        let (k, m) = (shape.k as usize, shape.m as usize);
        for row in rows {
            let missing: Vec<u64> = (0..shape.k)
                .filter(|&shard| erased.contains(&shape.block(shard, row)))
                .collect();
            let parity: Vec<u64> = (0..shape.m)
                .filter(|&shard| !bad_parity.contains(&(shard, row)))
                .collect();
            let restored = (missing.len() <= parity.len())
                .then(|| self.decode_row(data, row, &missing, &parity, k, m))
                .flatten();
            match restored {
                Some(blocks) => restoration.blocks.extend(blocks),
                None => restoration.lost = true,
            }
        }
        restoration
    }

    /// The `missing` data blocks of `row`, decoded from the rest and the
    /// `parity` shards given, if each matches its CRC32C.
    fn decode_row(
        &self,
        data: &impl LogFile,
        row: u64,
        missing: &[u64],
        parity: &[u64],
        k: usize,
        m: usize,
    ) -> Option<Vec<(u64, Vec<u8>)>> {
        let shape = self.shape;
        let mut decoder = ReedSolomonDecoder::new(k, m, BLOCK as usize).ok()?;
        let mut buf = vec![0u8; BLOCK as usize];
        for shard in (0..shape.k).filter(|shard| !missing.contains(shard)) {
            let block = shape.block(shard, row);
            if block < shape.blocks {
                self.read_data(data, block, &mut buf).ok()?;
            } else {
                buf.fill(0);
            }
            decoder.add_original_shard(shard as usize, &buf).ok()?;
        }
        for &shard in parity {
            if !self.parity_intact(shard, row, &mut buf) {
                return None;
            }
            decoder.add_recovery_shard(shard as usize, &buf).ok()?;
        }
        let decoded = decoder.decode().ok()?;
        missing
            .iter()
            .map(|&shard| {
                let block = shape.block(shard, row);
                let bytes = decoded.restored_original(shard as usize)?;
                (crc32c::crc32c(bytes) == self.table[block as usize])
                    .then(|| (block, bytes.to_vec()))
            })
            .collect()
    }

    /// Appends the segment file `data` to the empty `out`, `file_len` bytes,
    /// with the blocks in `restored` in place of its own, and zeros for
    /// blocks past `data`'s end. Stops at a block it did not restore that
    /// fails to read: zeros there would hide the failed read from the side
    /// file it goes to.
    pub(crate) fn write_restored(
        &self,
        data: &impl LogFile,
        restored: &BTreeMap<u64, Vec<u8>>,
        out: &impl LogFile,
    ) -> io::Result<Written> {
        let size = data.size()?;
        let mut crc = crc64();
        let mut buf = vec![0u8; BLOCK as usize];
        let mut pending = Vec::with_capacity(READ_BUFFER as usize);
        let mut at = 0;
        for block in 0..self.shape.blocks {
            let bytes = match restored.get(&block) {
                Some(bytes) => bytes,
                None => {
                    if self.read_data(data, block, &mut buf).is_err() {
                        if self.shape.bytes_of(block).start < size {
                            return Ok(Written::Unreadable);
                        }
                        buf.fill(0);
                    }
                    &buf
                }
            };
            let range = self.shape.bytes_of(block);
            let bytes = &bytes[..(range.end - range.start) as usize];
            crc.update(bytes);
            pending.extend_from_slice(bytes);
            if pending.len() as u64 >= READ_BUFFER {
                out.write_all_at(&pending, at)?;
                at += pending.len() as u64;
                pending.clear();
            }
        }
        out.write_all_at(&pending, at)?;
        Ok(if crc.finalize() == self.file_crc {
            Written::Exact
        } else {
            Written::Partial
        })
    }
}

/// The file range of each of `blocks` in a segment file of `file_len`
/// bytes, adjacent ones merged.
pub(crate) fn block_ranges(
    blocks: impl IntoIterator<Item = u64>,
    file_len: u64,
) -> Vec<Range<u64>> {
    let shape = Shape::of(file_len);
    let mut ranges: Vec<Range<u64>> = Vec::new();
    for block in blocks {
        let range = shape.bytes_of(block);
        match ranges.last_mut() {
            Some(last) if last.end == range.start => last.end = range.end,
            _ => ranges.push(range),
        }
    }
    ranges
}

#[cfg(test)]
pub(crate) fn encoded(file: &impl LogFile, base: u64, file_len: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    let trailer = encode(
        file,
        base,
        file_len,
        &mut |piece| {
            bytes.extend_from_slice(piece);
            Ok(())
        },
        &|| false,
    )
    .unwrap()
    .expect("not stopped");
    bytes.extend_from_slice(&trailer);
    bytes
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::fs::Fs;
    use crate::mem_fs::MemFs;

    fn pseudorandom(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed | 1;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    fn file(fs: &MemFs, path: &str, bytes: &[u8]) -> crate::mem_fs::MemFile {
        fs.put(Path::new(path), bytes);
        fs.open_existing(Path::new(path)).unwrap()
    }

    #[test]
    fn the_shape_follows_from_the_file_length() {
        let segment = Shape::of((256 << 20) + 17);
        assert_eq!(
            (segment.blocks, segment.k, segment.m, segment.rows),
            (65_537, 64, 4, 1_025)
        );
        assert_eq!(segment.len(), 17_072_185);
        let one = Shape::of(17);
        assert_eq!((one.blocks, one.k, one.m, one.rows), (1, 1, 1, 1));
        assert_eq!(one.len(), 29 + 4096 + 8 + 8);
        let three = Shape::of(2 * 4096 + 1);
        assert_eq!((three.blocks, three.k, three.m, three.rows), (3, 3, 3, 1));
    }

    #[test]
    fn parity_blocks_are_laid_out_chunk_by_chunk_then_shard_by_shard() {
        let shape = Shape::of((256 << 20) + 17);
        assert_eq!(shape.parity_at(0, 0), 29);
        assert_eq!(shape.parity_at(1, 0), 29 + 64 * 4096);
        assert_eq!(shape.parity_at(0, 64), 29 + 4 * 64 * 4096);
        assert_eq!(shape.parity_at(3, 1_024), 29 + (1_024 * 4 + 3) * 4096);
        assert_eq!(shape.table_at() + shape.table_len() + 8, shape.len());
    }

    #[test]
    fn encoding_is_the_same_whatever_the_size_of_the_chunks() {
        let fs = MemFs::new();
        let data = pseudorandom(300 * 4096 + 5, 7);
        let segment = file(&fs, "/s", &data);
        let bytes = encoded(&segment, 9, data.len() as u64);
        let shape = Shape::of(data.len() as u64);
        assert_eq!(bytes.len() as u64, shape.len());
        let parity = read(file(&fs, "/p", &bytes), 9).unwrap();
        assert!(parity.matches(&segment).unwrap());
        // Encoded a row at a time instead, the parity blocks are the same.
        let (k, m) = (shape.k as usize, shape.m as usize);
        for row in [0, 1, shape.rows - 1] {
            let mut encoder = ReedSolomonEncoder::new(k, m, BLOCK as usize).unwrap();
            for shard in 0..shape.k {
                let mut block = vec![0u8; BLOCK as usize];
                let range = shape.bytes_of(shape.block(shard, row));
                if range.start < range.end {
                    block[..(range.end - range.start) as usize]
                        .copy_from_slice(&data[range.start as usize..range.end as usize]);
                }
                encoder.add_original_shard(&block).unwrap();
            }
            let result = encoder.encode().unwrap();
            for (shard, recovery) in result.recovery_iter().enumerate() {
                let at = shape.parity_at(shard as u64, row) as usize;
                assert_eq!(&bytes[at..at + BLOCK as usize], recovery, "row {row}");
            }
        }
    }

    #[test]
    fn a_parity_file_is_refused_unless_every_check_holds() {
        let fs = MemFs::new();
        let data = pseudorandom(10_000, 3);
        let segment = file(&fs, "/s", &data);
        let bytes = encoded(&segment, 40, data.len() as u64);
        let check = |bytes: &[u8], base| read(file(&fs, "/p", bytes), base).err();
        assert_eq!(check(&bytes, 40), None);
        assert_eq!(check(&bytes, 41), Some(Invalid("it names another segment")));
        assert_eq!(
            check(&bytes[..bytes.len() - 1], 40),
            Some(Invalid("its length does not match its header"))
        );
        assert_eq!(check(&bytes[..20], 40), Some(Invalid("it is cut short")));
        let mut other = bytes.clone();
        other[4] = 2;
        assert_eq!(check(&other, 40), Some(Invalid("it is of another version")));
        let mut table = bytes.clone();
        let at = table.len() - 9;
        table[at] ^= 1;
        assert_eq!(check(&table, 40), Some(Invalid("its checksum fails")));
        let mut block = bytes.clone();
        block[100] ^= 1;
        assert_eq!(
            check(&block, 40),
            None,
            "a parity block is checked by the table"
        );
        let parity = read(file(&fs, "/p", &block), 40).unwrap();
        assert!(!parity.matches(&segment).unwrap());
    }

    #[test]
    fn up_to_m_damaged_blocks_a_row_are_restored() {
        let fs = MemFs::new();
        let data = pseudorandom(200 * 4096, 11);
        let segment = file(&fs, "/s", &data);
        let parity = read(file(&fs, "/p", &encoded(&segment, 0, data.len() as u64)), 0).unwrap();
        let shape = parity.shape;
        assert_eq!((shape.k, shape.m, shape.rows), (64, 4, 4));
        let mut damaged = data.clone();
        // Four blocks of row 1, and a run of 5 blocks: rows 2, 3, 0, 1, 2
        // of shards 10 and 11, so row 1 loses a fifth and row 2 a third.
        for shard in [0, 5, 6, 40] {
            let b = shape.block(shard, 1) as usize * 4096;
            damaged[b..b + 4096].fill(0);
        }
        let run = shape.block(10, 2) as usize * 4096;
        damaged[run..run + 5 * 4096].fill(0xff);
        let restoration = parity.restore(&file(&fs, "/d", &damaged));
        assert!(restoration.lost, "row 1 has five");
        assert!(restoration.damaged_data);
        assert!(!restoration.damaged_parity);
        let blocks: Vec<u64> = restoration.blocks.keys().copied().collect();
        assert_eq!(blocks, vec![42, 43, 44, 46], "rows 2, 3 and 0");
        for (block, bytes) in &restoration.blocks {
            let at = *block as usize * 4096;
            assert_eq!(&bytes[..], &data[at..at + 4096]);
        }
    }

    #[test]
    fn a_segment_cut_short_is_restored_whole_and_checked_against_its_crc() {
        let fs = MemFs::new();
        let data = pseudorandom(64 * 4096 * 2 + 1234, 5);
        let segment = file(&fs, "/s", &data);
        let parity = read(file(&fs, "/p", &encoded(&segment, 0, data.len() as u64)), 0).unwrap();
        let cut = file(&fs, "/c", &data[..data.len() - 9000]);
        let restoration = parity.restore(&cut);
        assert!(!restoration.lost);
        assert_eq!(
            restoration.blocks.keys().copied().collect::<Vec<_>>(),
            vec![126, 127, 128]
        );
        let out = file(&fs, "/o", b"");
        assert_eq!(
            parity
                .write_restored(&cut, &restoration.blocks, &out)
                .unwrap(),
            Written::Exact
        );
        assert_eq!(fs.read(Path::new("/o")).unwrap(), data);
    }

    #[test]
    fn adjacent_blocks_make_one_range() {
        assert_eq!(
            block_ranges([0, 1, 3, 4, 7], 7 * 4096 + 100),
            vec![0..8192, 12288..20480, 28672..28772]
        );
    }
}
