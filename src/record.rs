//! The record format (DESIGN.md, Record format).

use crc_fast::CrcAlgorithm;
use crc32c::{crc32c, crc32c_append};

use crate::error::DecodeError;
use crate::{
    Compression, CorruptionReason, Field, Key, MAX_KEY_LEN, MAX_VALUE_LEN, UnsupportedReason, Value,
};

/// Header checksum, type byte, key length, value length, payload checksum.
pub const HEADER_LEN: usize = 4 + 1 + 2 + 4 + 8;

/// The payload of a Batch record: the byte length of the records after it
/// that belong to the batch.
pub const BATCH_PAYLOAD_LEN: u32 = 8;

/// The bits of the type byte that give the record's kind.
const KIND: u8 = 0x03;

/// Bits of the type byte this version never sets: a record with any of
/// them was written by a newer one.
const RESERVED: u8 = 0x34;

/// Set in the type byte of a record on its own whose segment was durable
/// up to where it starts before it could be read in the log (DESIGN.md,
/// Telling a torn tail from corruption).
pub const SYNCED: u8 = 0x08;

/// Set in the type byte of a record inside a batch, so a scan looking for
/// where an append starts never takes one for it.
const INNER: u8 = 0x40;

/// Set in the type byte of a Set record whose value is stored compressed:
/// a codec byte, the value's length (u32), then the codec's bytes.
pub const COMPRESSED: u8 = 0x80;

/// The codec byte of a value in LZ4's block format. 0 and 2 to 255 are
/// reserved.
const LZ4: u8 = 1;

/// The codec byte and the value's length, before the codec's bytes.
const COMPRESSED_PREFIX_LEN: usize = 1 + 4;

#[derive(Debug, PartialEq, Eq)]
pub enum Record {
    /// `value` as stored: compressed if `compressed`.
    Set {
        key: Key,
        value: Value,
        compressed: bool,
    },
    Delete {
        key: Key,
    },
    /// Starts a batch: the next `body_len` bytes are its Set and Delete
    /// records, applied all together or not at all.
    Batch {
        body_len: u64,
    },
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Set = 1,
    Delete = 2,
    Batch = 3,
}

/// Where a record sits: on its own in the log, or inside a batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Place {
    Top,
    Inner,
}

fn kind_of(type_byte: u8) -> Result<(Kind, Place, bool), DecodeError> {
    if type_byte & RESERVED != 0 {
        return Err(DecodeError::Unsupported(UnsupportedReason::UnknownType(
            type_byte,
        )));
    }
    let kind = match type_byte & KIND {
        0 => return Err(DecodeError::Corrupt(CorruptionReason::ZeroType)),
        1 => Kind::Set,
        2 => Kind::Delete,
        _ => Kind::Batch,
    };
    let place = if type_byte & INNER == 0 {
        Place::Top
    } else {
        Place::Inner
    };
    let compressed = type_byte & COMPRESSED != 0;
    let synced = type_byte & SYNCED != 0;
    if (kind == Kind::Batch && place == Place::Inner)
        || (compressed && kind != Kind::Set)
        || (synced && place == Place::Inner)
    {
        return Err(DecodeError::Corrupt(CorruptionReason::BadFlags));
    }
    Ok((kind, place, compressed))
}

fn type_byte(kind: Kind, place: Place, compressed: bool) -> u8 {
    let inner = if place == Place::Inner { INNER } else { 0 };
    let compressed = if compressed { COMPRESSED } else { 0 };
    inner | compressed | kind as u8
}

/// A decoded header. If one exists, its checksum was valid at its offset
/// and its fields satisfy every record rule, so only the payload checksum
/// is left to check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    fields: Fields,
    payload_checksum: u64,
}

impl Header {
    pub fn fields(self) -> Fields {
        self.fields
    }

    pub fn payload_len(self) -> usize {
        self.fields.payload_len()
    }

    pub fn record_len(self) -> u64 {
        self.fields.record_len()
    }
}

/// A Set or Delete, as a caller writes it.
#[derive(Debug, PartialEq, Eq)]
pub enum Op {
    /// `value` as it will be stored: compressed if `compressed`.
    Set {
        key: Key,
        value: Value,
        compressed: bool,
    },
    Delete {
        key: Key,
    },
}

impl Op {
    pub fn key(&self) -> &Key {
        let (Op::Set { key, .. } | Op::Delete { key }) = self;
        key
    }

    /// A Set's value compressed with `compression`, if that stores it in
    /// fewer bytes.
    pub fn compress(self, compression: Compression) -> Op {
        match self {
            Op::Set {
                key,
                value,
                compressed: false,
            } => match compress(compression, value.as_bytes()) {
                Some(stored) => Op::Set {
                    key,
                    value: Value::try_from(&stored[..]).expect("shorter than a value"),
                    compressed: true,
                },
                None => Op::Set {
                    key,
                    value,
                    compressed: false,
                },
            },
            op => op,
        }
    }

    fn value(&self) -> &[u8] {
        match self {
            Op::Set { value, .. } => value.as_bytes(),
            Op::Delete { .. } => &[],
        }
    }

    /// The fields of its record, on its own in the log.
    pub fn fields(&self) -> Fields {
        Fields {
            kind: match self {
                Op::Set { .. } => Kind::Set,
                Op::Delete { .. } => Kind::Delete,
            },
            place: Place::Top,
            key_len: u16::try_from(self.key().as_bytes().len())
                .expect("Key guarantees len fits u16"),
            value_len: u32::try_from(self.value().len()).expect("Value guarantees len fits u32"),
            compressed: matches!(
                self,
                Op::Set {
                    compressed: true,
                    ..
                }
            ),
        }
    }
}

/// `value` as a compressed value, `None` if that would not be shorter.
pub fn compress(compression: Compression, value: &[u8]) -> Option<Vec<u8>> {
    let (codec, bytes) = match compression {
        Compression::None => return None,
        Compression::Lz4 => (LZ4, lz4_flex::block::compress(value)),
    };
    if COMPRESSED_PREFIX_LEN + bytes.len() >= value.len() {
        return None;
    }
    let mut stored = Vec::with_capacity(COMPRESSED_PREFIX_LEN + bytes.len());
    stored.push(codec);
    stored.extend_from_slice(
        &u32::try_from(value.len())
            .expect("Value guarantees len fits u32")
            .to_le_bytes(),
    );
    stored.extend_from_slice(&bytes);
    Some(stored)
}

/// The value a compressed value holds, checking its length before it
/// allocates. Its record's checksum passed, so a codec that fails on it is
/// corruption; a codec this build lacks, or a length over the limit, is a
/// newer version's.
pub fn decompress(stored: &[u8]) -> Result<Value, DecodeError> {
    let Some((prefix, bytes)) = stored.split_first_chunk::<COMPRESSED_PREFIX_LEN>() else {
        return Err(DecodeError::Corrupt(CorruptionReason::BadFlags));
    };
    let codec = prefix[0];
    if codec != LZ4 {
        return Err(DecodeError::Unsupported(UnsupportedReason::UnknownCodec(
            codec,
        )));
    }
    let len = u32::from_le_bytes(prefix[1..].try_into().unwrap()) as usize;
    if len == 0 {
        return Err(DecodeError::Corrupt(CorruptionReason::BadFlags));
    }
    if len > MAX_VALUE_LEN {
        return Err(DecodeError::Unsupported(UnsupportedReason::OverLimit {
            field: Field::Value,
            len,
            max: MAX_VALUE_LEN,
        }));
    }
    let mut value = vec![0u8; len];
    if lz4_flex::block::decompress_into(bytes, &mut value).ok() != Some(len) {
        return Err(DecodeError::Corrupt(CorruptionReason::Decompress));
    }
    Ok(Value::try_from(&value[..]).expect("checked against the limit"))
}

/// Appends the record of `op`, to be written at log offset `offset` in
/// `place`, to `buf`.
pub fn encode_op(op: &Op, place: Place, offset: u64, buf: &mut Vec<u8>) {
    let fields = Fields {
        place,
        ..op.fields()
    };
    encode_parts(fields, op.key().as_bytes(), op.value(), offset, buf);
}

/// Appends a Batch record whose body is the next `body_len` bytes.
pub fn encode_batch(body_len: u64, offset: u64, buf: &mut Vec<u8>) {
    encode_parts(
        Fields::batch(Place::Top),
        &[],
        &body_len.to_le_bytes(),
        offset,
        buf,
    );
}

/// Appends `record` at `place`, a Batch too, which `encode_batch` writes
/// only at the top.
#[cfg(any(test, fuzzing))]
pub fn encode(record: &Record, place: Place, offset: u64, buf: &mut Vec<u8>) {
    let fields = |kind, key: &Key, value: &[u8], compressed| Fields {
        kind,
        place,
        key_len: u16::try_from(key.as_bytes().len()).expect("Key guarantees len fits u16"),
        value_len: u32::try_from(value.len()).expect("Value guarantees len fits u32"),
        compressed,
    };
    match record {
        Record::Set {
            key,
            value,
            compressed,
        } => encode_parts(
            fields(Kind::Set, key, value.as_bytes(), *compressed),
            key.as_bytes(),
            value.as_bytes(),
            offset,
            buf,
        ),
        Record::Delete { key } => encode_parts(
            fields(Kind::Delete, key, &[], false),
            key.as_bytes(),
            &[],
            offset,
            buf,
        ),
        Record::Batch { body_len } => encode_parts(
            Fields::batch(place),
            &[],
            &body_len.to_le_bytes(),
            offset,
            buf,
        ),
    }
}

fn encode_parts(fields: Fields, key: &[u8], value: &[u8], offset: u64, buf: &mut Vec<u8>) {
    let start = buf.len();
    buf.reserve(HEADER_LEN + key.len() + value.len());
    buf.extend_from_slice(&[0; 4]);
    buf.extend_from_slice(&fields.to_bytes());
    buf.extend_from_slice(&[0; 8]);
    buf.extend_from_slice(key);
    buf.extend_from_slice(value);
    let payload_checksum = crc_fast::checksum(CrcAlgorithm::Crc64Nvme, &buf[start + HEADER_LEN..]);
    let header = &mut buf[start..start + HEADER_LEN];
    header[11..].copy_from_slice(&payload_checksum.to_le_bytes());
    seal(header, offset);
}

/// Rewrites the header of a record already encoded so it belongs at
/// `offset`, on its own in the log, with `SYNCED`, as when compaction
/// copies it into a file it fsyncs whole before renaming it in.
pub fn move_header(header: &mut [u8; HEADER_LEN], offset: u64) {
    header[4] = header[4] & !INNER | SYNCED;
    seal(header, offset);
}

/// Sets `SYNCED` in the header that starts `record`, on its own at
/// `offset`.
pub fn mark_synced(record: &mut [u8], offset: u64) {
    let header = &mut record[..HEADER_LEN];
    header[4] |= SYNCED;
    seal(header, offset);
}

/// Writes the header checksum of a record at `offset`.
pub fn seal(header: &mut [u8], offset: u64) {
    let checksum = header_checksum(header, offset);
    header[..4].copy_from_slice(&checksum.to_le_bytes());
}

/// Covers the record's offset too, so a valid record left from another
/// place in the log, or another file, fails it.
fn header_checksum(header: &[u8], offset: u64) -> u32 {
    crc32c_append(crc32c(&offset.to_le_bytes()), &header[4..])
}

/// Whether `bytes` are the header of a record written on its own at
/// `offset`, whatever its type and lengths: a later version's record
/// counts too.
pub fn starts_a_record(bytes: &[u8; HEADER_LEN], offset: u64) -> bool {
    bytes[4] != 0
        && bytes[4] & INNER == 0
        && bytes[..4] == header_checksum(bytes, offset).to_le_bytes()
}

/// `starts_a_record`, for a record carrying `SYNCED`: every byte before it
/// was durable before it could be read.
pub fn starts_a_synced_record(bytes: &[u8; HEADER_LEN], offset: u64) -> bool {
    bytes[4] & SYNCED != 0 && starts_a_record(bytes, offset)
}

/// Checks the header checksum for a record at `offset`, then the type,
/// the limits and the record rules.
pub fn decode_header(bytes: &[u8; HEADER_LEN], offset: u64) -> Result<Header, DecodeError> {
    if bytes[..4] != header_checksum(bytes, offset).to_le_bytes() {
        return Err(DecodeError::Corrupt(CorruptionReason::HeaderChecksum));
    }
    let fields = decode_fields(bytes[4..11].try_into().unwrap())?;
    Ok(Header {
        fields,
        payload_checksum: u64::from_le_bytes(bytes[11..].try_into().unwrap()),
    })
}

/// Header bytes 4 to 11: the type byte, `key_len` and `value_len`. A hint
/// entry starts with the same bytes.
pub const FIELDS_LEN: usize = 7;

/// What a header says about its record, apart from the payload checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fields {
    pub kind: Kind,
    pub place: Place,
    pub key_len: u16,
    pub value_len: u32,
    /// A Set whose value is stored compressed.
    pub compressed: bool,
}

impl Fields {
    /// A Batch record's, at `place`.
    pub fn batch(place: Place) -> Fields {
        Fields {
            kind: Kind::Batch,
            place,
            key_len: 0,
            value_len: BATCH_PAYLOAD_LEN,
            compressed: false,
        }
    }

    pub fn to_bytes(self) -> [u8; FIELDS_LEN] {
        let mut bytes = [0u8; FIELDS_LEN];
        bytes[0] = type_byte(self.kind, self.place, self.compressed);
        bytes[1..3].copy_from_slice(&self.key_len.to_le_bytes());
        bytes[3..].copy_from_slice(&self.value_len.to_le_bytes());
        bytes
    }

    pub fn payload_len(self) -> usize {
        usize::from(self.key_len) + self.value_len as usize
    }

    pub fn record_len(self) -> u64 {
        record_len(self.key_len, self.value_len)
    }
}

/// The length on disk of a record with these lengths.
pub fn record_len(key_len: u16, value_len: u32) -> u64 {
    (HEADER_LEN + usize::from(key_len)) as u64 + u64::from(value_len)
}

/// Checks a type and lengths against the limits and the record rules.
pub fn decode_fields(bytes: &[u8; FIELDS_LEN]) -> Result<Fields, DecodeError> {
    let (kind, place, compressed) = kind_of(bytes[0])?;
    let key_len = u16::from_le_bytes([bytes[1], bytes[2]]);
    let value_len = u32::from_le_bytes(bytes[3..].try_into().unwrap());
    let fields = Fields {
        kind,
        place,
        key_len,
        value_len,
        compressed,
    };
    if kind == Kind::Batch {
        if key_len != 0 || value_len != BATCH_PAYLOAD_LEN {
            return Err(DecodeError::Corrupt(CorruptionReason::BadBatch));
        }
        return Ok(fields);
    }
    if key_len == 0 {
        return Err(DecodeError::Corrupt(CorruptionReason::EmptyKey));
    }
    if usize::from(key_len) > MAX_KEY_LEN {
        return Err(DecodeError::Unsupported(UnsupportedReason::OverLimit {
            field: Field::Key,
            len: usize::from(key_len),
            max: MAX_KEY_LEN,
        }));
    }
    if value_len as usize > MAX_VALUE_LEN {
        return Err(DecodeError::Unsupported(UnsupportedReason::OverLimit {
            field: Field::Value,
            len: value_len as usize,
            max: MAX_VALUE_LEN,
        }));
    }
    if kind == Kind::Delete && value_len != 0 {
        return Err(DecodeError::Corrupt(CorruptionReason::DeleteWithValue));
    }
    if compressed && (value_len as usize) <= COMPRESSED_PREFIX_LEN {
        return Err(DecodeError::Corrupt(CorruptionReason::BadFlags));
    }
    Ok(fields)
}

/// Checks the payload checksum and builds the record.
///
/// Panics if `payload.len() != header.payload_len()`: that means the
/// caller read the wrong number of bytes, which is a bug, not bad data.
pub fn decode_payload(header: Header, payload: &[u8]) -> Result<Record, DecodeError> {
    Ok(match decode_index_op(header, payload)? {
        IndexOp::Set { key } => Record::Set {
            key: Key::try_from(key).expect("decode_header checked key_len"),
            value: Value::try_from(&payload[usize::from(header.fields.key_len)..])
                .expect("decode_header checked value_len"),
            compressed: header.fields.compressed,
        },
        IndexOp::Delete { key } => Record::Delete {
            key: Key::try_from(key).expect("decode_header checked key_len"),
        },
        IndexOp::Batch { body_len } => Record::Batch { body_len },
    })
}

/// What a record does to the index, without the value bytes, whose length
/// its header has.
#[derive(Debug, PartialEq, Eq)]
pub enum IndexOp<'p> {
    Set { key: &'p [u8] },
    Delete { key: &'p [u8] },
    Batch { body_len: u64 },
}

impl IndexOp<'_> {
    /// The key's bytes, none for a Batch.
    pub fn key(&self) -> &[u8] {
        match self {
            IndexOp::Set { key } | IndexOp::Delete { key } => key,
            IndexOp::Batch { .. } => &[],
        }
    }
}

/// Checks the payload checksum and returns what the record does to the
/// index, without copying the value.
///
/// Panics if `payload.len() != header.payload_len()`, as `decode_payload`.
pub fn decode_index_op(header: Header, payload: &[u8]) -> Result<IndexOp<'_>, DecodeError> {
    check_payload(header, payload)?;
    Ok(index_op(header, payload))
}

/// Checks the payload checksum.
///
/// Panics if `payload.len() != header.payload_len()`, as `decode_payload`.
pub fn check_payload(header: Header, payload: &[u8]) -> Result<(), DecodeError> {
    assert_eq!(
        payload.len(),
        header.payload_len(),
        "caller passed a payload of the wrong length"
    );
    if header.payload_checksum != crc_fast::checksum(CrcAlgorithm::Crc64Nvme, payload) {
        return Err(DecodeError::Corrupt(CorruptionReason::PayloadChecksum));
    }
    Ok(())
}

/// What the record with this header and checked payload does to the index.
pub fn index_op(header: Header, payload: &[u8]) -> IndexOp<'_> {
    let key = &payload[..usize::from(header.fields.key_len)];
    match header.fields.kind {
        Kind::Set => IndexOp::Set { key },
        Kind::Delete => IndexOp::Delete { key },
        Kind::Batch => IndexOp::Batch {
            body_len: u64::from_le_bytes(payload.try_into().expect("decode_header checked it")),
        },
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::Error;

    // Computed independently of this crate, with Python implementations of
    // CRC32C and CRC-64/NVME checked against their standard test vectors.
    /// `a` = `hi`, on its own at offset 0, as tally writes it at the
    /// start of a segment.
    pub(crate) const SET_A_HI: [u8; 22] = [
        0x17, 0x19, 0x2e, 0x26, // header checksum, over the offset too
        0x09, // type: Set, synced
        0x01, 0x00, // key_len: 1
        0x02, 0x00, 0x00, 0x00, // value_len: 2
        0x31, 0x8d, 0xe2, 0x77, 0x90, 0x61, 0xc1, 0x8f, // payload checksum
        0x61, // key: "a"
        0x68, 0x69, // value: "hi"
    ];

    /// Delete `a`, on its own at offset 22, after `SET_A_HI`, as tally
    /// writes it once `SET_A_HI` is durable.
    pub(crate) const DELETE_A: [u8; 20] = [
        0x33, 0x58, 0x04, 0xaf, // header checksum
        0x0a, // type: Delete, synced
        0x01, 0x00, // key_len: 1
        0x00, 0x00, 0x00, 0x00, // value_len: 0
        0x3c, 0xfc, 0xcb, 0xb4, 0x45, 0x84, 0x2f, 0x8c, // payload checksum
        0x61, // key: "a"
    ];

    /// At offset 0: a batch of `a` = `hi` then delete `a`.
    pub(crate) const BATCH_OF_SET_AND_DELETE: [u8; 69] = [
        0x01, 0x20, 0xd4, 0xd6, // header checksum
        0x0b, // type: Batch, synced
        0x00, 0x00, // key_len: 0
        0x08, 0x00, 0x00, 0x00, // value_len: 8
        0xc2, 0x34, 0xe0, 0x29, 0xd3, 0xef, 0xe5, 0x9a, // payload checksum
        0x2a, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // body_len: 42
        0xe9, 0xcd, 0xff, 0xf9, // header checksum, at offset 27
        0x41, // type: Set, inside a batch
        0x01, 0x00, 0x02, 0x00, 0x00, 0x00, // key_len 1, value_len 2
        0x31, 0x8d, 0xe2, 0x77, 0x90, 0x61, 0xc1, 0x8f, // payload checksum
        0x61, 0x68, 0x69, // "a", "hi"
        0xf6, 0xe5, 0x13, 0xcf, // header checksum, at offset 49
        0x42, // type: Delete, inside a batch
        0x01, 0x00, 0x00, 0x00, 0x00, 0x00, // key_len 1, value_len 0
        0x3c, 0xfc, 0xcb, 0xb4, 0x45, 0x84, 0x2f, 0x8c, // payload checksum
        0x61, // "a"
    ];

    /// `a` = 20 bytes of `a`, compressed, on its own at offset 0. The value
    /// is an LZ4 block written by hand: a literal `a`, a match of 14 at
    /// offset 1, then five literals.
    pub(crate) const SET_A_COMPRESSED: [u8; 35] = [
        0x21, 0xba, 0xbd, 0x91, // header checksum
        0x89, // type: Set, compressed, synced
        0x01, 0x00, // key_len: 1
        0x0f, 0x00, 0x00, 0x00, // value_len: 15, as stored
        0x0d, 0x57, 0xee, 0xbc, 0xd1, 0x36, 0x02, 0x9c, // payload checksum
        0x61, // key: "a"
        0x01, // codec: LZ4
        0x14, 0x00, 0x00, 0x00, // raw_len: 20
        0x1a, 0x61, 0x01, 0x00, // 1 literal "a", a match of 14 at offset 1
        0x50, 0x61, 0x61, 0x61, 0x61, 0x61, // 5 literals "aaaaa"
    ];

    fn key(bytes: &[u8]) -> Key {
        Key::try_from(bytes).unwrap()
    }

    fn value(bytes: &[u8]) -> Value {
        Value::try_from(bytes).unwrap()
    }

    fn set(k: &[u8], v: &[u8]) -> Record {
        Record::Set {
            key: key(k),
            value: value(v),
            compressed: false,
        }
    }

    fn header(bytes: &[u8]) -> &[u8; HEADER_LEN] {
        bytes[..HEADER_LEN].try_into().unwrap()
    }

    /// A header with a valid checksum at offset 0 over these fields.
    fn header_with(type_byte: u8, key_len: u16, value_len: u32) -> [u8; HEADER_LEN] {
        let mut bytes = [0u8; HEADER_LEN];
        bytes[4] = type_byte;
        bytes[5..7].copy_from_slice(&key_len.to_le_bytes());
        bytes[7..11].copy_from_slice(&value_len.to_le_bytes());
        seal(&mut bytes, 0);
        bytes
    }

    #[test]
    fn encode_matches_the_format() {
        let mut buf = vec![0xaa];
        encode(&set(b"a", b"hi"), Place::Top, 0, &mut buf);
        encode(&Record::Delete { key: key(b"a") }, Place::Top, 22, &mut buf);
        assert_eq!(buf[0], 0xaa, "encode appends");
        assert_eq!(buf[1 + 4], 0x01, "encode writes no SYNCED");
        mark_synced(&mut buf[1..], 0);
        mark_synced(&mut buf[23..], 22);
        assert_eq!(buf[1..23], SET_A_HI);
        assert_eq!(buf[23..], DELETE_A);

        let mut batch = Vec::new();
        encode(&Record::Batch { body_len: 42 }, Place::Top, 0, &mut batch);
        mark_synced(&mut batch, 0);
        encode(&set(b"a", b"hi"), Place::Inner, 27, &mut batch);
        encode(
            &Record::Delete { key: key(b"a") },
            Place::Inner,
            49,
            &mut batch,
        );
        assert_eq!(batch, BATCH_OF_SET_AND_DELETE);

        let mut compressed = Vec::new();
        let record = Record::Set {
            key: key(b"a"),
            value: value(&SET_A_COMPRESSED[HEADER_LEN + 1..]),
            compressed: true,
        };
        encode(&record, Place::Top, 0, &mut compressed);
        mark_synced(&mut compressed, 0);
        assert_eq!(compressed, SET_A_COMPRESSED);
        let h = decode_header(header(&SET_A_COMPRESSED), 0).unwrap();
        assert!(h.fields().compressed);
        assert_eq!(
            decode_payload(h, &SET_A_COMPRESSED[HEADER_LEN..]),
            Ok(record)
        );
    }

    #[test]
    fn decode_reads_what_encode_wrote() {
        let h = decode_header(header(&SET_A_HI), 0).unwrap();
        assert_eq!(
            h.fields(),
            Fields {
                kind: Kind::Set,
                place: Place::Top,
                key_len: 1,
                value_len: 2,
                compressed: false,
            }
        );
        assert_eq!(h.record_len(), 22);
        assert_eq!(
            decode_payload(h, &SET_A_HI[HEADER_LEN..]),
            Ok(set(b"a", b"hi"))
        );
        assert_eq!(
            decode_index_op(h, &SET_A_HI[HEADER_LEN..]),
            Ok(IndexOp::Set { key: b"a" })
        );

        let inner = &BATCH_OF_SET_AND_DELETE[27 + 22..];
        let h = decode_header(header(inner), 49).unwrap();
        assert_eq!(h.fields().place, Place::Inner);
        assert_eq!(
            decode_payload(h, &inner[HEADER_LEN..]),
            Ok(Record::Delete { key: key(b"a") })
        );
    }

    #[test]
    fn a_record_at_another_offset_fails_its_header_checksum() {
        assert_eq!(
            decode_header(header(&SET_A_HI), 22),
            Err(DecodeError::Corrupt(CorruptionReason::HeaderChecksum))
        );
    }

    #[test]
    fn moving_a_header_reseals_it_on_its_own_at_the_new_offset() {
        let mut moved = *header(&BATCH_OF_SET_AND_DELETE[27..]);
        move_header(&mut moved, 0);
        assert_eq!(moved, *header(&SET_A_HI));
    }

    #[test]
    fn a_set_may_have_an_empty_value() {
        let mut buf = Vec::new();
        encode(&set(b"a", b""), Place::Top, 7, &mut buf);
        let h = decode_header(header(&buf), 7).unwrap();
        assert_eq!(decode_payload(h, &buf[HEADER_LEN..]), Ok(set(b"a", b"")));
    }

    #[test]
    fn decode_header_rejects_what_breaks_a_rule() {
        let corrupt = |reason| Err(DecodeError::Corrupt(reason));
        let unsupported = |reason| Err(DecodeError::Unsupported(reason));
        let unknown = |byte| unsupported(UnsupportedReason::UnknownType(byte));
        let cases = [
            (header_with(0x01, 0, 2), corrupt(CorruptionReason::EmptyKey)),
            (
                header_with(0x02, 1, 1),
                corrupt(CorruptionReason::DeleteWithValue),
            ),
            (header_with(0x03, 1, 8), corrupt(CorruptionReason::BadBatch)),
            (header_with(0x03, 0, 9), corrupt(CorruptionReason::BadBatch)),
            (header_with(0x43, 0, 8), corrupt(CorruptionReason::BadFlags)),
            (header_with(0x82, 1, 0), corrupt(CorruptionReason::BadFlags)),
            (header_with(0x83, 0, 8), corrupt(CorruptionReason::BadFlags)),
            (header_with(0xc2, 1, 0), corrupt(CorruptionReason::BadFlags)),
            (header_with(0x81, 1, 5), corrupt(CorruptionReason::BadFlags)),
            (header_with(0x00, 1, 2), corrupt(CorruptionReason::ZeroType)),
            (header_with(0x80, 1, 6), corrupt(CorruptionReason::ZeroType)),
            (header_with(0x08, 1, 2), corrupt(CorruptionReason::ZeroType)),
            (header_with(0x3c, 1, 2), unknown(0x3c)),
            (header_with(0x34, 1, 2), unknown(0x34)),
            (header_with(0x10, 1, 2), unknown(0x10)),
            (header_with(0x84, 1, 6), unknown(0x84)),
            (header_with(0x05, 1, 2), unknown(0x05)),
            (header_with(0x0d, 1, 2), unknown(0x0d)),
            (header_with(0x49, 1, 2), corrupt(CorruptionReason::BadFlags)),
            (header_with(0x4a, 1, 0), corrupt(CorruptionReason::BadFlags)),
            (header_with(0xc9, 1, 6), corrupt(CorruptionReason::BadFlags)),
            (header_with(0x11, 1, 2), unknown(0x11)),
            (header_with(0x21, 1, 2), unknown(0x21)),
            (header_with(0x31, 1, 2), unknown(0x31)),
            (header_with(0x32, 1, 0), unknown(0x32)),
            (header_with(0x33, 0, 8), unknown(0x33)),
            (header_with(0x71, 1, 2), unknown(0x71)),
            (header_with(0x86, 1, 0), unknown(0x86)),
            (
                header_with(0x01, MAX_KEY_LEN as u16 + 1, 2),
                unsupported(UnsupportedReason::OverLimit {
                    field: Field::Key,
                    len: MAX_KEY_LEN + 1,
                    max: MAX_KEY_LEN,
                }),
            ),
            (
                header_with(0x01, 1, MAX_VALUE_LEN as u32 + 1),
                unsupported(UnsupportedReason::OverLimit {
                    field: Field::Value,
                    len: MAX_VALUE_LEN + 1,
                    max: MAX_VALUE_LEN,
                }),
            ),
            ([0; HEADER_LEN], corrupt(CorruptionReason::HeaderChecksum)),
        ];
        for (bytes, expected) in cases {
            assert_eq!(
                decode_header(&bytes, 0).map(Header::fields),
                expected,
                "{bytes:02x?}"
            );
        }
        for (byte, key_len, value_len) in [(0x09, 1, 2), (0x0a, 1, 0), (0x0b, 0, 8), (0x89, 1, 6)] {
            let header = decode_header(&header_with(byte, key_len, value_len), 0).unwrap();
            assert_eq!(header.fields().place, Place::Top, "{byte:02x}");
        }
        let at_the_limits = header_with(0x01, MAX_KEY_LEN as u16, MAX_VALUE_LEN as u32);
        assert!(decode_header(&at_the_limits, 0).is_ok());
    }

    #[test]
    fn decode_payload_rejects_a_damaged_or_zeroed_payload() {
        let h = decode_header(header(&SET_A_HI), 0).unwrap();
        for payload in [&b"ahX"[..], &[0, 0, 0]] {
            assert_eq!(
                decode_payload(h, payload),
                Err(DecodeError::Corrupt(CorruptionReason::PayloadChecksum))
            );
        }
    }

    #[test]
    #[should_panic(expected = "caller passed a payload of the wrong length")]
    fn decode_payload_panics_when_the_caller_passes_the_wrong_length() {
        let h = decode_header(header(&SET_A_HI), 0).unwrap();
        let _ = decode_payload(h, b"ah");
    }

    #[test]
    fn at_attaches_the_offset() {
        assert!(matches!(
            DecodeError::Corrupt(CorruptionReason::HeaderChecksum).at(4096),
            Error::Corruption {
                offset: 4096,
                reason: CorruptionReason::HeaderChecksum
            }
        ));
    }

    #[test]
    fn a_compressed_set_has_its_flag_in_the_type_byte_at_either_place() {
        let set = |place| Fields {
            kind: Kind::Set,
            place,
            key_len: 1,
            value_len: 6,
            compressed: true,
        };
        for (byte, place) in [(0x81, Place::Top), (0xc1, Place::Inner)] {
            let decoded = decode_header(&header_with(byte, 1, 6), 0).map(Header::fields);
            assert_eq!(decoded, Ok(set(place)));
            assert_eq!(set(place).to_bytes()[0], byte);
        }
    }

    #[test]
    fn decompress_reads_an_lz4_block_written_by_hand() {
        let stored = &SET_A_COMPRESSED[HEADER_LEN + 1..];
        assert_eq!(decompress(stored), Ok(value(&[b'a'; 20])));
    }

    #[test]
    fn compress_shrinks_a_value_that_decompresses_back() {
        let original = b"tally ".repeat(160);
        let stored = compress(Compression::Lz4, &original).unwrap();
        assert_eq!(stored[..5], [1, 0xc0, 0x03, 0, 0], "codec, raw_len 960");
        assert!(stored.len() < 100, "{} bytes", stored.len());
        assert_eq!(decompress(&stored), Ok(value(&original)));
    }

    #[test]
    fn compress_keeps_a_value_it_cannot_shrink() {
        let incompressible: Vec<u8> = (0..=255).collect();
        assert_eq!(compress(Compression::Lz4, &incompressible), None);
        assert_eq!(compress(Compression::Lz4, b""), None);
        assert_eq!(compress(Compression::None, &[b'a'; 100]), None);
        let op = Op::Set {
            key: key(b"k"),
            value: value(&incompressible),
            compressed: false,
        };
        let kept = Op::Set {
            key: key(b"k"),
            value: value(&incompressible),
            compressed: false,
        };
        assert_eq!(op.compress(Compression::Lz4), kept);
    }

    /// From 13 bytes of one value, `lz4_flex` writes an 11-byte block, so
    /// with the 5-byte prefix 16 bytes store no shorter and stay raw.
    #[test]
    fn a_value_is_compressed_only_if_that_is_strictly_shorter() {
        assert_eq!(lz4_flex::block::compress(&[b'a'; 16]).len(), 11);
        assert_eq!(compress(Compression::Lz4, &[b'a'; 16]), None);
        let stored = compress(Compression::Lz4, &[b'a'; 17]).unwrap();
        assert_eq!(stored.len(), 16);
        assert_eq!(decompress(&stored), Ok(value(&[b'a'; 17])));
    }

    #[test]
    fn decompress_rejects_what_does_not_decompress_to_its_raw_len() {
        let twenty_as = || -> [u8; 15] { SET_A_COMPRESSED[HEADER_LEN + 1..].try_into().unwrap() };
        let mut longer = twenty_as();
        longer[1] = 21;
        let mut shorter = twenty_as();
        shorter[1] = 19;
        let mut bad_offset = twenty_as();
        bad_offset[7] = 2;
        let cut = &twenty_as()[..14];
        let corrupt = Err(DecodeError::Corrupt(CorruptionReason::Decompress));
        for stored in [
            &longer[..],
            &shorter,
            &bad_offset,
            cut,
            &[1, 1, 0, 0, 0, 0xff],
        ] {
            assert_eq!(decompress(stored), corrupt, "{stored:02x?}");
        }
    }

    #[test]
    fn decompress_refuses_a_raw_len_of_zero_or_over_the_limit() {
        assert_eq!(
            decompress(&[1, 0, 0, 0, 0, 0x00]),
            Err(DecodeError::Corrupt(CorruptionReason::BadFlags))
        );
        let over = (MAX_VALUE_LEN as u32 + 1).to_le_bytes();
        assert_eq!(
            decompress(&[1, over[0], over[1], over[2], over[3], 0]),
            Err(DecodeError::Unsupported(UnsupportedReason::OverLimit {
                field: Field::Value,
                len: MAX_VALUE_LEN + 1,
                max: MAX_VALUE_LEN,
            }))
        );
    }

    #[test]
    fn decompress_refuses_a_reserved_codec() {
        for codec in [0, 2, 3, 0x80, 0xff] {
            assert_eq!(
                decompress(&[codec, 1, 0, 0, 0, 0]),
                Err(DecodeError::Unsupported(UnsupportedReason::UnknownCodec(
                    codec
                ))),
                "{codec}"
            );
        }
    }

    mod props {
        use super::*;
        use proptest::prelude::*;

        fn any_record() -> impl Strategy<Value = Record> {
            let key = proptest::collection::vec(any::<u8>(), 1..=64);
            let value = proptest::collection::vec(any::<u8>(), 0..=256);
            prop_oneof![
                (key.clone(), value, any::<bool>()).prop_map(|(k, v, compressed)| Record::Set {
                    key: super::key(&k),
                    compressed: compressed && v.len() > COMPRESSED_PREFIX_LEN,
                    value: super::value(&v),
                }),
                key.prop_map(|k| Record::Delete {
                    key: super::key(&k)
                }),
                any::<u64>().prop_map(|body_len| Record::Batch { body_len }),
            ]
        }

        fn placed() -> impl Strategy<Value = (Record, Place)> {
            (any_record(), any::<bool>()).prop_map(|(record, inner)| {
                let batch = matches!(record, Record::Batch { .. });
                let place = if inner && !batch {
                    Place::Inner
                } else {
                    Place::Top
                };
                (record, place)
            })
        }

        fn decode(bytes: &[u8], offset: u64) -> Result<Record, DecodeError> {
            let h = decode_header(header(bytes), offset)?;
            if bytes.len() != HEADER_LEN + h.payload_len() {
                return Err(DecodeError::Corrupt(CorruptionReason::PayloadChecksum));
            }
            decode_payload(h, &bytes[HEADER_LEN..])
        }

        proptest! {
            #[test]
            fn round_trip((record, place) in placed(), offset in any::<u64>()) {
                let mut buf = Vec::new();
                encode(&record, place, offset, &mut buf);
                let decoded = decode_header(header(&buf), offset).map(|h| h.fields().place);
                prop_assert_eq!(decoded, Ok(place));
                prop_assert_eq!(decode(&buf, offset), Ok(record));
            }

            #[test]
            fn any_one_byte_change_is_detected(
                record in any_record(),
                offset in any::<u64>(),
                at in any::<prop::sample::Index>(),
                flip in 1..=255u8,
            ) {
                let mut buf = Vec::new();
                encode(&record, Place::Top, offset, &mut buf);
                let at = at.index(buf.len());
                buf[at] ^= flip;
                prop_assert!(decode(&buf, offset).is_err());
            }

            #[test]
            fn decode_header_accepts_exactly_the_valid_headers(
                fields in any::<[u8; FIELDS_LEN]>(),
                offset in any::<u64>(),
            ) {
                let mut bytes = [0u8; HEADER_LEN];
                bytes[4..11].copy_from_slice(&fields);
                seal(&mut bytes, offset);
                prop_assert_eq!(
                    decode_header(&bytes, offset).map(Header::fields),
                    decode_fields(&fields)
                );
            }
        }
    }
}
