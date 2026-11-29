//! Arbitrary bytes into the decoder, at an arbitrary log offset. Bits of the
//! first byte choose whether to fix up the payload and header checksums
//! first, so the fuzzer reaches the checks behind them instead of stalling
//! on a CRC match, or to take the bytes as a value and write it compressed.
//!
//! Must never panic, and anything that decodes must re-encode, at the same
//! offset and place, and with `SYNCED` if it had it, to exactly the bytes
//! it came from. A compressed value
//! that decompresses is within the limit, and a value written compressed
//! decodes and decompresses back to itself.

#![no_main]

use libfuzzer_sys::fuzz_target;
use tally::fuzz::{
    HEADER_LEN, Place, Record, SYNCED, compress, decode_header, decode_payload, decompress, encode,
    mark_synced, seal,
};
use tally::{Compression, Key, Value};

const FIX_HEADER: u8 = 1;
const FIX_PAYLOAD: u8 = 2;
const COMPRESS: u8 = 4;

/// Writes `value` as a compressed Set at `offset`, as a store set to LZ4
/// would, and reads it back.
fn round_trip(value: &[u8], offset: u64) {
    let Some(stored) = compress(Compression::Lz4, value) else {
        return;
    };
    assert!(stored.len() < value.len(), "stored only if shorter");
    let record = Record::Set {
        table: 0,
        key: Key::try_from(&b"k"[..]).unwrap(),
        value: Value::try_from(&stored[..]).unwrap(),
        compressed: true,
    };
    let mut bytes = Vec::new();
    encode(&record, Place::Top, offset, &mut bytes);
    let header = decode_header(bytes[..HEADER_LEN].try_into().unwrap(), offset).unwrap();
    assert_eq!(decode_payload(header, &bytes[HEADER_LEN..]), Ok(record));
    assert_eq!(decompress(&stored).unwrap().as_bytes(), value);
}

fuzz_target!(|data: &[u8]| {
    let Some((&flags, rest)) = data.split_first() else {
        return;
    };
    let Some((offset, rest)) = rest.split_first_chunk::<8>() else {
        return;
    };
    let offset = u64::from_le_bytes(*offset);
    if flags & COMPRESS != 0 {
        round_trip(rest, offset);
        return;
    }
    if rest.len() < HEADER_LEN {
        return;
    }
    let mut bytes = rest.to_vec();

    // The payload checksum sits inside the header, so fix it first.
    if flags & FIX_PAYLOAD != 0 {
        let key_len = u16::from_le_bytes([bytes[5], bytes[6]]) as usize;
        let value_len = u32::from_le_bytes([bytes[7], bytes[8], bytes[9], bytes[10]]) as usize;
        let end = HEADER_LEN.saturating_add(key_len).saturating_add(value_len);
        if let Some(payload) = bytes.get(HEADER_LEN..end) {
            let checksum = crc_fast::checksum(crc_fast::CrcAlgorithm::Crc64Nvme, payload);
            bytes[11..19].copy_from_slice(&checksum.to_le_bytes());
        }
    }
    if flags & FIX_HEADER != 0 {
        seal(&mut bytes[..HEADER_LEN], offset);
    }

    let header_bytes = bytes[..HEADER_LEN].try_into().unwrap();
    let Ok(header) = decode_header(header_bytes, offset) else {
        return;
    };
    assert!(
        decode_header(header_bytes, offset.wrapping_add(1)).is_err(),
        "a header belongs to one offset"
    );
    let Some(payload) = bytes[HEADER_LEN..].get(..header.payload_len()) else {
        return;
    };
    let Ok(record) = decode_payload(header, payload) else {
        return;
    };

    let mut again = Vec::new();
    encode(&record, header.fields().place, offset, &mut again);
    if bytes[4] & SYNCED != 0 {
        mark_synced(&mut again, offset);
    }
    assert_eq!(again, bytes[..header.record_len() as usize]);

    if let Record::Set {
        value,
        compressed: true,
        ..
    } = &record
        && let Ok(raw) = decompress(value.as_bytes())
    {
        assert!(!raw.as_bytes().is_empty(), "raw_len is at least 1");
    }
});
