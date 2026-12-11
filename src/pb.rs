//! Protobuf wire format, by hand, for the dozen REAPI messages we touch.
//!
//! Decoding borrows: a field's bytes are a slice of the request, so blob data
//! goes from the HTTP/2 frame to the hasher and the store with no copy, and an
//! ActionResult is stored as the exact bytes buck2 sent. Encoding writes
//! straight into the gRPC message buffer. Unknown fields are skipped, as
//! protobuf requires.

use crate::digest::{len64, Dig, Key};
use crate::h2::Status;

/// A decoded field value.
#[derive(Clone, Copy, Debug)]
pub enum Val<'a> {
    /// Wire type 0.
    Varint(u64),
    /// Wire type 2: bytes, string or sub-message.
    Len(&'a [u8]),
    /// Fixed-width values and groups: never used by REAPI, only skipped.
    Skipped,
}

/// Iterate `(field number, value)` over an encoded message.
pub fn fields(buf: &[u8]) -> Fields<'_> {
    Fields { buf }
}

/// Iterator returned by [`fields`].
pub struct Fields<'a> {
    buf: &'a [u8],
}

/// Malformed protobuf.
#[derive(Debug)]
pub struct Malformed;

fn varint(buf: &mut &[u8]) -> Result<u64, Malformed> {
    let mut v = 0u64;
    for i in 0..10 {
        let (&b, rest) = buf.split_first().ok_or(Malformed)?;
        *buf = rest;
        // The tenth byte carries bit 63 only: anything more overflows u64.
        if i == 9 && b > 1 {
            return Err(Malformed);
        }
        v |= u64::from(b & 0x7f) << (7 * i);
        if b < 0x80 {
            return Ok(v);
        }
    }
    Err(Malformed)
}

/// A key: field number (1 ..= 2^29-1) and wire type.
fn key(buf: &mut &[u8]) -> Result<(u32, u64), Malformed> {
    let tag = varint(buf)?;
    let field = u32::try_from(tag >> 3).map_err(|_| Malformed)?;
    if field == 0 || field > (1 << 29) - 1 {
        return Err(Malformed);
    }
    Ok((field, tag & 7))
}

fn value<'a>(buf: &mut &'a [u8], field: u32, wire: u64) -> Result<Val<'a>, Malformed> {
    Ok(match wire {
        0 => Val::Varint(varint(buf)?),
        2 => {
            let n = usize::try_from(varint(buf)?).map_err(|_| Malformed)?;
            let (v, rest) = buf.split_at_checked(n).ok_or(Malformed)?;
            *buf = rest;
            Val::Len(v)
        }
        1 | 5 => {
            *buf = buf.get(if wire == 1 { 8 } else { 4 }..).ok_or(Malformed)?;
            Val::Skipped
        }
        // START_GROUP: skip to the matching END_GROUP, nested groups included.
        3 => loop {
            let (f, w) = key(buf)?;
            if w == 4 {
                break if f == field {
                    Val::Skipped
                } else {
                    return Err(Malformed);
                };
            }
            value(buf, f, w)?;
        },
        _ => return Err(Malformed), // stray END_GROUP, or wire types 6/7
    })
}

impl<'a> Iterator for Fields<'a> {
    type Item = Result<(u32, Val<'a>), Malformed>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.buf.is_empty() {
            return None;
        }
        let r = key(&mut self.buf).and_then(|(f, w)| Ok((f, value(&mut self.buf, f, w)?)));
        if r.is_err() {
            self.buf = &[]; // stop after the first error
        }
        Some(r)
    }
}

/// Bytes a varint of `v` takes.
pub fn varint_len(v: u64) -> usize {
    usize::try_from((64 - (v | 1).leading_zeros()).div_ceil(7)).unwrap_or(10)
}

/// Append `v` as a varint.
pub fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(u8::try_from(v & 0x7f).unwrap_or(0) | 0x80);
        v >>= 7;
    }
    out.push(u8::try_from(v).unwrap_or(0));
}

/// Append a length-delimited field's key and length; the caller appends
/// exactly `len` bytes of body.
pub fn put_len(out: &mut Vec<u8>, field: u32, len: usize) {
    put_varint(out, u64::from(field) << 3 | 2);
    put_varint(out, len64(len));
}

/// Append a bytes/string/message field.
pub fn put_bytes(out: &mut Vec<u8>, field: u32, b: &[u8]) {
    put_len(out, field, b.len());
    out.extend_from_slice(b);
}

/// Append a varint field (int64, bool, enum), skipping proto3's default 0.
pub fn put_uint(out: &mut Vec<u8>, field: u32, v: u64) {
    if v != 0 {
        put_varint(out, u64::from(field) << 3);
        put_varint(out, v);
    }
}

/// Encoded size of a length-delimited field carrying `len` bytes.
pub fn len_field_size(field: u32, len: usize) -> usize {
    varint_len(u64::from(field) << 3 | 2) + varint_len(len64(len)) + len
}

fn bad(what: &str) -> Status {
    Status::invalid_argument(format!("malformed {what}: not valid protobuf"))
}

/// Decode and validate a `Digest`. Uppercase hex is accepted and normalised.
pub fn digest(b: &[u8]) -> Result<Dig, Status> {
    let (mut hash, mut size) = (&b""[..], 0u64);
    for f in fields(b) {
        match f.map_err(|_| bad("Digest"))? {
            (1, Val::Len(h)) => hash = h,
            (2, Val::Varint(s)) => size = s,
            _ => {}
        }
    }
    let key = std::str::from_utf8(hash)
        .ok()
        .and_then(Key::parse_hex)
        .ok_or_else(|| {
            Status::invalid_argument(format!(
                "expected a 64-hex sha256 digest, got {:?} (is buck2 configured for SHA256?)",
                String::from_utf8_lossy(hash)
            ))
        })?;
    // int64 on the wire: a negative size arrives as a huge varint.
    let size = i64::try_from(size)
        .ok()
        .and_then(|s| u64::try_from(s).ok())
        .ok_or_else(|| {
            Status::invalid_argument(format!("negative size_bytes in digest {}", key.hex()))
        })?;
    Ok(Dig { key, size })
}

/// Encoded `Digest` message for `d` (lowercase hex).
pub fn encode_digest(d: &Dig) -> Vec<u8> {
    let mut out = Vec::with_capacity(80);
    put_bytes(&mut out, 1, d.key.hex().as_bytes());
    put_uint(&mut out, 2, d.size);
    out
}

/// Encoded `google.rpc.Status`; empty for OK.
pub fn encode_status(s: Option<&Status>) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(s) = s {
        put_uint(&mut out, 1, u64::from(s.code));
        put_bytes(&mut out, 2, s.msg.as_bytes());
    }
    out
}

/// Find the first length-delimited field `want` (a sub-message or string).
pub fn find_len<'a>(b: &'a [u8], want: u32, what: &str) -> Result<Option<&'a [u8]>, Status> {
    for f in fields(b) {
        if let (n, Val::Len(v)) = f.map_err(|_| bad(what))? {
            if n == want {
                return Ok(Some(v));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bazel_remote_apis::build::bazel::remote::execution::v2 as re;
    use prost::Message;

    #[test]
    fn varints_round_trip_at_every_width() {
        for v in [
            0,
            1,
            127,
            128,
            300,
            16383,
            16384,
            u64::from(u32::MAX),
            u64::MAX,
        ] {
            let mut out = Vec::new();
            put_varint(&mut out, v);
            assert_eq!(out.len(), varint_len(v), "{v}");
            assert_eq!(varint(&mut out.as_slice()).unwrap(), v);
        }
    }

    #[test]
    fn digest_matches_prost_both_ways() {
        let d = Dig::of(b"abc");
        let theirs = re::Digest {
            hash: d.key.hex(),
            size_bytes: 3,
        };
        assert_eq!(encode_digest(&d), theirs.encode_to_vec());
        let upper = re::Digest {
            hash: d.key.hex().to_ascii_uppercase(),
            size_bytes: 3,
        };
        assert_eq!(digest(&upper.encode_to_vec()).unwrap(), d);
        let neg = re::Digest {
            hash: d.key.hex(),
            size_bytes: -1,
        };
        assert!(digest(&neg.encode_to_vec())
            .unwrap_err()
            .msg
            .contains("negative"));
    }

    #[test]
    fn unknown_and_fixed_fields_are_skipped_and_truncation_is_an_error() {
        let mut m = Vec::new();
        put_varint(&mut m, 9 << 3 | 1); // fixed64, field 9
        m.extend_from_slice(&[0; 8]);
        put_uint(&mut m, 2, 5);
        let got: Vec<_> = fields(&m).collect::<Result<_, _>>().unwrap();
        assert!(matches!(got[..], [(9, Val::Skipped), (2, Val::Varint(5))]));
        put_len(&mut m, 1, 10); // claims 10 bytes, has none
        assert!(fields(&m).any(|f| f.is_err()));
    }

    #[test]
    fn overlong_varints_and_illegal_field_numbers_are_malformed() {
        let mut over = vec![0x80u8; 9];
        over.push(0x02); // bit 64: beyond u64
        assert!(varint(&mut over.as_slice()).is_err());
        let mut max = vec![0xffu8; 9];
        max.push(0x01);
        assert_eq!(varint(&mut max.as_slice()).unwrap(), u64::MAX);
        assert!(fields(&[0x00, 0x01]).any(|f| f.is_err()), "field 0");
        let mut big = Vec::new();
        put_varint(&mut big, (1 << 29) << 3); // field 2^29
        big.push(0);
        assert!(fields(&big).any(|f| f.is_err()), "field above 2^29-1");
    }

    #[test]
    fn unknown_groups_are_skipped_including_nested() {
        // field 7 START_GROUP { field 8 START_GROUP { varint } END 8 } END 7, then field 2.
        let m = [
            7 << 3 | 3,
            8 << 3 | 3,
            1 << 3,
            5,
            8 << 3 | 4,
            7 << 3 | 4,
            2 << 3,
            9,
        ];
        let got: Vec<_> = fields(&m).collect::<Result<_, _>>().unwrap();
        assert!(
            matches!(got[..], [(7, Val::Skipped), (2, Val::Varint(9))]),
            "{got:?}"
        );
        assert!(
            fields(&[7 << 3 | 3, 1 << 3, 5]).any(|f| f.is_err()),
            "unterminated group"
        );
    }
}
