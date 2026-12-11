//! HPACK (RFC 7541) decoding, enough for request headers: static and dynamic
//! tables, integer and string literals, Huffman. We only route on `:path`,
//! but every block must still be decoded in order to keep the dynamic table in
//! step with the client's encoder.
//!
//! Responses need no encoder: they use static-table indices and literals
//! "without indexing", which never touch the client's table.

use std::collections::VecDeque;
use std::sync::OnceLock;

/// Header block could not be decoded: a connection error (COMPRESSION_ERROR).
#[derive(Debug, PartialEq)]
pub struct Bad(pub &'static str);

/// RFC 7541 Appendix A.
const STATIC: [(&str, &str); 61] = [
    (":authority", ""),
    (":method", "GET"),
    (":method", "POST"),
    (":path", "/"),
    (":path", "/index.html"),
    (":scheme", "http"),
    (":scheme", "https"),
    (":status", "200"),
    (":status", "204"),
    (":status", "206"),
    (":status", "304"),
    (":status", "400"),
    (":status", "404"),
    (":status", "500"),
    ("accept-charset", ""),
    ("accept-encoding", "gzip, deflate"),
    ("accept-language", ""),
    ("accept-ranges", ""),
    ("accept", ""),
    ("access-control-allow-origin", ""),
    ("age", ""),
    ("allow", ""),
    ("authorization", ""),
    ("cache-control", ""),
    ("content-disposition", ""),
    ("content-encoding", ""),
    ("content-language", ""),
    ("content-length", ""),
    ("content-location", ""),
    ("content-range", ""),
    ("content-type", ""),
    ("cookie", ""),
    ("date", ""),
    ("etag", ""),
    ("expect", ""),
    ("expires", ""),
    ("from", ""),
    ("host", ""),
    ("if-match", ""),
    ("if-modified-since", ""),
    ("if-none-match", ""),
    ("if-range", ""),
    ("if-unmodified-since", ""),
    ("last-modified", ""),
    ("link", ""),
    ("location", ""),
    ("max-forwards", ""),
    ("proxy-authenticate", ""),
    ("proxy-authorization", ""),
    ("range", ""),
    ("referer", ""),
    ("refresh", ""),
    ("retry-after", ""),
    ("server", ""),
    ("set-cookie", ""),
    ("strict-transport-security", ""),
    ("transfer-encoding", ""),
    ("user-agent", ""),
    ("vary", ""),
    ("via", ""),
    ("www-authenticate", ""),
];

/// A (name, value) pair in the dynamic table.
type Field = (Box<[u8]>, Box<[u8]>);

/// Decoder state for one connection.
pub struct Decoder {
    /// Newest first.
    table: VecDeque<Field>,
    size: usize,
    /// Limit the client may resize up to: our SETTINGS_HEADER_TABLE_SIZE.
    max: usize,
    limit: usize,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            table: VecDeque::new(),
            size: 0,
            max: 4096,
            limit: 4096,
        }
    }
}

fn int(buf: &mut &[u8], prefix: u32) -> Result<usize, Bad> {
    let (&first, rest) = buf.split_first().ok_or(Bad("truncated integer"))?;
    *buf = rest;
    let mask = (1u8 << prefix) - 1;
    if first & mask < mask {
        return Ok(usize::from(first & mask));
    }
    // At most 4 continuation bytes (28 bits): far above any sane header.
    let mut v = u64::from(mask);
    for shift in (0..28).step_by(7) {
        let (&b, rest) = buf.split_first().ok_or(Bad("truncated integer"))?;
        *buf = rest;
        v += u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return usize::try_from(v).map_err(|_| Bad("integer overflow"));
        }
    }
    Err(Bad("integer overflow"))
}

fn string(buf: &mut &[u8]) -> Result<Vec<u8>, Bad> {
    let huff = buf.first().ok_or(Bad("truncated string"))? & 0x80 != 0;
    let n = int(buf, 7)?;
    let (s, rest) = buf.split_at_checked(n).ok_or(Bad("truncated string"))?;
    *buf = rest;
    if huff {
        huffman_decode(s)
    } else {
        Ok(s.to_vec())
    }
}

impl Decoder {
    fn get(&self, i: usize) -> Result<(&[u8], &[u8]), Bad> {
        match i {
            0 => Err(Bad("index 0")),
            1..=61 => Ok((STATIC[i - 1].0.as_bytes(), STATIC[i - 1].1.as_bytes())),
            _ => self
                .table
                .get(i - 62)
                .map(|(n, v)| (&n[..], &v[..]))
                .ok_or(Bad("index past the dynamic table")),
        }
    }

    fn evict_to(&mut self, max: usize) {
        while self.size > max {
            let (n, v) = self.table.pop_back().expect("size > 0 implies entries");
            self.size -= n.len() + v.len() + 32;
        }
    }

    fn insert(&mut self, n: &[u8], v: &[u8]) {
        let sz = n.len() + v.len() + 32;
        self.evict_to(self.max.saturating_sub(sz));
        if sz <= self.max {
            self.table.push_front((n.into(), v.into()));
            self.size += sz;
        }
    }

    /// Decode a complete header block, calling `on(name, value)` per field.
    pub fn decode(&mut self, mut buf: &[u8], mut on: impl FnMut(&[u8], &[u8])) -> Result<(), Bad> {
        let mut fields = false;
        while let Some(&b) = buf.first() {
            // Table size updates may only open a block (RFC 7541 4.2).
            fields |= b & 0xe0 != 0x20;
            if b & 0x80 != 0 {
                let i = int(&mut buf, 7)?;
                let (n, v) = self.get(i)?;
                on(n, v);
            } else if b & 0xe0 == 0x20 {
                if fields {
                    return Err(Bad("table size update after a header field"));
                }
                let m = int(&mut buf, 5)?;
                if m > self.limit {
                    return Err(Bad("table size update above SETTINGS_HEADER_TABLE_SIZE"));
                }
                self.max = m;
                self.evict_to(m);
            } else {
                // 01: incremental indexing (6-bit). 0000/0001: not indexed (4-bit).
                let indexing = b & 0x40 != 0;
                let i = int(&mut buf, if indexing { 6 } else { 4 })?;
                let name = if i == 0 {
                    string(&mut buf)?
                } else {
                    self.get(i)?.0.to_vec()
                };
                let value = string(&mut buf)?;
                on(&name, &value);
                if indexing {
                    self.insert(&name, &value);
                }
            }
        }
        Ok(())
    }
}

/// RFC 7541 Appendix B as (bit length, code), indexed by symbol; 256 is EOS.
/// Copied from the h2 crate's generated table (MIT).
const HUFFMAN: [(u8, u32); 257] = [
    (13, 0x1ff8),
    (23, 0x7fffd8),
    (28, 0xfffffe2),
    (28, 0xfffffe3),
    (28, 0xfffffe4),
    (28, 0xfffffe5),
    (28, 0xfffffe6),
    (28, 0xfffffe7),
    (28, 0xfffffe8),
    (24, 0xffffea),
    (30, 0x3ffffffc),
    (28, 0xfffffe9),
    (28, 0xfffffea),
    (30, 0x3ffffffd),
    (28, 0xfffffeb),
    (28, 0xfffffec),
    (28, 0xfffffed),
    (28, 0xfffffee),
    (28, 0xfffffef),
    (28, 0xffffff0),
    (28, 0xffffff1),
    (28, 0xffffff2),
    (30, 0x3ffffffe),
    (28, 0xffffff3),
    (28, 0xffffff4),
    (28, 0xffffff5),
    (28, 0xffffff6),
    (28, 0xffffff7),
    (28, 0xffffff8),
    (28, 0xffffff9),
    (28, 0xffffffa),
    (28, 0xffffffb),
    (6, 0x14),
    (10, 0x3f8),
    (10, 0x3f9),
    (12, 0xffa),
    (13, 0x1ff9),
    (6, 0x15),
    (8, 0xf8),
    (11, 0x7fa),
    (10, 0x3fa),
    (10, 0x3fb),
    (8, 0xf9),
    (11, 0x7fb),
    (8, 0xfa),
    (6, 0x16),
    (6, 0x17),
    (6, 0x18),
    (5, 0x0),
    (5, 0x1),
    (5, 0x2),
    (6, 0x19),
    (6, 0x1a),
    (6, 0x1b),
    (6, 0x1c),
    (6, 0x1d),
    (6, 0x1e),
    (6, 0x1f),
    (7, 0x5c),
    (8, 0xfb),
    (15, 0x7ffc),
    (6, 0x20),
    (12, 0xffb),
    (10, 0x3fc),
    (13, 0x1ffa),
    (6, 0x21),
    (7, 0x5d),
    (7, 0x5e),
    (7, 0x5f),
    (7, 0x60),
    (7, 0x61),
    (7, 0x62),
    (7, 0x63),
    (7, 0x64),
    (7, 0x65),
    (7, 0x66),
    (7, 0x67),
    (7, 0x68),
    (7, 0x69),
    (7, 0x6a),
    (7, 0x6b),
    (7, 0x6c),
    (7, 0x6d),
    (7, 0x6e),
    (7, 0x6f),
    (7, 0x70),
    (7, 0x71),
    (7, 0x72),
    (8, 0xfc),
    (7, 0x73),
    (8, 0xfd),
    (13, 0x1ffb),
    (19, 0x7fff0),
    (13, 0x1ffc),
    (14, 0x3ffc),
    (6, 0x22),
    (15, 0x7ffd),
    (5, 0x3),
    (6, 0x23),
    (5, 0x4),
    (6, 0x24),
    (5, 0x5),
    (6, 0x25),
    (6, 0x26),
    (6, 0x27),
    (5, 0x6),
    (7, 0x74),
    (7, 0x75),
    (6, 0x28),
    (6, 0x29),
    (6, 0x2a),
    (5, 0x7),
    (6, 0x2b),
    (7, 0x76),
    (6, 0x2c),
    (5, 0x8),
    (5, 0x9),
    (6, 0x2d),
    (7, 0x77),
    (7, 0x78),
    (7, 0x79),
    (7, 0x7a),
    (7, 0x7b),
    (15, 0x7ffe),
    (11, 0x7fc),
    (14, 0x3ffd),
    (13, 0x1ffd),
    (28, 0xffffffc),
    (20, 0xfffe6),
    (22, 0x3fffd2),
    (20, 0xfffe7),
    (20, 0xfffe8),
    (22, 0x3fffd3),
    (22, 0x3fffd4),
    (22, 0x3fffd5),
    (23, 0x7fffd9),
    (22, 0x3fffd6),
    (23, 0x7fffda),
    (23, 0x7fffdb),
    (23, 0x7fffdc),
    (23, 0x7fffdd),
    (23, 0x7fffde),
    (24, 0xffffeb),
    (23, 0x7fffdf),
    (24, 0xffffec),
    (24, 0xffffed),
    (22, 0x3fffd7),
    (23, 0x7fffe0),
    (24, 0xffffee),
    (23, 0x7fffe1),
    (23, 0x7fffe2),
    (23, 0x7fffe3),
    (23, 0x7fffe4),
    (21, 0x1fffdc),
    (22, 0x3fffd8),
    (23, 0x7fffe5),
    (22, 0x3fffd9),
    (23, 0x7fffe6),
    (23, 0x7fffe7),
    (24, 0xffffef),
    (22, 0x3fffda),
    (21, 0x1fffdd),
    (20, 0xfffe9),
    (22, 0x3fffdb),
    (22, 0x3fffdc),
    (23, 0x7fffe8),
    (23, 0x7fffe9),
    (21, 0x1fffde),
    (23, 0x7fffea),
    (22, 0x3fffdd),
    (22, 0x3fffde),
    (24, 0xfffff0),
    (21, 0x1fffdf),
    (22, 0x3fffdf),
    (23, 0x7fffeb),
    (23, 0x7fffec),
    (21, 0x1fffe0),
    (21, 0x1fffe1),
    (22, 0x3fffe0),
    (21, 0x1fffe2),
    (23, 0x7fffed),
    (22, 0x3fffe1),
    (23, 0x7fffee),
    (23, 0x7fffef),
    (20, 0xfffea),
    (22, 0x3fffe2),
    (22, 0x3fffe3),
    (22, 0x3fffe4),
    (23, 0x7ffff0),
    (22, 0x3fffe5),
    (22, 0x3fffe6),
    (23, 0x7ffff1),
    (26, 0x3ffffe0),
    (26, 0x3ffffe1),
    (20, 0xfffeb),
    (19, 0x7fff1),
    (22, 0x3fffe7),
    (23, 0x7ffff2),
    (22, 0x3fffe8),
    (25, 0x1ffffec),
    (26, 0x3ffffe2),
    (26, 0x3ffffe3),
    (26, 0x3ffffe4),
    (27, 0x7ffffde),
    (27, 0x7ffffdf),
    (26, 0x3ffffe5),
    (24, 0xfffff1),
    (25, 0x1ffffed),
    (19, 0x7fff2),
    (21, 0x1fffe3),
    (26, 0x3ffffe6),
    (27, 0x7ffffe0),
    (27, 0x7ffffe1),
    (26, 0x3ffffe7),
    (27, 0x7ffffe2),
    (24, 0xfffff2),
    (21, 0x1fffe4),
    (21, 0x1fffe5),
    (26, 0x3ffffe8),
    (26, 0x3ffffe9),
    (28, 0xffffffd),
    (27, 0x7ffffe3),
    (27, 0x7ffffe4),
    (27, 0x7ffffe5),
    (20, 0xfffec),
    (24, 0xfffff3),
    (20, 0xfffed),
    (21, 0x1fffe6),
    (22, 0x3fffe9),
    (21, 0x1fffe7),
    (21, 0x1fffe8),
    (23, 0x7ffff3),
    (22, 0x3fffea),
    (22, 0x3fffeb),
    (25, 0x1ffffee),
    (25, 0x1ffffef),
    (24, 0xfffff4),
    (24, 0xfffff5),
    (26, 0x3ffffea),
    (23, 0x7ffff4),
    (26, 0x3ffffeb),
    (27, 0x7ffffe6),
    (26, 0x3ffffec),
    (26, 0x3ffffed),
    (27, 0x7ffffe7),
    (27, 0x7ffffe8),
    (27, 0x7ffffe9),
    (27, 0x7ffffea),
    (27, 0x7ffffeb),
    (28, 0xffffffe),
    (27, 0x7ffffec),
    (27, 0x7ffffed),
    (27, 0x7ffffee),
    (27, 0x7ffffef),
    (27, 0x7fffff0),
    (26, 0x3ffffee),
    (30, 0x3fffffff),
];

/// Canonical decoding tables: per code length, the first code, and where its
/// symbols start in `syms` (sorted by length, then code).
struct Canon {
    first: [u32; 31],
    count: [u32; 31],
    start: [u32; 31],
    syms: Vec<u16>,
}

fn canon() -> &'static Canon {
    static C: OnceLock<Canon> = OnceLock::new();
    C.get_or_init(|| {
        let mut order: Vec<u16> = (0..257).collect();
        order.sort_by_key(|&s| (HUFFMAN[usize::from(s)].0, HUFFMAN[usize::from(s)].1));
        let mut c = Canon {
            first: [0; 31],
            count: [0; 31],
            start: [0; 31],
            syms: order,
        };
        for (pos, &s) in c.syms.iter().enumerate() {
            let (len, code) = HUFFMAN[usize::from(s)];
            let l = usize::from(len);
            if c.count[l] == 0 {
                c.first[l] = code;
                c.start[l] = u32::try_from(pos).expect("257 symbols");
            }
            // Canonical: codes of one length are consecutive.
            debug_assert_eq!(code, c.first[l] + c.count[l]);
            c.count[l] += 1;
        }
        c
    })
}

fn huffman_decode(src: &[u8]) -> Result<Vec<u8>, Bad> {
    let c = canon();
    let mut out = Vec::with_capacity(src.len() * 8 / 5);
    let (mut code, mut len) = (0u32, 0usize);
    for &byte in src {
        for i in (0..8).rev() {
            code = code << 1 | u32::from(byte >> i & 1);
            len += 1;
            if len > 30 {
                return Err(Bad("Huffman code longer than 30 bits"));
            }
            let off = code.wrapping_sub(c.first[len]);
            if c.count[len] > 0 && off < c.count[len] {
                let sym = c.syms[usize::try_from(c.start[len] + off).unwrap_or(0)];
                if sym == 256 {
                    return Err(Bad("EOS in a Huffman string"));
                }
                out.push(u8::try_from(sym).unwrap_or(0));
                (code, len) = (0, 0);
            }
        }
    }
    // Padding: fewer than 8 bits, all ones (a prefix of EOS).
    if len > 7 || code != (1 << len) - 1 {
        return Err(Bad("bad Huffman padding"));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn huffman_encode(s: &[u8]) -> Vec<u8> {
        let (mut acc, mut n, mut out) = (0u64, 0u32, Vec::new());
        for &b in s {
            let (len, code) = HUFFMAN[usize::from(b)];
            acc = acc << len | u64::from(code);
            n += u32::from(len);
            while n >= 8 {
                n -= 8;
                out.push(u8::try_from(acc >> n & 0xff).unwrap());
            }
        }
        if n > 0 {
            out.push(u8::try_from((acc << (8 - n) | ((1 << (8 - n)) - 1)) & 0xff).unwrap());
        }
        out
    }

    #[test]
    fn huffman_round_trips_every_byte() {
        let all: Vec<u8> = (0..=255).collect();
        assert_eq!(huffman_decode(&huffman_encode(&all)).unwrap(), all);
        assert_eq!(huffman_decode(&[]).unwrap(), b"");
    }

    /// RFC 7541 C.4.1: "www.example.com" Huffman-encoded.
    #[test]
    fn huffman_matches_the_rfc_example() {
        let enc = [
            0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff,
        ];
        assert_eq!(huffman_decode(&enc).unwrap(), b"www.example.com");
    }

    /// RFC 7541 C.4: three requests sharing a dynamic table.
    #[test]
    fn rfc_request_sequence_with_huffman_and_dynamic_table() {
        let mut d = Decoder::default();
        let mut got = Vec::new();
        let blocks: [&[u8]; 3] = [
            &[
                0x82, 0x86, 0x84, 0x41, 0x8c, 0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab,
                0x90, 0xf4, 0xff,
            ],
            &[
                0x82, 0x86, 0x84, 0xbe, 0x58, 0x86, 0xa8, 0xeb, 0x10, 0x64, 0x9c, 0xbf,
            ],
            &[
                0x82, 0x87, 0x85, 0xbf, 0x40, 0x88, 0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xa9, 0x7d, 0x7f,
                0x89, 0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xb8, 0xe8, 0xb4, 0xbf,
            ],
        ];
        for b in blocks {
            d.decode(b, |n, v| {
                got.push(format!(
                    "{}={}",
                    String::from_utf8_lossy(n),
                    String::from_utf8_lossy(v)
                ))
            })
            .unwrap();
        }
        assert_eq!(got[3], ":authority=www.example.com");
        assert_eq!(got[7], ":authority=www.example.com", "dynamic index 62");
        assert_eq!(got[8], "cache-control=no-cache");
        assert_eq!(got[12], ":authority=www.example.com", "now at 63");
        assert_eq!(got[13], "custom-key=custom-value");
        assert_eq!(d.size, 164, "table size after C.4.3");
    }

    #[test]
    fn bad_input_is_an_error_not_a_panic() {
        let mut d = Decoder::default();
        assert!(d.decode(&[0x80], |_, _| {}).is_err(), "index 0");
        assert!(d.decode(&[0xff, 0xff], |_, _| {}).is_err(), "truncated");
        assert!(d.decode(&[0xbe], |_, _| {}).is_err(), "empty dynamic table");
        assert!(
            d.decode(&[0x3f, 0xe2, 0x1f], |_, _| {}).is_err(),
            "size above limit"
        );
    }

    #[test]
    fn size_update_after_a_field_is_an_error() {
        let mut d = Decoder::default();
        assert!(
            d.decode(&[0x20, 0x82], |_, _| {}).is_ok(),
            "update first is fine"
        );
        assert!(
            d.decode(&[0x82, 0x20], |_, _| {}).is_err(),
            "update after a field"
        );
    }

    #[test]
    fn huge_integers_are_an_error_not_an_overflow() {
        let mut d = Decoder::default();
        let block = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f];
        assert!(d.decode(&block, |_, _| {}).is_err());
    }
}
