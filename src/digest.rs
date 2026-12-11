//! SHA-256 digests and their one on-disk spelling.
//!
//! The store is content-addressed by filename, so spelling is identity: `AB..`
//! and `ab..` are one file on APFS/NTFS and two on ext4. Every door - REAPI
//! digests, resource names, filenames found by the startup scan - goes through
//! [`Key::parse_hex`], which normalises to raw bytes; [`Key::hex`] is the only
//! way back to a name.

use std::fmt;

use sha2::{Digest as _, Sha256};

/// Raw 32-byte SHA-256.
#[derive(Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Key(pub [u8; 32]);

/// sha256 of the empty string. REAPI clients assume it exists without upload.
pub const EMPTY: Key = Key([
    0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f, 0xb9, 0x24,
    0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b, 0x78, 0x52, 0xb8, 0x55,
]);

impl Key {
    /// Hash `bytes`.
    pub fn of(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }

    /// Parse 64 hex digits, either case. `None` for anything else.
    ///
    /// ```
    /// use bazbuck_local::digest::{Key, EMPTY};
    /// let h = "E3B0C44298FC1C149AFBF4C8996FB92427AE41E4649B934CA495991B7852B855";
    /// assert_eq!(Key::parse_hex(h), Some(EMPTY));
    /// assert_eq!(Key::parse_hex(&h[1..]), None);
    /// ```
    pub fn parse_hex(s: &str) -> Option<Self> {
        let s = s.as_bytes();
        if s.len() != 64 {
            return None;
        }
        let mut out = [0u8; 32];
        for (o, [hi, lo]) in out.iter_mut().zip(s.as_chunks::<2>().0) {
            *o = (nibble(*hi)? << 4) | nibble(*lo)?;
        }
        Some(Self(out))
    }

    /// Canonical lowercase hex - the store filename.
    pub fn hex(&self) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut s = String::with_capacity(64);
        for b in self.0 {
            s.push(char::from(HEX[usize::from(b >> 4)]));
            s.push(char::from(HEX[usize::from(b & 0xf)]));
        }
        s
    }
}

impl fmt::Debug for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.hex())
    }
}

impl fmt::Display for Key {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.hex())
    }
}

fn nibble(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// A CAS digest: content hash plus declared size.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct Dig {
    /// Content hash.
    pub key: Key,
    /// Size in bytes.
    pub size: u64,
}

impl Dig {
    /// Digest of `bytes`.
    pub fn of(bytes: &[u8]) -> Self {
        Self {
            key: Key::of(bytes),
            size: len64(bytes.len()),
        }
    }

    /// Whether this is the empty blob, which is never stored.
    pub fn is_empty(&self) -> bool {
        self.size == 0 && self.key == EMPTY
    }
}

impl fmt::Display for Dig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.key, self.size)
    }
}

/// `usize` -> `u64`: lossless on every target Rust supports (usize <= 64 bits).
pub fn len64(n: usize) -> u64 {
    u64::try_from(n).expect("usize fits u64")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_constant_is_sha256_of_nothing() {
        assert_eq!(Key::of(b""), EMPTY);
    }

    #[test]
    fn hex_round_trips_and_lowercases() {
        let k = Key::of(b"abc");
        assert_eq!(
            k.hex(),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(Key::parse_hex(&k.hex().to_ascii_uppercase()), Some(k));
    }

    #[test]
    fn rejects_non_hex_and_wrong_length() {
        let good = Key::of(b"abc").hex();
        assert!(Key::parse_hex(&good.replace('b', "z")).is_none());
        assert!(Key::parse_hex(&format!("{good}a")).is_none());
        assert!(Key::parse_hex("").is_none());
    }
}
