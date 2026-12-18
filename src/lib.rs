//! bazbuck-local: a local, cache-only REAPI server for buck2 and Bazel.
//!
//! Speaks the REAPI RPCs buck2 and Bazel use against a cache-only
//! remote, backed by a disk store with an in-memory LRU index. See
//! `README.md` for wiring and the design trade-offs.
#![deny(missing_docs, rustdoc::broken_intra_doc_links)]

pub mod digest;
pub mod error;
pub mod h2;
mod hpack;
pub mod pb;
mod pool;
pub mod prune;
pub mod rpc;
pub mod store;

/// Parse a byte size: plain bytes or a binary-unit suffix (`K`, `M`, `G`, `T`).
///
/// ```
/// assert_eq!(bazbuck_local::parse_size("50G"), Some(50 << 30));
/// assert_eq!(bazbuck_local::parse_size("4096"), Some(4096));
/// assert_eq!(bazbuck_local::parse_size("5X"), None);
/// ```
pub fn parse_size(s: &str) -> Option<u64> {
    let s = s.trim();
    let (num, shift) = match s.as_bytes().last()? {
        b'K' | b'k' => (&s[..s.len() - 1], 10),
        b'M' | b'm' => (&s[..s.len() - 1], 20),
        b'G' | b'g' => (&s[..s.len() - 1], 30),
        b'T' | b't' => (&s[..s.len() - 1], 40),
        _ => (s, 0),
    };
    num.parse::<u64>().ok()?.checked_mul(1 << shift)
}
