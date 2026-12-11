//! Recycled large buffers. Uploads and downloads move megabytes per message;
//! allocating each one afresh left the allocator caching hundreds of MiB of
//! freed blocks after a 2 GiB transfer. Reuse keeps that to [`MAX_BYTES`],
//! and [`trim_if_idle`] releases even that once the server goes quiet.

use std::sync::{Mutex, PoisonError};

/// Smaller buffers are cheap to allocate and not worth pooling.
pub const MIN: usize = 64 << 10;
/// Most capacity the pool holds while idle.
pub const MAX_BYTES: usize = 32 << 20;

struct Pool {
    bufs: Vec<Vec<u8>>,
    bytes: usize,
    /// Touched since the last [`trim_if_idle`].
    used: bool,
}

static POOL: Mutex<Pool> = Mutex::new(Pool {
    bufs: Vec::new(),
    bytes: 0,
    used: false,
});

fn pool() -> std::sync::MutexGuard<'static, Pool> {
    POOL.lock().unwrap_or_else(PoisonError::into_inner)
}

/// An empty buffer with at least `cap` capacity, pooled if one fits.
pub fn take(cap: usize) -> Vec<u8> {
    if cap >= MIN {
        let mut p = pool();
        p.used = true;
        if let Some(i) = p.bufs.iter().position(|b| b.capacity() >= cap) {
            let v = p.bufs.swap_remove(i);
            p.bytes -= v.capacity();
            return v;
        }
    }
    Vec::with_capacity(cap)
}

/// Called periodically: empties the pool if nothing took from or gave to it
/// since the previous call, so a quiet server hands the memory back.
pub fn trim_if_idle() {
    let mut p = pool();
    if std::mem::take(&mut p.used) {
        return;
    }
    let bufs = std::mem::take(&mut p.bufs);
    p.bytes = 0;
    drop(p);
    drop(bufs); // freed outside the lock
}

/// Return a buffer for reuse; dropped if small or the pool is full.
pub fn give(mut v: Vec<u8>) {
    let cap = v.capacity();
    if cap < MIN {
        return;
    }
    let mut p = pool();
    p.used = true;
    if p.bytes + cap <= MAX_BYTES {
        v.clear();
        p.bytes += cap;
        p.bufs.push(v);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // One test touches the global pool, so they can't interleave.
    #[test]
    fn reuses_fitting_buffers_and_bounds_what_it_keeps() {
        let big = take(4 << 20);
        assert!(big.capacity() >= 4 << 20 && big.is_empty());
        let ptr = big.as_ptr();
        give(big);
        let again = take(1 << 20);
        assert_eq!(again.as_ptr(), ptr, "a fitting pooled buffer is reused");
        assert!(again.is_empty());
        give(again);

        give(Vec::with_capacity(MIN - 1)); // too small to keep
        for _ in 0..(MAX_BYTES / (4 << 20)) + 4 {
            give(Vec::with_capacity(4 << 20));
        }
        let p = POOL.lock().unwrap();
        assert!(p.bytes <= MAX_BYTES, "pool holds {} bytes", p.bytes);
        assert!(p.bufs.iter().all(|b| b.capacity() >= MIN));
        assert_eq!(p.bytes, p.bufs.iter().map(Vec::capacity).sum::<usize>());
        drop(p);

        trim_if_idle(); // gives above: busy, keep
        assert!(POOL.lock().unwrap().bytes > 0, "busy pool kept");
        trim_if_idle(); // a quiet period: release
        let p = POOL.lock().unwrap();
        assert_eq!((p.bytes, p.bufs.len()), (0, 0), "idle pool emptied");
    }
}
