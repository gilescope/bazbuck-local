//! The REAPI surface buck2 and Bazel dial for a cache-only remote:
//! Capabilities, CAS (FindMissing / BatchUpdate / BatchRead), ByteStream
//! (Read / Write / QueryWriteStatus) and ActionCache. No Execution, no
//! GetTree - neither client calls them against a cache-only remote.
//!
//! Requests are decoded in place ([`crate::pb`]) and responses encoded
//! straight into the reply buffer: blob bytes are copied once, between the
//! store and the socket.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use crate::digest::{len64, Dig, Key};
use crate::h2::{self, msg_buf, Body, Msg, Reply, Status};
use crate::pb::{self, Val};
use crate::store::{read_full, Store};

/// Tunables shared by the services.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// Advertised `max_batch_total_size_bytes`: blobs above it go via ByteStream.
    pub max_batch: u64,
    /// ByteStream read chunk size.
    pub chunk: usize,
    /// Largest blob accepted; bigger uploads are refused, not stored.
    pub max_blob: u64,
    /// A hit this soon after its result's files were made recent, with
    /// nothing removed since, does not walk them again.
    pub touch_cooloff: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            max_batch: 4 << 20,
            chunk: 1 << 20,
            max_blob: 8 << 30,
            touch_cooloff: Duration::from_secs(60),
        }
    }
}

/// Request counters, for the periodic stats line.
#[derive(Default)]
pub struct RpcStats {
    /// `GetActionResult` hits.
    pub ac_hits: AtomicU64,
    /// `GetActionResult` misses.
    pub ac_misses: AtomicU64,
    /// AC entries refused (and dropped) because a referenced blob is gone.
    pub ac_unservable: AtomicU64,
    /// Blobs served (BatchRead + ByteStream Read).
    pub blobs_read: AtomicU64,
    /// Bytes served.
    pub bytes_read: AtomicU64,
    /// Bytes received (BatchUpdate + ByteStream Write).
    pub bytes_written: AtomicU64,
    /// Per-method calls, handler nanoseconds, and items (digests) carried.
    pub per_rpc: [RpcTimes; RPCS.len()],
    /// Requests in flight now, and the most ever seen at once.
    pub in_flight: AtomicU64,
    /// High-water mark of [`Self::in_flight`].
    pub max_in_flight: AtomicU64,
}

/// Method names, indexed by [`Rpc`].
pub const RPCS: [&str; 7] = [
    "GetActionResult",
    "UpdateActionResult",
    "FindMissingBlobs",
    "BatchReadBlobs",
    "BatchUpdateBlobs",
    "ByteStream.Read",
    "ByteStream.Write",
];

/// Index into [`RPCS`].
#[derive(Clone, Copy)]
#[allow(missing_docs)]
pub enum Rpc {
    GetAr,
    UpdateAr,
    FindMissing,
    BatchRead,
    BatchUpdate,
    Read,
    Write,
}

/// Counters for one method.
#[derive(Default)]
pub struct RpcTimes {
    /// Calls.
    pub calls: AtomicU64,
    /// Total handler time, ns (until the response is built, not streamed).
    pub nanos: AtomicU64,
    /// Digests carried (1 for single-digest calls).
    pub items: AtomicU64,
}

/// Drop guard recording one call's handler time.
pub struct Timed<'a> {
    stats: &'a RpcStats,
    rpc: Rpc,
    start: std::time::Instant,
}

impl RpcStats {
    /// Start timing a call.
    pub fn time(&self, rpc: Rpc) -> Timed<'_> {
        self.per_rpc[rpc as usize].calls.fetch_add(1, Relaxed);
        let now = self.in_flight.fetch_add(1, Relaxed) + 1;
        self.max_in_flight.fetch_max(now, Relaxed);
        Timed {
            stats: self,
            rpc,
            start: std::time::Instant::now(),
        }
    }

    /// One line per method that was called.
    pub fn report(&self) -> String {
        let mut out = format!("max in flight {}", self.max_in_flight.load(Relaxed));
        for (name, t) in RPCS.iter().zip(&self.per_rpc) {
            let calls = t.calls.load(Relaxed);
            if calls > 0 {
                let ns = t.nanos.load(Relaxed);
                out += &format!(
                    "\n  {name:20} calls {calls:7} items {:8} total {:8.1} ms  mean {:7.1} us",
                    t.items.load(Relaxed),
                    ns as f64 / 1e6, // display only
                    ns as f64 / 1e3 / calls as f64,
                );
            }
        }
        out
    }
}

impl Timed<'_> {
    /// Count `n` digests carried by this call.
    pub fn items(&self, n: usize) {
        self.stats.per_rpc[self.rpc as usize]
            .items
            .fetch_add(len64(n), Relaxed);
    }
}

impl Drop for Timed<'_> {
    fn drop(&mut self) {
        let ns = u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.stats.per_rpc[self.rpc as usize]
            .nanos
            .fetch_add(ns, Relaxed);
        self.stats.in_flight.fetch_sub(1, Relaxed);
    }
}

/// `[instance/]blobs/{hash}/{size}` or `[instance/]uploads/{uuid}/blobs/{hash}/{size}[/...]`.
fn parse_resource(name: &[u8]) -> Result<Dig, Status> {
    let name = std::str::from_utf8(name)
        .map_err(|_| Status::invalid_argument("resource name is not UTF-8"))?;
    let segs: Vec<&str> = name.split('/').collect();
    if segs.contains(&"compressed-blobs") {
        return Err(Status::unimplemented(format!(
            "compressed-blobs not supported ({name:?}); capabilities advertise identity only"
        )));
    }
    let i = segs.iter().position(|s| *s == "blobs").ok_or_else(|| {
        Status::invalid_argument(format!("no 'blobs' segment in resource name {name:?}"))
    })?;
    let bad =
        || Status::invalid_argument(format!("resource name {name:?} lacks blobs/<hash>/<size>"));
    let hash = segs.get(i + 1).ok_or_else(bad)?;
    let size: i64 = segs
        .get(i + 2)
        .and_then(|s| s.parse().ok())
        .ok_or_else(bad)?;
    let key = Key::parse_hex(hash).ok_or_else(|| {
        Status::invalid_argument(format!("expected a 64-hex sha256 digest, got {hash:?}"))
    })?;
    let size = u64::try_from(size)
        .map_err(|_| Status::invalid_argument(format!("negative size in {name:?}")))?;
    Ok(Dig { key, size })
}

/// int64 fields arrive as varints; a negative one is >= 2^63.
fn int64(v: u64) -> Option<u64> {
    i64::try_from(v).ok().and_then(|v| u64::try_from(v).ok())
}

/// Work at or below this many bytes runs inline on the async thread.
///
/// A page-cached read or hash of a few KiB costs microseconds; a hop to the
/// blocking pool cost ~1 ms per call under buck2's load (measured: 1600
/// GetActionResult at 1.0-1.6 ms mean). buck2 materializes about one request
/// at a time, so that latency was the warm-build wall time.
const INLINE: u64 = 64 << 10;

/// Run `f` inline when it touches at most [`INLINE`] bytes, else on the
/// blocking pool.
async fn sized<T: Send + 'static>(
    bytes: u64,
    f: impl FnOnce() -> Result<T, Status> + Send + 'static,
) -> Result<T, Status> {
    if bytes <= INLINE {
        f()
    } else {
        tokio::task::spawn_blocking(f)
            .await
            .map_err(|e| Status::internal(format!("blocking task failed: {e}")))?
    }
}

/// A method we route.
#[derive(Clone, Copy, Debug)]
#[allow(missing_docs)]
pub enum Method {
    Caps,
    FindMissing,
    BatchUpdate,
    BatchRead,
    GetTree,
    GetAr,
    UpdateAr,
    Read,
    Write,
    QueryWrite,
}

type Memo = Mutex<HashMap<Key, Closure>>;

/// The blobs a stored result names, and when they were last made recent.
#[derive(Clone)]
struct Closure {
    digs: Arc<[Dig]>,
    touched: Instant,
    /// [`Store::removals`] before they were.
    removals: u64,
}

impl Closure {
    /// Touch `digs`; `None` if one is missing.
    fn touch(store: &Store, digs: Arc<[Dig]>) -> Option<Self> {
        let removals = store.removals();
        store.touch_all(&digs).then(|| Self {
            digs,
            touched: Instant::now(),
            removals,
        })
    }

    /// Touched within `cooloff` and nothing removed since: every blob is
    /// present, and recent enough that no eviction reaches it first.
    fn fresh(&self, store: &Store, cooloff: Duration) -> bool {
        self.removals == store.removals() && self.touched.elapsed() < cooloff
    }
}

enum Lookup {
    Hit(Vec<u8>),
    Miss,
    /// Unservable; the entry was dropped. Carries the reason.
    Dropped(&'static str),
}

/// Every service, over one store.
pub struct Cache {
    store: Arc<Store>,
    stats: Arc<RpcStats>,
    cfg: Config,
    /// Encoded ServerCapabilities: constant, so built once.
    caps: Vec<u8>,
    /// action key -> blob closure, computed once per stored result.
    closures: Arc<Memo>,
}

const CAS: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/";
const AC: &str = "/build.bazel.remote.execution.v2.ActionCache/";
const BS: &str = "/google.bytestream.ByteStream/";

impl h2::Service for Cache {
    type Method = Method;

    fn route(&self, path: &[u8]) -> Option<(Method, bool)> {
        let p = std::str::from_utf8(path).ok()?;
        let m = if p == "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities" {
            Method::Caps
        } else if let Some(m) = p.strip_prefix(CAS) {
            match m {
                "FindMissingBlobs" => Method::FindMissing,
                "BatchUpdateBlobs" => Method::BatchUpdate,
                "BatchReadBlobs" => Method::BatchRead,
                "GetTree" => Method::GetTree,
                _ => return None,
            }
        } else if let Some(m) = p.strip_prefix(AC) {
            match m {
                "GetActionResult" => Method::GetAr,
                "UpdateActionResult" => Method::UpdateAr,
                _ => return None,
            }
        } else {
            match p.strip_prefix(BS)? {
                "Read" => Method::Read,
                "Write" => Method::Write,
                "QueryWriteStatus" => Method::QueryWrite,
                _ => return None,
            }
        };
        Some((m, matches!(m, Method::Write)))
    }

    fn max_message(&self) -> usize {
        // A full batch plus protobuf framing must decode; 1 MiB of slack covers
        // per-entry digest/status overhead for any sane entry count.
        usize::try_from(self.cfg.max_batch)
            .unwrap_or(usize::MAX)
            .saturating_add(1 << 20)
    }

    async fn call(self: Arc<Self>, m: Method, mut body: Body, mut reply: Reply) {
        if let Method::Write = m {
            let r = self.write(&mut body).await;
            return reply.finish(r.map(Some));
        }
        let req = match body.message().await {
            Ok(Some(msg)) => msg,
            Ok(None) => return reply.finish(Err(Status::invalid_argument("no request message"))),
            Err(s) => return reply.finish(Err(s)),
        };
        let r = match m {
            Method::Caps => Ok(Some(self.caps.clone())),
            Method::FindMissing => self.find_missing(&req).map(Some),
            Method::BatchUpdate => self.batch_update(req).await.map(Some),
            Method::BatchRead => self.batch_read(req).await.map(Some),
            Method::GetTree => Err(Status::unimplemented("GetTree: not served (cache-only)")),
            Method::GetAr => self.get_action_result(&req).await.map(Some),
            Method::UpdateAr => self.update_action_result(&req).await.map(Some),
            Method::Read => self.read(&req, &mut reply).await.map(|()| None),
            Method::QueryWrite => self.query_write_status(&req).map(Some),
            Method::Write => unreachable!("handled above"),
        };
        reply.finish(r);
    }
}

fn encode_caps(cfg: &Config) -> Vec<u8> {
    const SHA256: u64 = 1; // DigestFunction.Value
    const ALLOWED: u64 = 2; // SymlinkAbsolutePathStrategy.Value
    let mut cache = Vec::new();
    pb::put_bytes(&mut cache, 1, &[1]); // digest_functions: packed [SHA256]
    pb::put_bytes(&mut cache, 2, &[0x08, 0x01]); // action_cache_update_capabilities.update_enabled
    pb::put_uint(&mut cache, 4, cfg.max_batch);
    pb::put_uint(&mut cache, 5, ALLOWED);
    let mut exec = Vec::new();
    pb::put_uint(&mut exec, 1, SHA256);
    pb::put_bytes(&mut exec, 5, &[1]); // digest_functions: packed [SHA256]
    let mut out = msg_buf(64);
    pb::put_bytes(&mut out, 1, &cache);
    pb::put_bytes(&mut out, 2, &exec);
    pb::put_bytes(&mut out, 4, &[0x08, 2]); // low_api_version 2.0
    pb::put_bytes(&mut out, 5, &[0x08, 2, 0x10, 3]); // high_api_version 2.3
    out
}

fn malformed(what: &str) -> impl Fn(pb::Malformed) -> Status + '_ {
    move |_| Status::invalid_argument(format!("malformed {what}: not valid protobuf"))
}

impl Cache {
    /// The services over `store`.
    pub fn new(store: Arc<Store>, stats: Arc<RpcStats>, cfg: Config) -> Self {
        Self {
            store,
            stats,
            caps: encode_caps(&cfg),
            cfg,
            closures: Arc::default(),
        }
    }

    fn find_missing(&self, req: &[u8]) -> Result<Vec<u8>, Status> {
        let t = self.stats.time(Rpc::FindMissing);
        let mut out = msg_buf(256);
        let mut n = 0;
        for f in pb::fields(req) {
            if let (2, Val::Len(d)) = f.map_err(malformed("FindMissingBlobsRequest"))? {
                n += 1;
                if !self.store.has(&pb::digest(d)?) {
                    pb::put_bytes(&mut out, 2, d); // echo the client's own digest
                }
            }
        }
        t.items(n);
        Ok(out)
    }

    async fn batch_update(&self, req: Msg) -> Result<Vec<u8>, Status> {
        let t = self.stats.time(Rpc::BatchUpdate);
        let (store, stats) = (self.store.clone(), self.stats.clone());
        // One blocking hop for the whole batch: a hop per blob made tokio's
        // blocking-pool mutex the hottest lock in the profile.
        let (out, n) = sized(len64(req.len()), move || {
            let mut out = msg_buf(128);
            let mut n = 0;
            for f in pb::fields(&req) {
                let (2, Val::Len(entry)) = f.map_err(malformed("BatchUpdateBlobsRequest"))? else {
                    continue;
                };
                n += 1;
                let (mut digest, mut data, mut compressor) = (None, &b""[..], 0);
                for g in pb::fields(entry) {
                    match g.map_err(malformed("BatchUpdateBlobsRequest.Request"))? {
                        (1, Val::Len(d)) => digest = Some(d),
                        (2, Val::Len(b)) => data = b,
                        (3, Val::Varint(c)) => compressor = c,
                        _ => {}
                    }
                }
                let status = match digest.map(pb::digest) {
                    None => Some(Status::invalid_argument("request has no digest")),
                    Some(Err(s)) => Some(s),
                    Some(Ok(_)) if compressor != 0 => Some(Status::invalid_argument(
                        "compressed upload: capabilities advertise identity only",
                    )),
                    Some(Ok(d)) => {
                        stats.bytes_written.fetch_add(len64(data.len()), Relaxed);
                        store
                            .put(&d, data)
                            .err()
                            .map(|e| Status::invalid_argument(e.to_string()))
                    }
                };
                let status = pb::encode_status(status.as_ref());
                let digest = digest.unwrap_or_default();
                let len = pb::len_field_size(1, digest.len()) + pb::len_field_size(2, status.len());
                pb::put_len(&mut out, 1, len);
                pb::put_bytes(&mut out, 1, digest);
                pb::put_bytes(&mut out, 2, &status);
            }
            Ok((out, n))
        })
        .await?;
        t.items(n);
        Ok(out)
    }

    async fn batch_read(&self, req: Msg) -> Result<Vec<u8>, Status> {
        let t = self.stats.time(Rpc::BatchRead);
        let mut total = 0u64;
        let mut n = 0;
        for f in pb::fields(&req) {
            if let (2, Val::Len(d)) = f.map_err(malformed("BatchReadBlobsRequest"))? {
                n += 1;
                total = total.saturating_add(pb::digest(d).map_or(0, |d| d.size));
            }
        }
        t.items(n);
        if total > self.cfg.max_batch {
            return Err(Status::invalid_argument(format!(
                "BatchReadBlobs asks for {total} bytes; max_batch_total_size_bytes is {} - \
                 read larger sets via ByteStream",
                self.cfg.max_batch
            )));
        }
        let (store, stats) = (self.store.clone(), self.stats.clone());
        sized(total, move || {
            let cap = usize::try_from(total).unwrap_or(0) + n * 100;
            let mut out = msg_buf(cap);
            for f in pb::fields(&req) {
                let (2, Val::Len(d)) = f.map_err(malformed("BatchReadBlobsRequest"))? else {
                    continue;
                };
                let status = match pb::digest(d) {
                    Err(s) => s,
                    Ok(dg) => {
                        // Optimistic: lay out a success entry and read the
                        // blob straight into it; undo on a miss.
                        let at = out.len();
                        let size = usize::try_from(dg.size).unwrap_or(usize::MAX);
                        let len = pb::len_field_size(1, d.len())
                            + pb::len_field_size(2, size)
                            + pb::len_field_size(3, 0);
                        pb::put_len(&mut out, 1, len);
                        pb::put_bytes(&mut out, 1, d);
                        pb::put_len(&mut out, 2, size);
                        match store.get_into(&dg, &mut out) {
                            Ok(true) => {
                                pb::put_len(&mut out, 3, 0); // OK status
                                stats.blobs_read.fetch_add(1, Relaxed);
                                stats.bytes_read.fetch_add(dg.size, Relaxed);
                                continue;
                            }
                            Ok(false) => {
                                out.truncate(at);
                                Status::not_found(format!("blob {dg} not found"))
                            }
                            Err(e) => {
                                out.truncate(at);
                                Status::internal(e.to_string())
                            }
                        }
                    }
                };
                let status = pb::encode_status(Some(&status));
                let len = pb::len_field_size(1, d.len()) + pb::len_field_size(3, status.len());
                pb::put_len(&mut out, 1, len);
                pb::put_bytes(&mut out, 1, d);
                pb::put_bytes(&mut out, 3, &status);
            }
            Ok(out)
        })
        .await
    }

    async fn read(&self, req: &[u8], reply: &mut Reply) -> Result<(), Status> {
        let _t = self.stats.time(Rpc::Read);
        let (mut name, mut off, mut limit) = (&b""[..], 0u64, 0u64);
        for f in pb::fields(req) {
            match f.map_err(malformed("ReadRequest"))? {
                (1, Val::Len(n)) => name = n,
                (2, Val::Varint(o)) => {
                    off = int64(o).ok_or_else(|| Status::out_of_range("negative read_offset"))?
                }
                (3, Val::Varint(l)) => {
                    limit =
                        int64(l).ok_or_else(|| Status::invalid_argument("negative read_limit"))?
                }
                _ => {}
            }
        }
        let d = parse_resource(name)?;
        if off > d.size {
            return Err(Status::out_of_range(format!(
                "read_offset {off} outside blob {d}"
            )));
        }
        let mut remaining = match limit {
            0 => d.size - off,
            l => l.min(d.size - off),
        };
        if d.is_empty() {
            return Ok(());
        }
        let store = self.store.clone();
        let mut blob = sized(0, move || Ok(store.open_blob(&d, off)?))
            .await?
            .ok_or_else(|| Status::not_found(format!("blob {d} not found")))?;
        self.stats.blobs_read.fetch_add(1, Relaxed);
        self.stats.bytes_read.fetch_add(remaining, Relaxed);
        while remaining > 0 {
            let want = usize::try_from(remaining)
                .unwrap_or(usize::MAX)
                .min(self.cfg.chunk);
            let (b, msg) = sized(len64(want), move || {
                let mut msg = msg_buf(want + 8);
                pb::put_len(&mut msg, 10, want); // ReadResponse.data
                let at = msg.len();
                msg.resize(at + want, 0);
                let got = read_full(&mut blob, &mut msg[at..])
                    .map_err(|e| Status::internal(e.to_string()))?;
                if got != want {
                    return Err(Status::internal(format!(
                        "blob {d} truncated on disk: wanted {want} more bytes, got {got}"
                    )));
                }
                Ok((blob, msg))
            })
            .await?;
            blob = b;
            reply.send(msg).await?;
            remaining -= len64(want);
        }
        Ok(())
    }

    async fn write(&self, body: &mut Body) -> Result<Vec<u8>, Status> {
        let _t = self.stats.time(Rpc::Write);
        let first = body
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty ByteStream.Write"))?;
        let name = pb::find_len(&first, 1, "WriteRequest")?.unwrap_or_default();
        let d = parse_resource(name)?;
        if d.size > self.cfg.max_blob {
            return Err(Status::resource_exhausted(format!(
                "blob {d} exceeds --max-blob {} bytes",
                self.cfg.max_blob
            )));
        }
        // Already have it: drain without touching disk or hashing.
        let mut sink = if self.store.has(&d) {
            None
        } else {
            let store = self.store.clone();
            Some(sized(INLINE + 1, move || Ok(store.upload(d)?)).await?)
        };
        let mut committed = 0u64;
        let mut msg = Some(first);
        while let Some(m) = msg.take() {
            let n = len64(m.len());
            let stats = self.stats.clone();
            let (s, c, finish) = sized(n, move || {
                let (mut off, mut finish, mut data) = (0u64, false, &b""[..]);
                for f in pb::fields(&m) {
                    match f.map_err(malformed("WriteRequest"))? {
                        (2, Val::Varint(o)) => off = int64(o).unwrap_or(u64::MAX),
                        (3, Val::Varint(f)) => finish = f != 0,
                        (10, Val::Len(b)) => data = b,
                        _ => {}
                    }
                }
                if off != committed {
                    return Err(Status::invalid_argument(format!(
                        "write_offset {off} for {d}, expected {committed} (contiguous writes only)"
                    )));
                }
                let n = len64(data.len());
                if committed + n > d.size {
                    return Err(Status::invalid_argument(format!(
                        "upload overruns {d}: {committed} + {n} bytes"
                    )));
                }
                stats.bytes_written.fetch_add(n, Relaxed);
                if let Some(u) = sink.as_mut() {
                    u.write(data).map_err(|e| Status::internal(e.to_string()))?;
                }
                Ok((sink, committed + n, finish))
            })
            .await?;
            (sink, committed) = (s, c);
            if finish {
                break;
            }
            msg = body.message().await?;
            if msg.is_none() {
                return Err(Status::invalid_argument(format!(
                    "stream for {d} ended at {committed} bytes without finish_write"
                )));
            }
        }
        if committed != d.size {
            return Err(Status::invalid_argument(format!(
                "upload of {d} finished at {committed} bytes"
            )));
        }
        if let Some(u) = sink {
            sized(INLINE + 1, move || {
                u.finish()
                    .map_err(|e| Status::invalid_argument(e.to_string()))
            })
            .await?;
        }
        let mut out = msg_buf(16);
        pb::put_uint(&mut out, 1, committed); // committed_size
        Ok(out)
    }

    fn query_write_status(&self, req: &[u8]) -> Result<Vec<u8>, Status> {
        // Uploads are not resumable: either complete, or start again from 0.
        let name = pb::find_len(req, 1, "QueryWriteStatusRequest")?.unwrap_or_default();
        let d = parse_resource(name)?;
        let mut out = msg_buf(16);
        if self.store.has(&d) {
            pb::put_uint(&mut out, 1, d.size);
            pb::put_uint(&mut out, 2, 1);
        }
        Ok(out)
    }

    fn memo(m: &Memo) -> std::sync::MutexGuard<'_, HashMap<Key, Closure>> {
        m.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// AC lookup: read, validate and touch the closure, unless that was
    /// done within `cooloff` (see [`Closure::fresh`]).
    fn lookup(store: &Store, memo: &Memo, key: Key, cooloff: Duration) -> Lookup {
        let drop_entry = |why| {
            Self::memo(memo).remove(&key);
            store.ac_drop(&key);
            Lookup::Dropped(why)
        };
        let bytes = match store.ac_get(&key) {
            Ok(Some(b)) => b,
            Ok(None) => return Lookup::Miss,
            Err(_) => return drop_entry("ActionResult unreadable"),
        };
        let cached = Self::memo(memo).get(&key).cloned();
        if cached.as_ref().is_some_and(|c| c.fresh(store, cooloff)) {
            return Lookup::Hit(bytes);
        }
        let digs = match cached {
            Some(c) => c.digs,
            None => match Self::closure(store, &bytes) {
                Ok(Some(c)) => c.into(),
                Ok(None) => return drop_entry("an output Tree blob is missing"),
                Err(_) => return drop_entry("ActionResult does not decode"),
            },
        };
        // Touch the closure: buck2 may download it much later (deferred
        // materialization), so it must look freshly used to the evictor.
        let Some(closure) = Closure::touch(store, digs) else {
            return drop_entry("a referenced blob was evicted");
        };
        Self::memo(memo).insert(key, closure);
        Lookup::Hit(bytes)
    }

    /// Every CAS blob buck2 may fetch to materialize an ActionResult: output
    /// files, stdout/stderr, each output directory's Tree and the files inside
    /// it. `Ok(None)` if a Tree blob is missing or corrupt.
    fn closure(store: &Store, ar: &[u8]) -> Result<Option<Vec<Dig>>, Status> {
        let mut out = Vec::new();
        for f in pb::fields(ar) {
            match f.map_err(malformed("ActionResult"))? {
                // OutputFile.digest
                (2, Val::Len(of)) => {
                    if let Some(d) = pb::find_len(of, 2, "OutputFile")? {
                        out.push(pb::digest(d)?);
                    }
                }
                // stdout_digest, stderr_digest
                (6 | 8, Val::Len(d)) => out.push(pb::digest(d)?),
                // OutputDirectory.tree_digest
                (3, Val::Len(od)) => {
                    let Some(td) = pb::find_len(od, 3, "OutputDirectory")? else {
                        continue;
                    };
                    let td = pb::digest(td)?;
                    out.push(td);
                    let tree = store
                        .get(&td)
                        .map_err(|e| Status::internal(e.to_string()))?;
                    let Some(Ok(files)) = tree.map(|t| tree_files(&t)) else {
                        return Ok(None);
                    };
                    out.extend(files);
                }
                _ => {}
            }
        }
        Ok(Some(out))
    }

    async fn get_action_result(&self, req: &[u8]) -> Result<Vec<u8>, Status> {
        let _t = self.stats.time(Rpc::GetAr);
        let d = pb::find_len(req, 2, "GetActionResultRequest")?
            .ok_or_else(|| Status::invalid_argument("missing action_digest"))?;
        let key = pb::digest(d)?.key;
        let (store, memo) = (self.store.clone(), self.closures.clone());
        let cooloff = self.cfg.touch_cooloff;
        // AC entries and output Trees are small: inline (see INLINE).
        match sized(0, move || Ok(Self::lookup(&store, &memo, key, cooloff))).await? {
            Lookup::Hit(bytes) => {
                self.stats.ac_hits.fetch_add(1, Relaxed);
                let mut out = msg_buf(bytes.len());
                out.extend_from_slice(&bytes);
                Ok(out)
            }
            Lookup::Miss => {
                self.stats.ac_misses.fetch_add(1, Relaxed);
                Err(Status::not_found("action not cached"))
            }
            Lookup::Dropped(why) => {
                self.stats.ac_unservable.fetch_add(1, Relaxed);
                Err(Status::not_found(format!(
                    "cached result dropped: {why}; the action will re-run"
                )))
            }
        }
    }

    async fn update_action_result(&self, req: &[u8]) -> Result<Vec<u8>, Status> {
        let _t = self.stats.time(Rpc::UpdateAr);
        let (mut digest, mut result) = (None, None);
        for f in pb::fields(req) {
            match f.map_err(malformed("UpdateActionResultRequest"))? {
                (2, Val::Len(d)) => digest = Some(d),
                (3, Val::Len(r)) => result = Some(r),
                _ => {}
            }
        }
        let digest = digest.ok_or_else(|| Status::invalid_argument("missing action_digest"))?;
        let key = pb::digest(digest)?.key;
        let result = result
            .ok_or_else(|| Status::invalid_argument("UpdateActionResult without action_result"))?;
        // Stored as sent: no decode/re-encode. Validated on lookup.
        let bytes = result.to_vec();
        let (store, memo) = (self.store.clone(), self.closures.clone());
        sized(len64(bytes.len()), move || {
            // buck2 uploads only what FindMissingBlobs reports missing, and
            // `has` does not bump: an output identical to an older build's is
            // only as recent as that build. Make the closure as recent as this
            // result, or eviction takes it first and the result is dropped.
            let closure = match Self::closure(&store, &bytes) {
                Ok(Some(digs)) => Closure::touch(&store, digs.into()),
                _ => None,
            };
            store.ac_put(&key, &bytes)?;
            match closure {
                Some(c) => Self::memo(&memo).insert(key, c),
                None => Self::memo(&memo).remove(&key),
            };
            Ok(())
        })
        .await?;
        let mut out = msg_buf(result.len());
        out.extend_from_slice(result);
        Ok(out)
    }
}

/// Digests of every file in a Tree (root and children Directories).
fn tree_files(tree: &[u8]) -> Result<Vec<Dig>, Status> {
    let mut out = Vec::new();
    for f in pb::fields(tree) {
        if let (1 | 2, Val::Len(dir)) = f.map_err(malformed("Tree"))? {
            for g in pb::fields(dir) {
                if let (1, Val::Len(node)) = g.map_err(malformed("Directory"))? {
                    if let Some(d) = pb::find_len(node, 2, "FileNode")? {
                        out.push(pb::digest(d)?);
                    }
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bazel_remote_apis::build::bazel::remote::execution::v2 as re;
    use bazel_remote_apis::build::bazel::semver::SemVer;
    use prost::Message;

    /// Hand-encoded capabilities must decode to exactly what we mean.
    #[test]
    fn capabilities_decode_as_intended() {
        let caps = re::ServerCapabilities::decode(&encode_caps(&Config::default())[5..]).unwrap();
        let sha256 = re::digest_function::Value::Sha256 as i32;
        let expected = re::ServerCapabilities {
            cache_capabilities: Some(re::CacheCapabilities {
                digest_functions: vec![sha256],
                action_cache_update_capabilities: Some(re::ActionCacheUpdateCapabilities {
                    update_enabled: true,
                }),
                max_batch_total_size_bytes: 4 << 20,
                symlink_absolute_path_strategy: re::symlink_absolute_path_strategy::Value::Allowed
                    as i32,
                ..Default::default()
            }),
            execution_capabilities: Some(re::ExecutionCapabilities {
                digest_function: sha256,
                digest_functions: vec![sha256],
                exec_enabled: false,
                ..Default::default()
            }),
            low_api_version: Some(SemVer {
                major: 2,
                ..Default::default()
            }),
            high_api_version: Some(SemVer {
                major: 2,
                minor: 3,
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(caps, expected);
    }

    #[test]
    fn tree_files_finds_root_and_child_files() {
        let f = |b: &[u8]| re::FileNode {
            name: "f".into(),
            digest: Some(re::Digest {
                hash: Dig::of(b).key.hex(),
                size_bytes: 1,
            }),
            ..Default::default()
        };
        let tree = re::Tree {
            root: Some(re::Directory {
                files: vec![f(b"a")],
                ..Default::default()
            }),
            children: vec![re::Directory {
                files: vec![f(b"b"), f(b"c")],
                ..Default::default()
            }],
        };
        let got: Vec<Key> = tree_files(&tree.encode_to_vec())
            .unwrap()
            .iter()
            .map(|d| d.key)
            .collect();
        assert_eq!(
            got,
            [Dig::of(b"a").key, Dig::of(b"b").key, Dig::of(b"c").key]
        );
    }
}
