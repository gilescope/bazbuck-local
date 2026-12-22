//! Disk store: CAS blobs + ActionCache entries, with an in-memory LRU index.
//!
//! Two homes for an entry, chosen by size:
//!
//! - **Small (<= `small`, default 256 KiB): append-only segments**, `seg/<id>`.
//!   One `write(2)` per batch of uploads instead of create + write + rename +
//!   close per blob (measured: ~150 us of kernel time per 4 KiB upload as a
//!   file on APFS). Reads are `pread` on a held descriptor: no `open`.
//! - **Large: one file each**, `cas/<hh>/<hex>`, `ac/<hh>/<hex>`, written
//!   tmp -> rename.
//!
//! Small writes are **write-behind**: verified, indexed as `Pending` (served from
//! RAM), acknowledged, and appended by the writer thread. A crash loses only
//! acknowledged-but-unwritten blobs; the AC hit check already turns a missing
//! blob into a miss, so the cost is a rebuild, never a wrong answer. Pending
//! bytes are capped (`pending_max`); past it, uploads wait for the writer.
//!
//! Invariants:
//! - **The index is the truth for presence.** `has`/`touch_all` never touch disk.
//! - **Every rename into and out of `cas/`/`ac/` happens under the shard lock**,
//!   so an evictor's delete cannot remove a concurrent re-upload's fresh file.
//! - **LRU by logical tick** (unique, so eviction order is deterministic).
//!   Files are evicted one by one. Segments are evicted whole, oldest first;
//!   entries touched since the segment was sealed are rescued (re-queued) up
//!   to half the segment, so every eviction frees at least half a segment.
//! - **Visibility is crash-safe, not durable.** No fsync. Each segment record
//!   carries a checksum; the newest segments are verified at startup and a
//!   torn tail is truncated.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use sha2::{Digest as _, Sha256};

use crate::bail;
use crate::digest::{len64, Dig, Key};
use crate::error::{Context, Result};

/// Which namespace an entry lives in.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub enum Kind {
    /// Content-addressed blob.
    Cas,
    /// ActionResult keyed by action digest; overwritable.
    Ac,
}

impl Kind {
    fn dir(self) -> &'static str {
        match self {
            Kind::Cas => "cas",
            Kind::Ac => "ac",
        }
    }

    fn byte(self) -> u8 {
        match self {
            Kind::Cas => 0,
            Kind::Ac => 1,
        }
    }
}

#[derive(Clone)]
enum Loc {
    /// Acknowledged, queued for the writer; the bytes live here until then.
    Pending(Arc<[u8]>),
    /// Payload at `off` in segment `seg`.
    Seg { seg: u32, off: u64 },
    /// Its own file under `cas/` or `ac/`.
    File,
}

#[derive(Clone)]
struct Entry {
    size: u64,
    tick: u64,
    loc: Loc,
}

#[derive(Default)]
struct Shard {
    cas: HashMap<Key, Entry>,
    ac: HashMap<Key, Entry>,
}

impl Shard {
    fn map(&mut self, kind: Kind) -> &mut HashMap<Key, Entry> {
        match kind {
            Kind::Cas => &mut self.cas,
            Kind::Ac => &mut self.ac,
        }
    }
}

struct SegInfo {
    file: Arc<fs::File>,
    bytes: u64,
    /// First tick issued after the segment stopped taking writes; `u64::MAX`
    /// while active. An entry with `tick >= sealed_at` was used since.
    sealed_at: u64,
}

/// Counters for the periodic stats line.
#[derive(Default)]
pub struct Stats {
    /// Entries evicted.
    pub evicted: AtomicU64,
    /// Bytes evicted.
    pub evicted_bytes: AtomicU64,
    /// Entries rescued (rewritten) while evicting their segment.
    pub rescued: AtomicU64,
    /// Indexed entries whose bytes were missing or the wrong size on read.
    pub vanished: AtomicU64,
    /// Blobs made recent by [`Store::touch_all`].
    pub touched: AtomicU64,
    /// Entries removed other than by eviction of the least recent (vanished,
    /// abandoned, recent past a segment's rescue budget), counted before they
    /// are: see [`Store::removals`].
    pub removals: AtomicU64,
}

/// Tunables; `Opts::new(max)` gives the production defaults.
#[derive(Clone, Copy, Debug)]
pub struct Opts {
    /// Evict above this many bytes (disk + pending).
    pub max: u64,
    /// Blobs at or below this size go to segments.
    pub small: u64,
    /// Rotate the active segment past this size.
    pub seg_max: u64,
    /// Uploads wait while this many bytes are queued for the writer.
    pub pending_max: u64,
}

impl Opts {
    /// Defaults for a store capped at `max` bytes.
    pub fn new(max: u64) -> Self {
        Self {
            max,
            small: 256 << 10,
            seg_max: 64 << 20,
            pending_max: 256 << 20,
        }
    }
}

struct Job {
    kind: Kind,
    key: Key,
    data: Arc<[u8]>,
}

/// A blob opened for streaming.
pub enum Blob {
    /// Bytes already in memory (pending or segment-resident).
    Mem(io::Cursor<Vec<u8>>),
    /// A large blob's own file, positioned at the requested offset.
    File(fs::File),
}

impl Read for Blob {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self {
            Blob::Mem(c) => c.read(buf),
            Blob::File(f) => f.read(buf),
        }
    }
}

/// The store. Cheap to share: wrap in an `Arc`.
pub struct Store {
    root: PathBuf,
    opts: Opts,
    shards: Box<[Mutex<Shard>]>,
    segs: Mutex<BTreeMap<u32, SegInfo>>,
    clock: AtomicU64,
    /// Bytes of every entry given a tick: an upper bound on what is more
    /// recent than an entry, from its tick on. See [`Store::recent_since`].
    recent_bytes: AtomicU64,
    /// Bytes on disk (segments incl. dead records, plus files) plus pending.
    used: AtomicU64,
    low: u64,
    tmp_seq: AtomicU64,
    pending: Mutex<u64>,
    drained: Condvar,
    tx: Mutex<Option<mpsc::Sender<Job>>>,
    writer: Mutex<Option<std::thread::JoinHandle<()>>>,
    evict_wake: tokio::sync::Notify,
    /// One eviction pass at a time: a pass and a prune would both take a
    /// segment.
    evicting: Mutex<()>,
    /// Locked while open: see [`LOCK`].
    _owner: fs::File,
    /// Counters.
    pub stats: Stats,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every mutation under these locks is a single insert/remove/assign, so a
    // panic mid-section leaves them consistent: poisoning carries no signal.
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Segment record header: magic, kind, key, payload length, payload check.
const MAGIC: [u8; 4] = *b"BRS1";
const HDR: u64 = 4 + 1 + 32 + 4 + 8;
/// Segments verified record-by-record at startup: the ones that may hold
/// unflushed (torn) data after a crash.
const VERIFY_NEWEST: usize = 2;

fn check(data: &[u8]) -> [u8; 8] {
    let h = Sha256::digest(data);
    let mut c = [0u8; 8];
    c.copy_from_slice(&h[..8]);
    c
}

#[cfg(unix)]
fn pread(f: &fs::File, buf: &mut [u8], off: u64) -> io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(f, buf, off)
}

#[cfg(windows)]
fn pread(f: &fs::File, mut buf: &mut [u8], mut off: u64) -> io::Result<()> {
    while !buf.is_empty() {
        match std::os::windows::fs::FileExt::seek_read(f, buf, off)? {
            0 => return Err(io::ErrorKind::UnexpectedEof.into()),
            n => {
                buf = &mut buf[n..];
                off += len64(n);
            }
        }
    }
    Ok(())
}

impl Store {
    /// Open (or create) a store at `root` capped at `max` bytes.
    pub fn open(root: PathBuf, max: u64) -> Result<Arc<Self>> {
        Self::open_with(root, Opts::new(max))
    }

    /// Open with explicit tunables, rebuilding the index from disk and
    /// starting the writer thread. Blocking: call before serving.
    pub fn open_with(root: PathBuf, opts: Opts) -> Result<Arc<Self>> {
        create_private_dir(&root)?;
        let owner = own(&root)?;
        let tmp = root.join("tmp");
        if tmp.exists() {
            fs::remove_dir_all(&tmp)
                .with_context(|| format!("clearing stale uploads in {}", tmp.display()))?;
        }
        fs::create_dir_all(&tmp)?;
        fs::create_dir_all(root.join("seg"))?;
        for kind in [Kind::Cas, Kind::Ac] {
            for b in 0..=255u8 {
                fs::create_dir_all(root.join(kind.dir()).join(format!("{b:02x}")))?;
            }
        }
        let store = Arc::new(Self {
            shards: (0..256).map(|_| Mutex::default()).collect(),
            segs: Mutex::default(),
            clock: AtomicU64::new(0),
            recent_bytes: AtomicU64::new(0),
            used: AtomicU64::new(0),
            // Evict down to 90%: a pass per byte over the cap would thrash.
            low: opts.max / 10 * 9,
            tmp_seq: AtomicU64::new(0),
            pending: Mutex::new(0),
            drained: Condvar::new(),
            tx: Mutex::new(None),
            writer: Mutex::new(None),
            evict_wake: tokio::sync::Notify::new(),
            evicting: Mutex::new(()),
            _owner: owner,
            stats: Stats::default(),
            opts,
            root,
        });
        let next_seg = store.scan()?;
        let (tx, rx) = mpsc::channel();
        *lock(&store.tx) = Some(tx);
        let w = store.clone();
        let handle = std::thread::Builder::new()
            .name("segment-writer".into())
            .spawn(move || w.writer_loop(rx, next_seg))?;
        *lock(&store.writer) = Some(handle);
        Ok(store)
    }

    /// Write out everything pending and stop the writer. Call at shutdown.
    pub fn flush(&self) {
        drop(lock(&self.tx).take());
        if let Some(h) = lock(&self.writer).take() {
            let _ = h.join();
        }
    }

    /// The store's directory.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Bytes counted against the cap.
    pub fn used(&self) -> u64 {
        self.used.load(Relaxed)
    }

    /// Entries currently indexed, (cas, ac).
    pub fn counts(&self) -> (usize, usize) {
        self.shards.iter().fold((0, 0), |(c, a), s| {
            let s = lock(s);
            (c + s.cas.len(), a + s.ac.len())
        })
    }

    fn shard(&self, key: &Key) -> MutexGuard<'_, Shard> {
        lock(&self.shards[usize::from(key.0[0])])
    }

    fn path(&self, kind: Kind, key: &Key) -> PathBuf {
        let hex = key.hex();
        self.root.join(kind.dir()).join(&hex[..2]).join(hex)
    }

    fn seg_path(&self, id: u32) -> PathBuf {
        self.root.join("seg").join(format!("{id:08}"))
    }

    /// The next tick, for an entry of `size` bytes made recent.
    fn tick(&self, size: u64) -> u64 {
        self.recent_bytes.fetch_add(size, Relaxed);
        self.clock.fetch_add(1, Relaxed)
    }

    fn tmp_path(&self, tag: &str) -> PathBuf {
        let n = self.tmp_seq.fetch_add(1, Relaxed);
        self.root.join("tmp").join(format!("{tag}.{n}"))
    }

    // ------------------------------------------------------------ startup

    /// Rebuild the index from files and segments. Returns the next segment id.
    fn scan(&self) -> Result<u32> {
        // (recency source, tiebreak, kind, key, entry)
        let mut found: Vec<(std::time::SystemTime, u64, Kind, Key, u64, Loc)> = Vec::new();
        for kind in [Kind::Cas, Kind::Ac] {
            for b in 0..=255u8 {
                let dir = self.root.join(kind.dir()).join(format!("{b:02x}"));
                for ent in fs::read_dir(&dir).with_context(|| format!("scan {}", dir.display()))? {
                    let ent = ent?;
                    let name = ent.file_name();
                    let key = name
                        .to_str()
                        .and_then(Key::parse_hex)
                        // Only the canonical spelling in the right shard is ours.
                        .filter(|k| k.hex() == *name.to_string_lossy() && k.0[0] == b);
                    let meta = ent.metadata()?;
                    match key {
                        Some(key) if meta.is_file() => {
                            found.push((meta.modified()?, 0, kind, key, meta.len(), Loc::File));
                        }
                        _ => {
                            eprintln!(
                                "[store] removing foreign entry {} (store names are 64 lowercase \
                                 hex in their own 2-hex shard)",
                                ent.path().display()
                            );
                            let _ = fs::remove_file(ent.path())
                                .or_else(|_| fs::remove_dir_all(ent.path()));
                        }
                    }
                }
            }
        }
        let mut ids: Vec<u32> = Vec::new();
        for ent in fs::read_dir(self.root.join("seg"))? {
            let ent = ent?;
            match ent.file_name().to_str().and_then(|n| n.parse().ok()) {
                Some(id) => ids.push(id),
                None => {
                    eprintln!("[store] removing foreign segment {}", ent.path().display());
                    let _ = fs::remove_file(ent.path());
                }
            }
        }
        ids.sort_unstable();
        let verify_from = ids.len().saturating_sub(VERIFY_NEWEST);
        for (i, &id) in ids.iter().enumerate() {
            let mtime = fs::metadata(self.seg_path(id))?.modified()?;
            for (kind, key, off, size) in self.scan_segment(id, i >= verify_from)? {
                found.push((
                    mtime,
                    (u64::from(id) << 40) | off,
                    kind,
                    key,
                    size,
                    Loc::Seg { seg: id, off },
                ));
            }
        }
        // Oldest first: for AC keys a later record overwrites an earlier one;
        // for CAS keys the first copy wins and later duplicates are dead bytes.
        found.sort_unstable_by_key(|f| (f.0, f.1, f.2, f.3));
        let mut seal: BTreeMap<u32, u64> = BTreeMap::new();
        for (_, _, kind, key, size, loc) in found {
            let tick = self.tick(size);
            if let Loc::Seg { seg, .. } = loc {
                seal.insert(seg, tick + 1); // first tick after its last record
            }
            let mut shard = self.shard(&key);
            let map = shard.map(kind);
            if kind == Kind::Cas && map.contains_key(&key) {
                continue;
            }
            let file_bytes = matches!(loc, Loc::File).then_some(size);
            if let Some(old) = map.insert(key, Entry { size, tick, loc }) {
                if matches!(old.loc, Loc::File) {
                    // AC file superseded by a newer segment record: drop the file.
                    let _ = fs::remove_file(self.path(kind, &key));
                    self.used.fetch_sub(old.size, Relaxed);
                }
            }
            if let Some(b) = file_bytes {
                self.used.fetch_add(b, Relaxed);
            }
        }
        let now = self.clock.load(Relaxed);
        let mut segs = lock(&self.segs);
        for &id in &ids {
            let path = self.seg_path(id);
            let file = fs::File::open(&path).with_context(|| format!("open {}", path.display()))?;
            let bytes = file.metadata()?.len();
            self.used.fetch_add(bytes, Relaxed);
            let sealed_at = seal.get(&id).copied().unwrap_or(now);
            segs.insert(
                id,
                SegInfo {
                    file: Arc::new(file),
                    bytes,
                    sealed_at,
                },
            );
        }
        Ok(ids.last().map_or(0, |l| l + 1))
    }

    /// Parse one segment's records; truncate at the first bad one.
    fn scan_segment(&self, id: u32, verify: bool) -> Result<Vec<(Kind, Key, u64, u64)>> {
        let path = self.seg_path(id);
        let f = fs::OpenOptions::new().read(true).write(true).open(&path)?;
        let len = f.metadata()?.len();
        let mut r = BufReader::with_capacity(1 << 20, &f);
        let mut out = Vec::new();
        let mut at = 0u64;
        let mut payload = Vec::new();
        let bad = loop {
            if at == len {
                break None;
            }
            if len - at < HDR {
                break Some("truncated header");
            }
            let mut h = [0u8; 49];
            r.read_exact(&mut h)?;
            let kind = match h[4] {
                0 => Kind::Cas,
                1 => Kind::Ac,
                _ => break Some("bad kind"),
            };
            if h[..4] != MAGIC {
                break Some("bad magic");
            }
            let mut key = [0u8; 32];
            key.copy_from_slice(&h[5..37]);
            let size = u64::from(u32::from_le_bytes([h[37], h[38], h[39], h[40]]));
            if size > self.opts.small.max(256 << 10) * 64 || len - at - HDR < size {
                break Some("truncated payload");
            }
            if verify {
                payload.resize(usize::try_from(size)?, 0);
                r.read_exact(&mut payload)?;
                let ok = check(&payload) == h[41..49]
                    && (kind == Kind::Ac || Key::of(&payload).0 == key);
                if !ok {
                    break Some("checksum mismatch");
                }
            } else {
                r.seek_relative(i64::try_from(size)?)?;
            }
            out.push((kind, Key(key), at + HDR, size));
            at += HDR + size;
        };
        if let Some(why) = bad {
            eprintln!(
                "[store] segment {} {why} at byte {at} of {len}: truncating (unflushed tail of a crash)",
                path.display()
            );
            f.set_len(at)?;
        }
        Ok(out)
    }

    // ------------------------------------------------------------ presence

    /// Whether `d` is present. No recency bump: `FindMissingBlobs` asks about
    /// inputs it may never read, and touching them would keep them hot.
    pub fn has(&self, d: &Dig) -> bool {
        d.is_empty()
            || self
                .shard(&d.key)
                .cas
                .get(&d.key)
                .is_some_and(|e| e.size == d.size)
    }

    /// Bump every digest's recency; false (and no bumps past the first gap)
    /// if any is missing. Used when serving an AC hit: its closure is about to
    /// be downloaded, possibly much later (deferred materialization).
    pub fn touch_all(&self, digs: &[Dig]) -> bool {
        digs.iter().all(|d| {
            d.is_empty()
                || match self.shard(&d.key).cas.get_mut(&d.key) {
                    Some(e) if e.size == d.size => {
                        e.tick = self.tick(e.size);
                        self.stats.touched.fetch_add(1, Relaxed);
                        true
                    }
                    _ => false,
                }
        })
    }

    /// Changes before an entry is removed other than by eviction of the
    /// least recent.
    pub fn removals(&self) -> u64 {
        self.stats.removals.load(Relaxed)
    }

    /// A mark for [`Store::recent_since`].
    pub fn recency(&self) -> u64 {
        self.recent_bytes.load(Relaxed)
    }

    /// Whether entries made recent at `mark` are still safe from eviction,
    /// which takes the least recent bytes down to 90% of the cap: less than
    /// half the cap has been made more recent since. The margin covers the
    /// segment sealed after them and what eviction rescues.
    pub fn recent_since(&self, mark: u64) -> bool {
        self.recency().saturating_sub(mark) < self.opts.max / 2
    }

    /// Look up, bump, and return where the bytes are.
    fn locate(&self, kind: Kind, key: &Key, size: Option<u64>) -> Option<(u64, Loc)> {
        let mut shard = self.shard(key);
        let e = shard.map(kind).get_mut(key)?;
        if size.is_some_and(|s| s != e.size) {
            return None;
        }
        e.tick = self.tick(e.size);
        Some((e.size, e.loc.clone()))
    }

    /// Drop an entry whose bytes turned out missing or wrong.
    fn forget(&self, kind: Kind, key: &Key) {
        self.stats.removals.fetch_add(1, Relaxed);
        let removed = self.shard(key).map(kind).remove(key);
        if let Some(e) = removed {
            if matches!(e.loc, Loc::File) {
                self.used.fetch_sub(e.size, Relaxed);
            }
            self.stats.vanished.fetch_add(1, Relaxed);
        }
    }

    // ------------------------------------------------------------ reads

    /// Read a whole blob. `None` if absent.
    pub fn get(&self, d: &Dig) -> Result<Option<Vec<u8>>> {
        let mut v = Vec::with_capacity(usize::try_from(d.size).unwrap_or(0));
        Ok(self.get_into(d, &mut v)?.then_some(v))
    }

    /// Append blob `d` to `out`: exactly `d.size` bytes and `true`, or
    /// `false` with `out` unchanged if absent. Reads land in place, so a
    /// batch response needs no intermediate copy.
    pub fn get_into(&self, d: &Dig, out: &mut Vec<u8>) -> Result<bool> {
        if d.is_empty() {
            return Ok(true);
        }
        let at = out.len();
        // Two tries: an evictor may rescue the entry between lookup and read.
        for _ in 0..2 {
            let Some((size, loc)) = self.locate(Kind::Cas, &d.key, Some(d.size)) else {
                return Ok(false);
            };
            let n = usize::try_from(size)?;
            let r = match loc {
                Loc::Pending(b) => {
                    out.extend_from_slice(&b);
                    return Ok(true);
                }
                Loc::Seg { seg, off } => {
                    let Some(file) = lock(&self.segs).get(&seg).map(|s| s.file.clone()) else {
                        continue; // segment evicted under us; entry rescued or gone
                    };
                    out.resize(at + n, 0);
                    pread(&file, &mut out[at..], off)
                }
                Loc::File => match fs::File::open(self.path(Kind::Cas, &d.key)) {
                    Ok(mut f) if f.metadata()?.len() == size => {
                        out.resize(at + n, 0);
                        f.read_exact(&mut out[at..])
                    }
                    Ok(_) => Err(io::ErrorKind::UnexpectedEof.into()),
                    Err(e) => Err(e),
                },
            };
            return match r {
                Ok(()) => Ok(true),
                Err(e) => {
                    out.truncate(at);
                    if matches!(
                        e.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::UnexpectedEof
                    ) {
                        self.forget(Kind::Cas, &d.key);
                        Ok(false)
                    } else {
                        Err(e).with_context(|| format!("read blob {d}"))
                    }
                }
            };
        }
        Ok(false)
    }

    fn read(&self, kind: Kind, key: &Key, want: Option<u64>) -> Result<Option<Vec<u8>>> {
        // Two tries: an evictor may rescue the entry between lookup and read.
        for _ in 0..2 {
            let Some((size, loc)) = self.locate(kind, key, want) else {
                return Ok(None);
            };
            match loc {
                Loc::Pending(b) => return Ok(Some(b.to_vec())),
                Loc::Seg { seg, off } => {
                    let Some(file) = lock(&self.segs).get(&seg).map(|s| s.file.clone()) else {
                        continue; // segment evicted under us; entry rescued or gone
                    };
                    let mut buf = vec![0u8; usize::try_from(size)?];
                    match pread(&file, &mut buf, off) {
                        Ok(()) => return Ok(Some(buf)),
                        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                            self.forget(kind, key);
                            return Ok(None);
                        }
                        Err(e) => {
                            return Err(e).with_context(|| format!("pread segment {seg} @{off}"))
                        }
                    }
                }
                Loc::File => {
                    return match fs::read(self.path(kind, key)) {
                        Ok(b) if len64(b.len()) == size => Ok(Some(b)),
                        Ok(_) => {
                            self.forget(kind, key);
                            Ok(None)
                        }
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {
                            self.forget(kind, key);
                            Ok(None)
                        }
                        Err(e) => Err(e).with_context(|| format!("read {kind:?} {key}")),
                    };
                }
            }
        }
        Ok(None)
    }

    /// Open a blob for streaming from `offset`. `None` if absent.
    pub fn open_blob(&self, d: &Dig, offset: u64) -> Result<Option<Blob>> {
        let Some((_, loc)) = self.locate(Kind::Cas, &d.key, Some(d.size)) else {
            return Ok(None);
        };
        if !matches!(loc, Loc::File) {
            return Ok(self.get(d)?.map(|mut b| {
                b.drain(..usize::try_from(offset).unwrap_or(usize::MAX).min(b.len()));
                Blob::Mem(io::Cursor::new(b))
            }));
        }
        match fs::File::open(self.path(Kind::Cas, &d.key)) {
            Ok(mut f) => {
                f.seek(SeekFrom::Start(offset))?;
                Ok(Some(Blob::File(f)))
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                self.forget(Kind::Cas, &d.key);
                Ok(None)
            }
            Err(e) => Err(e).with_context(|| format!("open blob {d}")),
        }
    }

    /// Read an ActionResult blob. `None` if absent.
    pub fn ac_get(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        self.read(Kind::Ac, key, None)
    }

    // ------------------------------------------------------------ writes

    /// Store `bytes`, verifying they hash to `expected`. Small blobs return
    /// once queued (write-behind). Already-present blobs are not re-hashed.
    pub fn put(&self, expected: &Dig, bytes: &[u8]) -> Result<()> {
        if expected.is_empty()
            || self
                .locate(Kind::Cas, &expected.key, Some(expected.size))
                .is_some()
        {
            return Ok(());
        }
        let got = Dig::of(bytes);
        if got != *expected {
            bail!("digest mismatch: client declared {expected}, content hashes to {got}");
        }
        if expected.size <= self.opts.small {
            return self.enqueue(Kind::Cas, expected.key, bytes);
        }
        let tmp = self.tmp_path("put");
        fs::write(&tmp, bytes).with_context(|| format!("write {}", tmp.display()))?;
        self.commit_file(Kind::Cas, expected.key, expected.size, &tmp)
    }

    /// Write an ActionResult blob (overwrites).
    pub fn ac_put(&self, key: &Key, bytes: &[u8]) -> Result<()> {
        if len64(bytes.len()) <= self.opts.small {
            return self.enqueue(Kind::Ac, *key, bytes);
        }
        let tmp = self.tmp_path("ac");
        fs::write(&tmp, bytes).with_context(|| format!("write {}", tmp.display()))?;
        self.commit_file(Kind::Ac, *key, len64(bytes.len()), &tmp)
    }

    /// Index as pending and hand to the writer; waits while the queue is full.
    fn enqueue(&self, kind: Kind, key: Key, bytes: &[u8]) -> Result<()> {
        let size = len64(bytes.len());
        {
            let mut p = lock(&self.pending);
            while *p > self.opts.pending_max {
                p = self.drained.wait(p).unwrap_or_else(PoisonError::into_inner);
            }
            *p += size;
        }
        let data: Arc<[u8]> = bytes.into();
        let mut shard = self.shard(&key);
        let map = shard.map(kind);
        if kind == Kind::Cas {
            if let Some(e) = map.get_mut(&key) {
                e.tick = self.tick(size);
                drop(shard);
                self.unpend(size);
                return Ok(());
            }
        }
        let old = map.insert(
            key,
            Entry {
                size,
                tick: self.tick(size),
                loc: Loc::Pending(data.clone()),
            },
        );
        drop(shard);
        self.used.fetch_add(size, Relaxed);
        if let Some(Entry { size: s, loc, .. }) = old {
            match loc {
                Loc::Pending(_) => self.used.fetch_sub(s, Relaxed), // superseded in RAM
                Loc::File => {
                    let _ = fs::remove_file(self.path(kind, &key));
                    self.used.fetch_sub(s, Relaxed)
                }
                Loc::Seg { .. } => 0, // dead bytes stay until the segment goes
            };
        }
        let sent = lock(&self.tx)
            .as_ref()
            .map(|tx| tx.send(Job { kind, key, data }));
        if !matches!(sent, Some(Ok(()))) {
            bail!("store is shutting down: segment writer is gone");
        }
        self.maybe_evict();
        Ok(())
    }

    fn unpend(&self, n: u64) {
        let mut p = lock(&self.pending);
        *p = p.saturating_sub(n);
        drop(p);
        self.drained.notify_all();
    }

    fn maybe_evict(&self) {
        if self.used() > self.opts.max {
            self.evict_wake.notify_one();
        }
    }

    /// Begin a streamed upload of `expected` (always a file: ByteStream
    /// carries the blobs too big for a batch).
    pub fn upload(self: &Arc<Self>, expected: Dig) -> Result<Upload> {
        let tmp = self.tmp_path("stream");
        let file = fs::File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;
        Ok(Upload {
            store: self.clone(),
            expected,
            tmp,
            file: Some(file),
            hasher: Sha256::new(),
            written: 0,
        })
    }

    /// Rename `tmp` into place and index it. CAS: first writer wins (content
    /// is identical by construction). AC: last writer wins.
    fn commit_file(&self, kind: Kind, key: Key, size: u64, tmp: &Path) -> Result<()> {
        let dest = self.path(kind, &key);
        let mut shard = self.shard(&key);
        let map = shard.map(kind);
        if kind == Kind::Cas {
            if let Some(e) = map.get_mut(&key) {
                e.tick = self.tick(size);
                drop(shard);
                let _ = fs::remove_file(tmp);
                return Ok(());
            }
        }
        if let Err(e) = fs::rename(tmp, &dest) {
            drop(shard);
            let _ = fs::remove_file(tmp);
            return Err(e)
                .with_context(|| format!("rename {} -> {}", tmp.display(), dest.display()));
        }
        let old = map.insert(
            key,
            Entry {
                size,
                tick: self.tick(size),
                loc: Loc::File,
            },
        );
        drop(shard);
        self.used.fetch_add(size, Relaxed);
        if let Some(old) = old {
            match old.loc {
                Loc::File | Loc::Pending(_) => {
                    self.used.fetch_sub(old.size, Relaxed);
                }
                Loc::Seg { .. } => {}
            }
        }
        self.maybe_evict();
        Ok(())
    }

    /// Delete an AC entry that can no longer be served.
    pub fn ac_drop(&self, key: &Key) {
        let mut shard = self.shard(key);
        if let Some(e) = shard.ac.remove(key) {
            match e.loc {
                Loc::File => {
                    let _ = fs::remove_file(self.path(Kind::Ac, key));
                    self.used.fetch_sub(e.size, Relaxed);
                }
                Loc::Pending(_) => {
                    self.used.fetch_sub(e.size, Relaxed);
                }
                Loc::Seg { .. } => {}
            }
        }
    }

    // ------------------------------------------------------------ writer

    fn writer_loop(&self, rx: mpsc::Receiver<Job>, mut id: u32) {
        let mut active: Option<(u32, fs::File, u64)> = None;
        let mut buf = Vec::with_capacity(4 << 20);
        while let Ok(first) = rx.recv() {
            let mut batch = vec![first];
            let mut bytes = batch[0].data.len();
            while bytes < 4 << 20 {
                match rx.try_recv() {
                    Ok(j) => {
                        bytes += j.data.len();
                        batch.push(j);
                    }
                    Err(_) => break,
                }
            }
            if active
                .as_ref()
                .is_none_or(|(_, _, len)| *len >= self.opts.seg_max)
            {
                if let Some((old, _, _)) = active.take() {
                    if let Some(s) = lock(&self.segs).get_mut(&old) {
                        s.sealed_at = self.clock.load(Relaxed);
                    }
                }
                match self.new_segment(id) {
                    Ok(seg) => active = Some(seg),
                    Err(e) => {
                        eprintln!(
                            "[store] cannot create segment {id}: {e:#}; dropping {} queued blobs",
                            batch.len()
                        );
                        self.abandon(&batch);
                        continue;
                    }
                }
                id += 1;
            }
            let (seg, file, len) = active.as_mut().expect("active segment");
            buf.clear();
            let mut offs = Vec::with_capacity(batch.len());
            for j in &batch {
                let size = u32::try_from(j.data.len()).expect("small blobs fit u32");
                buf.extend_from_slice(&MAGIC);
                buf.push(j.kind.byte());
                buf.extend_from_slice(&j.key.0);
                buf.extend_from_slice(&size.to_le_bytes());
                buf.extend_from_slice(&check(&j.data));
                offs.push(*len + len64(buf.len()));
                buf.extend_from_slice(&j.data);
            }
            if let Err(e) = file.write_all(&buf) {
                eprintln!(
                    "[store] segment {seg} write failed: {e}; dropping {} queued blobs",
                    batch.len()
                );
                let _ = file.set_len(*len); // keep the segment parseable
                self.abandon(&batch);
                continue;
            }
            *len += len64(buf.len());
            if let Some(s) = lock(&self.segs).get_mut(seg) {
                s.bytes = *len;
            }
            // Bytes now count as segment bytes; the pending copies are released below.
            self.used.fetch_add(len64(buf.len()), Relaxed);
            let mut released = 0;
            for (j, off) in batch.iter().zip(offs) {
                let mut shard = self.shard(&j.key);
                if let Some(e) = shard.map(j.kind).get_mut(&j.key) {
                    if matches!(&e.loc, Loc::Pending(d) if Arc::ptr_eq(d, &j.data)) {
                        e.loc = Loc::Seg { seg: *seg, off };
                        released += e.size;
                    }
                }
            }
            self.used.fetch_sub(released, Relaxed);
            self.unpend(len64(bytes));
            self.maybe_evict();
        }
    }

    fn new_segment(&self, id: u32) -> Result<(u32, fs::File, u64)> {
        let path = self.seg_path(id);
        let w = fs::OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(&path)?;
        let r = fs::File::open(&path)?;
        lock(&self.segs).insert(
            id,
            SegInfo {
                file: Arc::new(r),
                bytes: 0,
                sealed_at: u64::MAX,
            },
        );
        Ok((id, w, 0))
    }

    /// The writer could not persist `batch`: unindex what is still pending.
    fn abandon(&self, batch: &[Job]) {
        let mut bytes = 0;
        for j in batch {
            bytes += len64(j.data.len());
            let mut shard = self.shard(&j.key);
            let map = shard.map(j.kind);
            if matches!(map.get(&j.key).map(|e| &e.loc), Some(Loc::Pending(d)) if Arc::ptr_eq(d, &j.data))
            {
                self.stats.removals.fetch_add(1, Relaxed);
                let e = map.remove(&j.key).expect("checked above");
                self.used.fetch_sub(e.size, Relaxed);
            }
        }
        self.unpend(bytes);
    }

    // ------------------------------------------------------------ eviction

    /// Evict until usage is at the low watermark. Returns (entries, bytes)
    /// freed. Blocking.
    pub fn evict(&self) -> (u64, u64) {
        if self.used() <= self.opts.max {
            return (0, 0);
        }
        self.evict_down(self.low)
    }

    /// Evict until usage is at most `size`, whatever the cap: `prune`.
    /// Returns (entries, bytes) freed. Blocking.
    pub fn evict_to(&self, size: u64) -> (u64, u64) {
        self.evict_down(size)
    }

    fn evict_down(&self, low: u64) -> (u64, u64) {
        let _one = lock(&self.evicting);
        // Candidates oldest-first: each file entry by its tick, each sealed
        // segment by the tick it was sealed at.
        enum Cand {
            File(Kind, Key, u64),
            Seg(u32),
        }
        let mut cands: Vec<(u64, u8, Key, Cand)> = Vec::new();
        for s in self.shards.iter() {
            let mut s = lock(s);
            for kind in [Kind::Cas, Kind::Ac] {
                for (k, e) in s.map(kind).iter() {
                    if matches!(e.loc, Loc::File) {
                        cands.push((e.tick, kind.byte(), *k, Cand::File(kind, *k, e.size)));
                    }
                }
            }
        }
        for (id, s) in lock(&self.segs).iter() {
            if s.sealed_at != u64::MAX {
                cands.push((s.sealed_at, 2, Key([0; 32]), Cand::Seg(*id)));
            }
        }
        cands.sort_unstable_by_key(|c| (c.0, c.1, c.2));
        let (mut n, mut freed) = (0u64, 0u64);
        for (tick, _, _, c) in cands {
            if self.used() <= low {
                break;
            }
            match c {
                Cand::File(kind, key, size) => {
                    let mut shard = self.shard(&key);
                    let map = shard.map(kind);
                    if map.get(&key).map(|e| e.tick) != Some(tick) {
                        continue; // touched since the snapshot
                    }
                    let t = self.tmp_path("evict");
                    match fs::rename(self.path(kind, &key), &t) {
                        Ok(()) => {
                            map.remove(&key);
                            drop(shard);
                            let _ = fs::remove_file(t);
                        }
                        Err(e) if e.kind() == io::ErrorKind::NotFound => {
                            map.remove(&key);
                        }
                        // Windows: open without FILE_SHARE_DELETE. Next pass.
                        Err(_) => continue,
                    }
                    self.used.fetch_sub(size, Relaxed);
                    n += 1;
                    freed += size;
                }
                Cand::Seg(id) => {
                    let (k, b) = self.evict_segment(id);
                    n += k;
                    freed += b;
                }
            }
        }
        self.stats.evicted.fetch_add(n, Relaxed);
        self.stats.evicted_bytes.fetch_add(freed, Relaxed);
        (n, freed)
    }

    /// Drop a sealed segment. Live entries touched since it was sealed are
    /// re-queued, newest first, up to half its size; the rest are evicted.
    fn evict_segment(&self, id: u32) -> (u64, u64) {
        let Some((file, bytes, sealed_at)) = lock(&self.segs)
            .get(&id)
            .map(|s| (s.file.clone(), s.bytes, s.sealed_at))
        else {
            return (0, 0);
        };
        let mut live: Vec<(u64, Kind, Key, u64, u64)> = Vec::new();
        for s in self.shards.iter() {
            let mut s = lock(s);
            for kind in [Kind::Cas, Kind::Ac] {
                for (k, e) in s.map(kind).iter() {
                    if let Loc::Seg { seg, off } = e.loc {
                        if seg == id {
                            live.push((e.tick, kind, *k, off, e.size));
                        }
                    }
                }
            }
        }
        live.sort_unstable_by_key(|l| std::cmp::Reverse((l.0, l.1, l.2)));
        let mut budget = bytes / 2;
        let mut rescue = Vec::new();
        let mut evicted = 0u64;
        for (tick, kind, key, off, size) in live {
            // sealed_at is the first tick issued after sealing.
            if tick >= sealed_at && size <= budget {
                let mut data = vec![0u8; usize::try_from(size).unwrap_or(0)];
                if pread(&file, &mut data, off).is_ok() {
                    budget -= size;
                    rescue.push((kind, key, off, data));
                    continue;
                }
            }
            let mut shard = self.shard(&key);
            let map = shard.map(kind);
            if matches!(map.get(&key).map(|e| &e.loc), Some(Loc::Seg { seg, off: o }) if *seg == id && *o == off)
            {
                if tick >= sealed_at {
                    // Recent, past the rescue budget: not what eviction by
                    // recency takes, so a hit must look again.
                    self.stats.removals.fetch_add(1, Relaxed);
                }
                map.remove(&key);
                evicted += 1;
            }
        }
        for (kind, key, off, data) in rescue {
            let size = len64(data.len());
            let data: Arc<[u8]> = data.into();
            let mut shard = self.shard(&key);
            let map = shard.map(kind);
            let Some(e) = map.get_mut(&key) else { continue };
            if !matches!(e.loc, Loc::Seg { seg, off: o } if seg == id && o == off) {
                continue;
            }
            e.loc = Loc::Pending(data.clone());
            drop(shard);
            *lock(&self.pending) += size;
            self.used.fetch_add(size, Relaxed);
            self.stats.rescued.fetch_add(1, Relaxed);
            if let Some(tx) = lock(&self.tx).as_ref() {
                let _ = tx.send(Job { kind, key, data });
            }
        }
        lock(&self.segs).remove(&id);
        let _ = fs::remove_file(self.seg_path(id));
        self.used.fetch_sub(bytes, Relaxed);
        (evicted, bytes)
    }

    /// Background evictor: wakes when usage passes the cap.
    pub async fn run_evictor(self: Arc<Self>) {
        loop {
            if self.used() <= self.opts.max {
                self.evict_wake.notified().await;
            }
            let s = self.clone();
            let (n, bytes) = tokio::task::spawn_blocking(move || s.evict())
                .await
                .unwrap_or((0, 0));
            if n > 0 || bytes > 0 {
                eprintln!("[store] evicted {n} entries, {} MiB", bytes >> 20);
            } else {
                // Nothing evictable yet (e.g. all bytes in the active segment):
                // wait for the next write rather than spin.
                self.evict_wake.notified().await;
            }
        }
    }
}

/// Chunks at least this big hash on a second thread while they are written.
const HASH_ALONGSIDE: usize = 256 << 10;

/// A streamed CAS upload: tmp file + running hash. Dropped unfinished, it
/// removes its tmp file.
pub struct Upload {
    store: Arc<Store>,
    expected: Dig,
    tmp: PathBuf,
    file: Option<fs::File>,
    hasher: Sha256,
    written: u64,
}

impl Upload {
    /// Bytes accepted so far.
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Append a chunk. Blocking.
    pub fn write(&mut self, chunk: &[u8]) -> Result<()> {
        let n = len64(chunk.len());
        if self.written + n > self.expected.size {
            bail!(
                "upload overruns declared size: {} + {n} bytes > {} declared for {}",
                self.written,
                self.expected.size,
                self.expected
            );
        }
        let file = self.file.as_mut().context("upload already finished")?;
        let hasher = &mut self.hasher;
        // Hash and write are each ~2-4 GB/s; overlapping them, rather than
        // taking turns, makes a big upload as fast as the slower one alone.
        let wrote = if chunk.len() >= HASH_ALONGSIDE {
            std::thread::scope(|s| {
                let hashing = s.spawn(|| hasher.update(chunk));
                let wrote = file.write_all(chunk);
                hashing.join().map(|()| wrote)
            })
            .map_err(|_| crate::error::Error::msg("hashing thread panicked"))?
        } else {
            hasher.update(chunk);
            file.write_all(chunk)
        };
        wrote.with_context(|| format!("write {}", self.tmp.display()))?;
        self.written += n;
        Ok(())
    }

    /// Verify and commit. Blocking.
    pub fn finish(mut self) -> Result<()> {
        drop(self.file.take());
        let exp = self.expected;
        if self.written != exp.size {
            bail!(
                "upload ended at {} bytes; {} declared for {exp}",
                self.written,
                exp.size
            );
        }
        let got = Key(std::mem::take(&mut self.hasher).finalize().into());
        if got != exp.key {
            bail!(
                "digest mismatch: client declared {exp}, content hashes to {got}/{}",
                self.written
            );
        }
        let tmp = std::mem::take(&mut self.tmp);
        self.store.commit_file(Kind::Cas, exp.key, exp.size, &tmp)
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        drop(self.file.take());
        if !self.tmp.as_os_str().is_empty() {
            let _ = fs::remove_file(&self.tmp);
        }
    }
}

/// Read up to `buf.len()` bytes, retrying short reads until EOF.
pub fn read_full(f: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match f.read(&mut buf[n..])? {
            0 => break,
            k => n += k,
        }
    }
    Ok(n)
}

/// The file a store's owner holds locked, beside its data.
pub const LOCK: &str = "lock";

/// Takes `root`'s [`LOCK`]: opening clears `tmp`, where an owner's uploads in
/// flight are, so a store has one owning process at a time. Released when
/// the process ends, however it ends.
fn own(root: &Path) -> Result<fs::File> {
    let path = root.join(LOCK);
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)
        .with_context(|| format!("open {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(fs::TryLockError::WouldBlock) => bail!(
            "{} is in use by another bazbuck-local; one process at a time owns a store \
             (to shrink a served store, `bazbuck-local prune SIZE` asks its server)",
            root.display()
        ),
        Err(fs::TryLockError::Error(e)) => {
            Err(e).with_context(|| format!("lock {}", path.display()))
        }
    }
}

fn create_private_dir(p: &Path) -> Result<()> {
    fs::create_dir_all(p).with_context(|| format!("create store dir {}", p.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(p, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Small-blob path (segments) unless `small` is 0.
    fn open_opts(max: u64, small: u64, seg_max: u64) -> (tempfile::TempDir, Arc<Store>) {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::open_with(
            dir.path().join("s"),
            Opts {
                max,
                small,
                seg_max,
                pending_max: 64 << 20,
            },
        )
        .unwrap();
        (dir, s)
    }

    fn open_files(max: u64) -> (tempfile::TempDir, Arc<Store>) {
        open_opts(max, 0, 64 << 20)
    }

    #[test]
    fn small_put_is_readable_before_and_after_the_writer_and_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("s");
        let d = Dig::of(b"hello");
        let s = Store::open(root.clone(), 1 << 20).unwrap();
        s.put(&d, b"hello").unwrap();
        assert_eq!(
            s.get(&d).unwrap().as_deref(),
            Some(&b"hello"[..]),
            "pending read"
        );
        s.flush();
        assert_eq!(
            s.get(&d).unwrap().as_deref(),
            Some(&b"hello"[..]),
            "segment read"
        );
        drop(s);
        let s = Store::open(root, 1 << 20).unwrap();
        assert!(s.has(&d));
        assert_eq!(
            s.get(&d).unwrap().as_deref(),
            Some(&b"hello"[..]),
            "after reopen"
        );
    }

    #[test]
    fn ac_overwrite_is_last_wins_across_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("s");
        let k = Key::of(b"action");
        let s = Store::open(root.clone(), 1 << 20).unwrap();
        s.ac_put(&k, b"first").unwrap();
        s.flush();
        drop(s);
        let s = Store::open(root.clone(), 1 << 20).unwrap();
        s.ac_put(&k, b"second!").unwrap();
        s.flush();
        drop(s);
        let s = Store::open(root, 1 << 20).unwrap();
        assert_eq!(s.ac_get(&k).unwrap().as_deref(), Some(&b"second!"[..]));
        s.ac_drop(&k);
        assert!(s.ac_get(&k).unwrap().is_none());
    }

    #[test]
    fn torn_segment_tail_is_truncated_and_earlier_records_survive() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("s");
        let (a, b) = (Dig::of(b"kept"), Dig::of(b"torn record"));
        let s = Store::open(root.clone(), 1 << 20).unwrap();
        s.put(&a, b"kept").unwrap();
        s.flush();
        drop(s);
        let s = Store::open(root.clone(), 1 << 20).unwrap();
        s.put(&b, b"torn record").unwrap();
        s.flush();
        drop(s);
        // Corrupt the last byte of the newest segment: a crash mid-append.
        let mut segs: Vec<_> = fs::read_dir(root.join("seg"))
            .unwrap()
            .map(|e| e.unwrap().path())
            .collect();
        segs.sort();
        let last = segs.last().unwrap();
        let mut bytes = fs::read(last).unwrap();
        *bytes.last_mut().unwrap() ^= 0xff;
        fs::write(last, &bytes).unwrap();
        let s = Store::open(root, 1 << 20).unwrap();
        assert!(s.has(&a), "records before the tear survive");
        assert!(!s.has(&b), "the torn record is dropped, not served");
        assert_eq!(fs::metadata(last).unwrap().len(), 0, "torn tail truncated");
    }

    #[test]
    fn put_rejects_content_that_does_not_match_its_digest() {
        let (_d, s) = open_opts(1 << 20, 256 << 10, 64 << 20);
        let err = s
            .put(&Dig::of(b"declared"), b"actual")
            .unwrap_err()
            .to_string();
        assert!(err.contains("digest mismatch"), "{err}");
        assert!(!s.has(&Dig::of(b"declared")) && !s.has(&Dig::of(b"actual")));
    }

    #[test]
    fn empty_blob_is_always_present_and_never_stored() {
        let (_d, s) = open_opts(1 << 20, 256 << 10, 64 << 20);
        let e = Dig::of(b"");
        assert!(s.has(&e));
        s.put(&e, b"").unwrap();
        assert_eq!(s.used(), 0);
    }

    #[test]
    fn upload_rejects_overrun_short_and_wrong_content() {
        let (_d, s) = open_files(1 << 20);
        let d = Dig::of(b"abcdef");
        let mut u = s.upload(d).unwrap();
        assert!(u.write(b"abcdefg").is_err(), "overrun must be refused");
        let mut u2 = s.upload(d).unwrap();
        u2.write(b"abc").unwrap();
        assert!(u2.finish().unwrap_err().to_string().contains("ended at 3"));
        let mut u3 = s.upload(d).unwrap();
        u3.write(b"abcdeX").unwrap();
        assert!(u3
            .finish()
            .unwrap_err()
            .to_string()
            .contains("digest mismatch"));
        drop(u);
        assert!(!s.has(&d));
        assert_eq!(
            fs::read_dir(s.root.join("tmp")).unwrap().count(),
            0,
            "tmp files leaked"
        );
        let mut ok = s.upload(d).unwrap();
        ok.write(b"abc").unwrap();
        ok.write(b"def").unwrap();
        ok.finish().unwrap();
        assert!(s.has(&d));
    }

    #[test]
    fn file_eviction_drops_least_recently_used_first() {
        let (_d, s) = open_files(1000);
        let blobs: Vec<Vec<u8>> = (0..5u8).map(|i| vec![i; 300]).collect();
        for b in &blobs[..3] {
            s.put(&Dig::of(b), b).unwrap();
        }
        s.get(&Dig::of(&blobs[0])).unwrap().unwrap(); // touch the oldest
        s.put(&Dig::of(&blobs[3]), &blobs[3]).unwrap(); // 1200 > 1000
        s.evict();
        assert!(
            s.used() <= 900,
            "evicts to the 90% low watermark, used {}",
            s.used()
        );
        assert!(!s.has(&Dig::of(&blobs[1])), "LRU blob must go first");
        assert!(
            s.has(&Dig::of(&blobs[0])),
            "recently read blob must survive"
        );
        assert!(s.has(&Dig::of(&blobs[3])));
    }

    #[test]
    fn evict_to_brings_usage_down_to_the_size_asked() {
        let (_d, s) = open_files(1 << 20);
        let blobs: Vec<Vec<u8>> = (0..5u8).map(|i| vec![i; 300]).collect();
        for b in &blobs {
            s.put(&Dig::of(b), b).unwrap();
        }
        s.get(&Dig::of(&blobs[0])).unwrap().unwrap(); // touch the oldest
        assert_eq!(s.evict(), (0, 0), "under its cap, nothing goes");
        let (n, freed) = s.evict_to(700);
        assert_eq!((n, freed), (3, 900));
        assert!(s.used() <= 700, "used {}", s.used());
        assert!(
            s.has(&Dig::of(&blobs[0])),
            "recently read blob must survive"
        );
        assert!(!s.has(&Dig::of(&blobs[1])), "LRU blob must go first");
    }

    /// Opening clears `tmp`, where a server's uploads in flight are: one
    /// process at a time, or the second deletes the first's uploads.
    #[test]
    fn a_store_has_one_owner_at_a_time() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("s");
        let s = Store::open(root.clone(), 1 << 20).unwrap();
        let err = Store::open(root.clone(), 1 << 20)
            .err()
            .expect("second open refused");
        assert!(err.to_string().contains("in use"), "{err}");
        s.flush();
        drop(s);
        Store::open(root, 1 << 20).unwrap();
    }

    #[test]
    fn has_does_not_bump_recency() {
        let (_d, s) = open_files(700);
        let (a, b, c) = (vec![1u8; 300], vec![2u8; 300], vec![3u8; 300]);
        s.put(&Dig::of(&a), &a).unwrap();
        s.put(&Dig::of(&b), &b).unwrap();
        assert!(s.has(&Dig::of(&a)));
        s.put(&Dig::of(&c), &c).unwrap();
        s.evict();
        assert!(
            !s.has(&Dig::of(&a)),
            "FindMissingBlobs-style probes must not keep a blob hot"
        );
    }

    /// Segment eviction is FIFO by segment, but an entry read since its
    /// segment was sealed is rescued into a newer segment.
    #[test]
    fn segment_eviction_rescues_recently_used_entries() {
        // Each record is 49 + 400 bytes; seg_max 900 puts two per segment.
        let (_d, s) = open_opts(2000, 256 << 10, 900);
        let blobs: Vec<Vec<u8>> = (0..8u8).map(|i| vec![i; 400]).collect();
        for b in &blobs[..4] {
            s.put(&Dig::of(b), b).unwrap();
            s.flush_queue();
        }
        s.get(&Dig::of(&blobs[0])).unwrap().unwrap(); // touch: rescue candidate
        for b in &blobs[4..] {
            s.put(&Dig::of(b), b).unwrap();
            s.flush_queue();
        }
        s.evict();
        s.flush_queue();
        assert!(s.used() <= 2000, "used {}", s.used());
        assert!(s.has(&Dig::of(&blobs[0])), "touched entry rescued");
        assert_eq!(s.get(&Dig::of(&blobs[0])).unwrap().unwrap(), blobs[0]);
        assert!(
            !s.has(&Dig::of(&blobs[1])),
            "untouched oldest entry evicted"
        );
        assert!(s.has(&Dig::of(&blobs[7])));
        assert!(s.stats.rescued.load(Relaxed) >= 1);
    }

    /// Segment eviction rescues entries used since sealing only up to half
    /// the segment: one evicted past that was recent, which eviction by
    /// recency alone never removes, so it counts as a removal.
    #[test]
    fn evicting_a_recent_entry_past_the_rescue_budget_is_a_removal() {
        // Each record is 49 + 400 bytes; seg_max 1700 seals after four.
        let (_d, s) = open_opts(2000, 256 << 10, 1700);
        let blobs: Vec<Vec<u8>> = (0..9u8).map(|i| vec![i; 400]).collect();
        for b in &blobs[..4] {
            s.put(&Dig::of(b), b).unwrap();
            s.flush_queue();
        }
        s.put(&Dig::of(&blobs[4]), &blobs[4]).unwrap(); // seals the first
        s.flush_queue();
        for b in &blobs[..4] {
            s.get(&Dig::of(b)).unwrap().unwrap(); // all four used since
        }
        let before = s.removals();
        for b in &blobs[5..] {
            s.put(&Dig::of(b), b).unwrap();
            s.flush_queue();
        }
        s.evict();
        s.flush_queue();
        let gone = blobs[..4].iter().filter(|b| !s.has(&Dig::of(b))).count();
        assert!(gone > 0, "the rescue budget covered all four");
        assert_ne!(s.removals(), before, "a recent entry went unannounced");
    }

    /// What a build just uploaded outlives older data when the cap is first
    /// reached, across a restart, with older entries read since: the next
    /// checkout's build looks it up.
    #[test]
    fn eviction_keeps_fresh_action_results() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("s");
        let opts = Opts {
            max: 25_000,
            small: 256 << 10,
            seg_max: 2_000,
            pending_max: 64 << 20,
        };
        let old: Vec<Vec<u8>> = (0..40u8).map(|i| vec![i; 400]).collect();
        let s = Store::open_with(root.clone(), opts).unwrap();
        for b in &old {
            s.put(&Dig::of(b), b).unwrap();
            s.flush_queue();
        }
        s.flush(); // ends the writer, which holds the store open
        drop(s);
        let s = Store::open_with(root, opts).unwrap();
        for b in old.iter().step_by(3) {
            s.get(&Dig::of(b)).unwrap().unwrap(); // a build's hits
        }
        let fresh: Vec<(Key, Vec<u8>)> = (0..40u8)
            .map(|i| (Key::of(&[b'a', i]), vec![i ^ 0x55; 300]))
            .collect();
        for (k, v) in &fresh {
            s.ac_put(k, v).unwrap();
            s.flush_queue();
        }
        assert!(s.used() > 25_000, "over the cap, used {}", s.used());
        s.evict();
        s.flush_queue();
        let lost: Vec<usize> = (0..fresh.len())
            .filter(|&i| s.ac_get(&fresh[i].0).unwrap().is_none())
            .collect();
        assert!(lost.is_empty(), "fresh action results evicted: {lost:?}");
    }

    #[test]
    fn vanished_file_is_forgotten_on_read() {
        let (_d, s) = open_files(1 << 20);
        let d = Dig::of(b"gone");
        s.put(&d, b"gone").unwrap();
        fs::remove_file(s.path(Kind::Cas, &d.key)).unwrap();
        assert!(s.get(&d).unwrap().is_none());
        assert!(!s.has(&d));
        assert_eq!(s.used(), 0);
    }

    #[test]
    fn foreign_files_are_removed_by_the_scan() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("s");
        Store::open(root.clone(), 1 << 20).unwrap().flush();
        let upper = Key::of(b"x").hex().to_ascii_uppercase();
        let shard = root.join("cas").join(upper[..2].to_ascii_lowercase());
        fs::write(shard.join(&upper), b"x").unwrap();
        fs::write(shard.join("junk"), b"x").unwrap();
        let s = Store::open(root, 1 << 20).unwrap();
        assert_eq!(s.counts(), (0, 0));
        assert_eq!(fs::read_dir(shard).unwrap().count(), 0);
    }

    #[test]
    fn concurrent_same_blob_puts_all_succeed() {
        let (_d, s) = open_opts(1 << 30, 256 << 10, 64 << 20);
        let b = vec![7u8; 64 * 1024];
        let d = Dig::of(&b);
        std::thread::scope(|sc| {
            for _ in 0..32 {
                sc.spawn(|| s.put(&d, &b).unwrap());
            }
        });
        s.flush_queue();
        assert_eq!(s.counts(), (1, 0));
    }

    /// Backpressure: a tiny pending cap must slow uploads, never deadlock.
    #[test]
    fn pending_cap_applies_backpressure_without_deadlock() {
        let dir = tempfile::tempdir().unwrap();
        let s = Store::open_with(
            dir.path().join("s"),
            Opts {
                max: 1 << 30,
                small: 256 << 10,
                seg_max: 1 << 20,
                pending_max: 8 << 10,
            },
        )
        .unwrap();
        std::thread::scope(|sc| {
            for t in 0..4u8 {
                let s = &s;
                sc.spawn(move || {
                    for i in 0..200u8 {
                        let b = [t, i, 0, 0].repeat(1024);
                        s.put(&Dig::of(&b), &b).unwrap();
                    }
                });
            }
        });
        s.flush_queue();
        assert_eq!(s.counts(), (800, 0));
    }

    impl Store {
        /// Test helper: wait until the writer has drained the queue.
        fn flush_queue(&self) {
            let mut p = lock(&self.pending);
            while *p > 0 {
                p = self.drained.wait(p).unwrap();
            }
        }
    }
}
