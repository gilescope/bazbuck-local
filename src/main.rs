//! `bazbuck-local` binary: CLI, listener, evictor, stats line.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;

use bazbuck_local::error::{Context, Result};
use bazbuck_local::rpc::{Cache, Config, RpcStats};
use bazbuck_local::store::Store;
use bazbuck_local::{bail, ensure, h2, parse_size};

const USAGE: &str = "\
usage: bazbuck-local [--listen ADDR] [--dir DIR] [--max-size SIZE] [--max-blob SIZE]
                   [--max-batch SIZE] [--chunk SIZE]
       bazbuck-local prune SIZE [--dir DIR]

  --listen     gRPC address, loopback only (default 127.0.0.1:9092)
  --dir        store directory           (default ~/.cache/bazbuck-local)
  --max-size   evict LRU above this      (default 50G)
  --max-blob   refuse larger uploads     (default 8G)
  --max-batch  advertised batch limit    (default 4M)
  --chunk      ByteStream read chunk     (default 1M)

`prune` evicts least recently used entries until the store holds SIZE, then
exits; a running server does it for it. The server's --max-size still holds.
SIZE takes K/M/G/T binary suffixes.";

struct Args {
    listen: SocketAddr,
    dir: PathBuf,
    max_size: u64,
    cfg: Config,
}

fn default_dir() -> PathBuf {
    let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"));
    home.map(PathBuf::from)
        .unwrap_or_default()
        .join(".cache")
        .join("bazbuck-local")
}

/// `prune SIZE [--dir DIR]`, as (dir, size).
fn parse_prune() -> Result<(PathBuf, u64)> {
    let mut it = std::env::args().skip(2);
    let val = it
        .next()
        .with_context(|| format!("prune needs a SIZE\n\n{USAGE}"))?;
    let size = parse_size(&val)
        .with_context(|| format!("prune {val:?}: expected a size like 300G or 4096"))?;
    let dir = match (it.next().as_deref(), it.next(), it.next()) {
        (None, ..) => default_dir(),
        (Some("--dir"), Some(dir), None) => dir.into(),
        _ => bail!("prune takes SIZE and an optional --dir DIR\n\n{USAGE}"),
    };
    Ok((dir, size))
}

fn parse_args() -> Result<Args> {
    let mut a = Args {
        listen: "127.0.0.1:9092".parse()?,
        dir: default_dir(),
        max_size: 50 << 30,
        cfg: Config::default(),
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        if flag == "-h" || flag == "--help" {
            println!("{USAGE}");
            std::process::exit(0);
        }
        let val = it
            .next()
            .with_context(|| format!("{flag} needs a value\n\n{USAGE}"))?;
        let size = || {
            parse_size(&val)
                .with_context(|| format!("{flag} {val:?}: expected a size like 50G or 4096"))
        };
        match flag.as_str() {
            "--listen" => {
                a.listen = val
                    .parse()
                    .with_context(|| format!("--listen {val:?}: expected host:port"))?;
                // Unauthenticated and unencrypted by design: loopback only.
                ensure!(
                    a.listen.ip().is_loopback(),
                    "--listen {val}: not a loopback address. bazbuck-local has no TLS or auth \
                     and must only be reachable from this machine; use 127.0.0.1:PORT or [::1]:PORT"
                );
            }
            "--dir" => a.dir = val.into(),
            "--max-size" => a.max_size = size()?,
            "--max-blob" => a.cfg.max_blob = size()?,
            "--max-batch" => a.cfg.max_batch = size()?,
            "--chunk" => a.cfg.chunk = usize::try_from(size()?)?,
            _ => bail!("unknown flag {flag:?}\n\n{USAGE}"),
        }
    }
    Ok(a)
}

#[cfg(not(windows))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

fn main() -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("prune") {
        let (dir, size) = parse_prune()?;
        println!("{}", bazbuck_local::prune::prune(&dir, size)?);
        return Ok(());
    }
    let a = parse_args()?;
    // One async thread: measured no faster with more (the work per call is
    // microseconds), and it leaves the cores to buck2. Big IO goes to the
    // blocking pool.
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(serve(a))
}

async fn serve(a: Args) -> Result<()> {
    let t = std::time::Instant::now();
    let (dir, max) = (a.dir.clone(), a.max_size);
    let store = tokio::task::spawn_blocking(move || Store::open(dir, max)).await??;
    let (cas, ac) = store.counts();
    eprintln!(
        "[bazbuck-local] indexed {cas} blobs + {ac} actions, {} MiB of {} MiB, in {:?}",
        store.used() >> 20,
        a.max_size >> 20,
        t.elapsed()
    );
    tokio::spawn(store.clone().run_evictor());
    tokio::spawn(bazbuck_local::prune::serve(
        store.clone(),
        Duration::from_secs(1),
    ));

    let stats = Arc::new(RpcStats::default());
    let listener = tokio::net::TcpListener::bind(a.listen)
        .await
        .with_context(|| format!("bind {} (another cache already running?)", a.listen))?;
    let addr = listener.local_addr()?;
    let svc = Arc::new(Cache::new(store.clone(), stats.clone(), a.cfg));
    let server = tokio::spawn(h2::serve(listener, svc, shutdown(), Duration::from_secs(5)));
    h2::self_check(addr, Duration::from_secs(30)).await?;
    eprintln!("[bazbuck-local] serving grpc://{addr} ({:?})", a.cfg);

    tokio::spawn(stats_line(store.clone(), stats.clone()));
    server.await?;
    // Write-behind: acknowledged small blobs still in RAM go to disk now.
    tokio::task::spawn_blocking(move || store.flush()).await?;
    eprintln!("[bazbuck-local] shut down; {}", stats.report());
    Ok(())
}

/// Resolves on Ctrl-C, or SIGTERM (launchd/systemd stop) on unix.
async fn shutdown() {
    let (tx, mut rx) = tokio::sync::mpsc::channel::<()>(2);
    let t = tx.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = t.send(()).await;
    });
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::spawn(async move {
                term.recv().await;
                let _ = tx.send(()).await;
            });
        }
    }
    rx.recv().await;
}

/// One line a minute, only when something happened.
async fn stats_line(store: Arc<Store>, s: Arc<RpcStats>) {
    let mut last = String::new();
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        let line = format!(
            "ac hit {} miss {} dropped {} | read {} blobs {} MiB | wrote {} MiB | used {} MiB evicted {}",
            s.ac_hits.load(Relaxed),
            s.ac_misses.load(Relaxed),
            s.ac_unservable.load(Relaxed),
            s.blobs_read.load(Relaxed),
            s.bytes_read.load(Relaxed) >> 20,
            s.bytes_written.load(Relaxed) >> 20,
            store.used() >> 20,
            store.stats.evicted.load(Relaxed),
        );
        if line != last {
            eprintln!("[bazbuck-local] {line}");
            last = line;
        }
    }
}
