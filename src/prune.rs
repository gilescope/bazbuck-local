//! `bazbuck-local prune SIZE`: shrinks a store to SIZE, least recently used
//! first. A store no server owns is pruned in place; one a server owns is
//! pruned by the server, asked through a file in the store: only its owner
//! may evict (see [`crate::store::LOCK`]).

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::{Context, Result};
use crate::store::Store;
use crate::{bail, parse_size};

/// Holds the size asked for, until the server has pruned to it.
const REQUEST: &str = "prune.request";
/// What the server did, written before it removes [`REQUEST`].
const REPORT: &str = "prune.report";

/// How long `prune` waits for a server: evicting 400 GiB took 40 s.
const WAIT: Duration = Duration::from_secs(30 * 60);

/// The line `prune` prints.
fn report(store: &Store, (entries, bytes): (u64, u64)) -> String {
    format!(
        "evicted {entries} entries, {} MiB; {} MiB left",
        bytes >> 20,
        store.used() >> 20
    )
}

/// Prunes the store at `dir` to `size` bytes and says what went.
pub fn prune(dir: &Path, size: u64) -> Result<String> {
    match Store::open(dir.to_owned(), u64::MAX) {
        Ok(store) => {
            let freed = store.evict_to(size);
            store.flush();
            Ok(report(&store, freed))
        }
        // Owned by a running server: it prunes.
        Err(e) if e.to_string().contains("in use") => ask(dir, size),
        Err(e) => Err(e),
    }
}

/// Asks the server owning `dir` to prune it to `size`, and waits.
fn ask(dir: &Path, size: u64) -> Result<String> {
    let (request, report) = (dir.join(REQUEST), dir.join(REPORT));
    let _ = fs::remove_file(&report);
    let tmp = dir.join(format!("{REQUEST}.{}", std::process::id()));
    fs::write(&tmp, size.to_string()).with_context(|| format!("write {}", tmp.display()))?;
    fs::rename(&tmp, &request).with_context(|| format!("write {}", request.display()))?;
    let start = Instant::now();
    while request.exists() {
        if start.elapsed() > WAIT {
            bail!(
                "the server owning {} did not prune within {WAIT:?}: is it a bazbuck-local \
                 older than `prune`? Restart it, or stop it and prune again",
                dir.display()
            );
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    fs::read_to_string(&report).with_context(|| format!("read {}", report.display()))
}

/// Serves [`ask`]: looks for a request every `every`, for ever.
pub async fn serve(store: Arc<Store>, every: Duration) {
    let request = store.root().join(REQUEST);
    loop {
        tokio::time::sleep(every).await;
        let Ok(asked) = fs::read_to_string(&request) else {
            continue;
        };
        let line = match parse_size(&asked) {
            Some(size) => {
                let s = store.clone();
                match tokio::task::spawn_blocking(move || s.evict_to(size)).await {
                    Ok(freed) => report(&store, freed),
                    Err(e) => format!("error: pruning failed: {e}"),
                }
            }
            None => format!("error: {asked:?} is not a size"),
        };
        eprintln!("[bazbuck-local] prune to {}: {line}", asked.trim());
        let _ = fs::write(store.root().join(REPORT), &line);
        let _ = fs::remove_file(&request);
    }
}
