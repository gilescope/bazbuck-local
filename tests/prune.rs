//! `bazbuck-local prune SIZE`: the store shrinks to SIZE, least recently used
//! first, whether or not a server has it open.

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use bazbuck_local::digest::Dig;
use bazbuck_local::prune;
use bazbuck_local::store::Store;

fn filled(root: &std::path::Path) -> Arc<Store> {
    let s = Store::open(root.to_owned(), 1 << 30).unwrap();
    // Over the small-blob size, so files: a live server's active segment
    // cannot be evicted.
    for i in 0..10u8 {
        let b = vec![i; 300_000];
        s.put(&Dig::of(&b), &b).unwrap();
    }
    s
}

fn prune_cmd(root: &std::path::Path, size: &str) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_bazbuck-local"))
        .args(["prune", size, "--dir"])
        .arg(root)
        .output()
        .unwrap()
}

#[test]
fn prune_shrinks_a_store_no_server_has_open() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("s");
    let s = filled(&root);
    s.flush();
    drop(s);
    let out = prune_cmd(&root, "1M");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("evicted"));
    let s = Store::open(root, 1 << 30).unwrap();
    assert!(s.used() <= 1 << 20, "used {}", s.used());
}

#[test]
fn prune_asks_the_server_that_has_the_store_open() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("s");
    let s = filled(&root);
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let served = s.clone();
    let server = std::thread::spawn(move || {
        rt.block_on(async {
            let serve = prune::serve(served, Duration::from_millis(50));
            let _ = tokio::time::timeout(Duration::from_secs(30), serve).await;
        })
    });
    let out = prune_cmd(&root, "1M");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("evicted"));
    assert!(s.used() <= 1 << 20, "used {}", s.used());
    drop(server);
}
