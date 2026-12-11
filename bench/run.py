#!/usr/bin/env python3
"""A/B bench (buck2 only): buck2 against a localhost REAPI cache (bazel-remote or bazbuck-local).

Each config is a (n actions, bytes per output) point on the synthetic tree in
bench/tree. Per config: one cold build (misses + uploads), then R warm builds
after `buck2 clean` in two arms:
  none - `-M none`: AC lookups only, no blob downloads
  all  - `-M all`:  every output downloaded into buck-out
The count ladder (fixed size, growing n) gives per-action slope and per-build
intercept; the bytes ladder gives throughput. Every warm build must be 100%
cache hits or the run aborts - a partial hit measures the wrong thing.

Usage: bench/run.py SERVER [--reps R] [--quick]
  SERVER: bazel-remote | bazbuck-local (built with `cargo build --release`)
  BAZBUCK_LOCAL_ARGS: extra bazbuck-local flags, for A/B runs (e.g. "--chunk 4M")
  BAZBUCK_LOCAL_BIN: binary to run instead of target/release/bazbuck-local (A/B builds)
  BUCK2_RE_EXTRA: extra [buck2_re_client] lines, `;`-separated, to A/B buck2's
    own client settings (e.g. "max_concurrency_per_connection = 4")
"""

import argparse
import json
import os
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC_TREE = ROOT / "tree"
TREE = SRC_TREE  # replaced by a scratch copy in main()
ISO = "bench"
PORT = 9192
OUT_DIR = Path.home() / "data" / "bazbuck-local-bench"

COUNT_LADDER = [(100, 4096), (400, 4096), (1600, 4096)]
BYTES_LADDER = [(32, 1 << 20), (32, 16 << 20)]


def server_cmd(kind: str, store: Path) -> list[str]:
    if kind == "bazel-remote":
        return [
            "bazel-remote",
            f"--dir={store}",
            "--max_size=50",
            f"--grpc_address=127.0.0.1:{PORT}",
            f"--http_address=127.0.0.1:{PORT + 1}",
        ]
    if kind == "bazbuck-local":
        default = ROOT.parent / "target" / "release" / "bazbuck-local"
        exe = os.environ.get("BAZBUCK_LOCAL_BIN", str(default))
        extra = os.environ.get("BAZBUCK_LOCAL_ARGS", "").split()
        return [
            str(exe),
            "--listen",
            f"127.0.0.1:{PORT}",
            "--dir",
            str(store),
            "--max-size",
            "50G",
            *extra,
        ]
    sys.exit(f"unknown server {kind!r}: expected bazel-remote or bazbuck-local")


def wait_port(
    port: int, srv: subprocess.Popen, log: Path, budget: float = 15.0
) -> None:
    deadline = time.monotonic() + budget
    while time.monotonic() < deadline:
        if srv.poll() is not None:
            sys.exit(
                f"server exited ({srv.returncode}) before listening; log tail:\n{log.read_text()[-2000:]}"
            )
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return
        time.sleep(0.05)
    sys.exit(f"server never listened on 127.0.0.1:{port} within {budget}s")


def proc_stats(pid: int) -> dict:
    out = subprocess.run(
        ["ps", "-o", "rss=,time=", "-p", str(pid)], capture_output=True, text=True
    ).stdout.split()
    if len(out) < 2:
        return {}
    cpu = 0.0
    for part in out[1].split(":"):
        cpu = cpu * 60 + float(part)
    return {"rss_mib": int(out[0]) / 1024, "cpu_s": cpu}


def buck2(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["buck2", "--isolation-dir", ISO, *args],
        cwd=TREE,
        capture_output=True,
        text=True,
    )


def build(n: int, size: int, salt: str, mat: str | None) -> tuple[float, str]:
    args = [
        "build",
        "//:all",
        "-c",
        f"bench.n={n}",
        "-c",
        f"bench.size={size}",
        "-c",
        f"bench.salt={salt}",
    ]
    if mat:
        args += ["-M", mat]
    t = time.monotonic()
    r = buck2(*args)
    dt = time.monotonic() - t
    if r.returncode != 0:
        sys.exit(
            f"buck2 build failed (n={n} size={size} salt={salt}):\n{r.stderr[-3000:]}"
        )
    m = re.search(
        r"Commands: (\d+) \(cached: (\d+), remote: (\d+), local: (\d+)\)", r.stderr
    )
    return dt, m.group(0) if m else "?"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("server")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument(
        "--quick", action="store_true", help="smallest count + bytes point only"
    )
    ap.add_argument(
        "--config",
        action="append",
        default=[],
        metavar="N:SIZE",
        help="run only these points",
    )
    a = ap.parse_args()

    global TREE
    work = Path(tempfile.mkdtemp(prefix=f"{a.server}-", dir=os.environ.get("TMPDIR")))
    # Build a scratch copy: a .buckconfig anywhere above bench/tree (bargo
    # writes one at the repo root) would otherwise become the project root.
    TREE = work / "tree"
    shutil.copytree(
        SRC_TREE, TREE, ignore=shutil.ignore_patterns("buck-out", ".buckconfig.local")
    )
    # bazel-remote panics on unknown files in its dir, so the log sits beside the store.
    store = work / "store"
    store.mkdir()
    (TREE / ".buckconfig.local").write_text(
        "[buck2_re_client]\n"
        + "".join(
            f"{k} = grpc://127.0.0.1:{PORT}\n"
            for k in ("action_cache_address", "cas_address", "engine_address")
        )
        + "tls = false\ninstance_name =\n"
        + "".join(
            f"{kv.strip()}\n"
            for kv in os.environ.get("BUCK2_RE_EXTRA", "").split(";")
            if kv.strip()
        )
    )
    log = open(work / "server.log", "w")
    srv = subprocess.Popen(
        server_cmd(a.server, store), stdout=log, stderr=subprocess.STDOUT
    )
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%dT%H%M%S")
    out_path = OUT_DIR / f"{stamp}-{a.server}.jsonl"
    try:
        wait_port(PORT, srv, work / "server.log")
        configs = (
            [COUNT_LADDER[0], BYTES_LADDER[0]]
            if a.quick
            else COUNT_LADDER + BYTES_LADDER
        )
        if a.config:
            configs = [tuple(int(x) for x in c.split(":")) for c in a.config]
        with open(out_path, "w") as out:
            for n, size in configs:
                salt = f"{stamp}-{n}-{size}"
                buck2("clean")
                cold, cmds = build(n, size, salt, "none")
                rec = {
                    "server": a.server,
                    "n": n,
                    "size": size,
                    "cold_s": cold,
                    "cold_cmds": cmds,
                }
                for mat in ("none", "all"):
                    times = []
                    for _ in range(a.reps):
                        buck2("clean")
                        dt, cmds = build(n, size, salt, mat)
                        if f"cached: {n}," not in cmds:
                            sys.exit(
                                f"warm build not 100% cached (n={n} size={size} -M {mat}): {cmds}"
                            )
                        times.append(dt)
                    rec[f"warm_{mat}_s"] = times
                    rec[f"warm_{mat}_median"] = statistics.median(times)
                rec.update(proc_stats(srv.pid))
                out.write(json.dumps(rec) + "\n")
                out.flush()
                print(
                    f"{a.server:12} n={n:5} size={size:>9}  cold {cold:6.2f}s  "
                    f"warm-none {rec['warm_none_median']:6.2f}s  warm-all {rec['warm_all_median']:6.2f}s  "
                    f"rss {rec.get('rss_mib', 0):7.1f}MiB cpu {rec.get('cpu_s', 0):6.1f}s",
                    flush=True,
                )
        summarise(out_path)
    finally:
        srv.send_signal(signal.SIGTERM)
        srv.wait(timeout=10)
        buck2("kill")
        shutil.rmtree(work, ignore_errors=True)
    print(f"results: {out_path}")


def summarise(path: Path) -> None:
    """Least-squares slope (per action) and intercept (per build) over the count ladder."""
    recs = [json.loads(l) for l in open(path)]
    pts = [r for r in recs if r["size"] == COUNT_LADDER[0][1]]
    if len(pts) < 2:
        return
    for arm in ("cold_s", "warm_none_median", "warm_all_median"):
        xs = [r["n"] for r in pts]
        ys = [r[arm] for r in pts]
        mx, my = statistics.mean(xs), statistics.mean(ys)
        slope = sum((x - mx) * (y - my) for x, y in zip(xs, ys)) / sum(
            (x - mx) ** 2 for x in xs
        )
        print(
            f"  {arm:17} slope {slope * 1000:7.3f} ms/action  intercept {my - slope * mx:6.2f} s/build"
        )


if __name__ == "__main__":
    main()
