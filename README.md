# bazbuck-local

A local, cache-only [REAPI](https://github.com/bazelbuild/remote-apis) server for
buck2 and Bazel. It replaces [bazel-remote](https://github.com/buchgr/bazel-remote) when the
build and the cache run on the same machine. CI tests it on Linux and Windows and
cross-builds macOS (hosted macOS runners are scarce); macOS tests run locally.

It serves the RPCs buck2 and Bazel use against a cache-only remote:
`GetCapabilities`, `FindMissingBlobs`, `BatchUpdateBlobs`, `BatchReadBlobs`,
ByteStream `Read`/`Write`/`QueryWriteStatus`, and
`GetActionResult`/`UpdateActionResult`. It has no HTTP
API, no cloud backends, no Execution service and no `GetTree`.

## Install

Download the archive for your platform from
[Releases](https://github.com/gilescope/bazbuck-local/releases): macOS, Linux (static
musl) and Windows, each for x86_64 and arm64. `SHA256SUMS` lists every archive's hash,
and each one carries a build provenance attestation:
`gh attestation verify <archive> -R gilescope/bazbuck-local`. Or build from source with
`cargo install --git https://github.com/gilescope/bazbuck-local --locked`.

## Run

```sh
cargo build --release
target/release/bazbuck-local --listen 127.0.0.1:9092 \
  --dir ~/.cache/bazbuck-local --max-size 50G
```

| flag          | default                 | meaning                                   |
| ------------- | ----------------------- | ----------------------------------------- |
| `--listen`    | `127.0.0.1:9092`        | gRPC address; loopback only (no TLS/auth) |
| `--dir`       | `~/.cache/bazbuck-local` | store directory (created `0700`)          |
| `--max-size`  | `50G`                   | evict least-recently-used above this      |
| `--max-blob`  | `8G`                    | refuse larger uploads                     |
| `--max-batch` | `4M`                    | advertised `max_batch_total_size_bytes`   |
| `--chunk`     | `1M`                    | ByteStream read chunk                     |

### Prune

```sh
bazbuck-local prune 300G
```

Evicts least recently used entries until the store holds 300 GiB, then
exits. A store has one owning process (`lock` in the store), so when a
server has it open, `prune` asks the server to do it. `--max-size` still
holds afterwards, so a store pruned below it grows back.

## Wire buck2

`.buckconfig.local`:

```ini
[buck2_re_client]
action_cache_address = grpc://127.0.0.1:9092
cas_address = grpc://127.0.0.1:9092
# Required even for cache-only; never dialled for execution.
engine_address = grpc://127.0.0.1:9092
tls = false
instance_name =
```

An execution platform with local execution and a read+write remote cache
([`bench/tree/platforms`](bench/tree/platforms) has one to copy):

```python
CommandExecutorConfig(
    local_enabled = True,
    remote_enabled = False,      # no remote execution
    remote_cache_enabled = True,
    allow_cache_uploads = True,  # misses run locally and upload
)
```

## Wire Bazel

```sh
bazel build --remote_cache=grpc://127.0.0.1:9092 //...
```

Tested by hand with Bazel 7.6 (no automated Bazel test yet): clean then rebuild is all remote cache hits, with full and
`--remote_download_minimal` downloads. Bazel uploads every blob by ByteStream, even
small ones, so it makes more calls than buck2 for the same build. Remote execution,
the remote downloader and compression are not served.

## Design

- **Index in memory.** `FindMissingBlobs` and cache-hit validation never touch the disk.
- **Hand-written HTTP/2 and protobuf; three runtime dependencies** (tokio, sha2,
  and jemalloc off Windows; 19 crates in all on macOS, no proc-macros). The server
  speaks just the HTTP/2 that gRPC over loopback needs: no TLS, no push, no priorities. Requests are decoded in place, so
  blob bytes go from the frame to the hasher and the store with no copy, and an
  ActionResult is stored as the exact bytes buck2 sent. Tests drive it with tonic,
  the client stack buck2 uses.
- **Small blobs (≤ 256 KiB) go to append-only segments** (`seg/<id>`, 64 MiB each),
  large ones to `cas/<hh>/<hex>` and `ac/<hh>/<hex>`. A file per small blob cost ~150 µs
  of kernel time per upload on APFS (create, write, rename, close); a segment append
  is one `write` per batch, and reads are `pread` on a held descriptor.
- **Small uploads are write-behind.** Verified, indexed, acknowledged, then appended by
  a writer thread; until then reads are served from RAM. Queued bytes are capped at
  256 MiB, after which uploads wait. A crash loses only queued blobs, and a cache hit
  whose blob is gone is already reported as a miss.
- **LRU eviction** to 90% of `--max-size` once usage passes it. Reads and writes
  count as use. `FindMissingBlobs` doesn't: buck2 probes inputs it may never read.
  Recency is not persisted, so after a restart it starts from file mtimes. Segments
  are evicted whole, oldest first; entries used since a segment filled are copied
  forward (up to half the segment), so hot blobs survive.
- **A cache hit promises the whole closure.** `GetActionResult` checks that every
  output file, stdout/stderr, Tree and file inside each Tree is present, then marks
  them all as used. buck2 may download them much later (deferred materialization). An
  entry with a missing blob is dropped and reported as a miss, so the action re-runs
  and re-uploads.
- **Every upload is verified.** Content is hashed before it is committed. ByteStream
  writes must be contiguous, exact-size and finished, or nothing is stored.
- **Visible writes survive a crash, but are not durable.** Files go tmp → rename;
  segment records carry a checksum, and a torn tail is truncated at startup. There is
  no fsync. A power cut can lose the last few writes, never serve a corrupt one.
- **Digests have one spelling.** Uppercase hex is accepted and lowercased at the door.
  APFS and NTFS would otherwise see `AB..` and `ab..` as one file, while ext4 sees two.

### Copy-on-write

buck2's OSS client always moves blob bytes over TCP gRPC into `buck-out`. It has no
Unix socket, and its shared-CAS reflink path is only in Meta's internal build
(`fbcode_build`). A server can't make buck2 clone files, so bazbuck-local doesn't try.
The gains come from the server side: no per-request disk probes, no GC, and hashing
only data it is about to store.

## Bench

```sh
bench/run.py bazel-remote   # baseline
bench/run.py bazbuck-local    # needs cargo build --release
```

The synthetic tree is in [`bench/tree`](bench/tree): N actions, each writing SIZE bytes.
Each server gets a cold build, then warm builds after `buck2 clean` with `-M none`
(cache lookups only) and `-M all` (every output downloaded). A warm build must be 100%
cache hits or the run aborts. A ladder over N gives the per-action slope and the
per-build intercept. Results go to `~/data/bazbuck-local-bench/`.

Results on an M-series Mac, bazel-remote 2.6.4, medians of 5 (2026-12-11):

| arm                         | bazel-remote | bazbuck-local |
| --------------------------- | ------------ | ----------- |
| cold, per action            | 18.9 ms      | 2.4 ms      |
| cold, n=1600                | 30.2 s       | 4.3 s       |
| warm `-M none`, per action  | 0.06 ms      | 0.06 ms     |
| warm `-M all`, per action   | 2.3 ms       | 2.5 ms      |
| warm `-M all`, 32 × 16 MiB  | 1.75 s       | 1.34 s      |
| server CPU, whole ladder    | 54.8 s       | 24.6 s      |
| server RSS, after n=1600    | 477 MiB      | 17 MiB      |

- The win is on uploads: bazel-remote spends most of a cold build on the cache, not
  the actions.
- Warm builds are bound by buck2, not the server (1600 actions, daemon already up):
  - `-M none` takes 0.15 s. The ~0.5 s per-build constant in the table is buck2
    starting its daemon after `buck2 clean`.
  - `-M all` takes ~2.9 s. A profile of the buck2 daemon shows it in `open`/`write`,
    creating one file per output in `buck-out` from its own download code. Server
    handler time adds up to about a third of the wall time.
  - buck2 sends one `BatchReadBlobs` per file, never batching across actions, so
    server latency per request matters. Work under 64 KiB runs inline rather than on
    tokio's blocking pool, which halved the server's handler time (3.2 s → 1.2 s
    total) but left wall time unchanged.
  - Further warm-build gains need a client change: buck2 would have to create fewer
    files, or clone them from a local store.
- Small-blob segments + write-behind (serial 4 KiB `BatchUpdateBlobs`, buck2-shaped
  client): 206 → 78 µs p50, server CPU for 20k mixed RPCs 1.26 → 0.65 s.
- Transport floor, tonic client over loopback: raw TCP 18 µs, hand-rolled HTTP/2
  server 40 µs, hyper 46 µs, tonic 48 µs. The rest is buck2's client side.
- Hand-written HTTP/2 + protobuf vs tonic + prost (separate server process,
  buck2-shaped client, 20k mixed RPCs): p50 51-52 µs vs 56-57 µs, small upload
  66 vs 80 µs, server user CPU 0.14 vs 0.37 s. Binary 3.7 → 1.5 MB. 32 × 16 MiB
  warm `-M all`: 1.66 → 1.28 s, server CPU 5.2 → 2.3 s (with sha2 0.11's hardware
  SHA-256, 5.5× faster hashing on Apple silicon).
  `TCP_NODELAY` (buck2 leaves it off) made no measurable difference.
- Large blobs (`RTT_BIG` in `examples/rtt.rs`, server only): download 5.5 GB/s per
  connection, upload 2.2 GB/s (SHA-256 bound). Raw loopback TCP does 15-17 GB/s on
  one connection (`floor bulk`); two connections reach 7.8 GB/s, so the
  per-connection limit is buck2's 16 KiB HTTP/2 frames, which it doesn't expose.
  - Writing 256 KiB at a time instead of a whole send window: 2.7 → 5.4 GB/s with
    an 8 MiB client window. `writev` from the reply buffers: server user CPU -43%.
  - Recycled buffers (`src/pool.rs`): peak RSS on a 2 GiB transfer 290 → ~75 MiB,
    upload 1.39 → 1.88 GB/s (fewer page faults). Hashing alongside the file write
    instead of before it: 1.85 → 2.21 GB/s.
- Allocators (2 GiB transfers, then 25 s idle): same throughput and small-RPC
  latency for all; idle RSS system 73, jemalloc 34, rusty_alloc 43, mimalloc 90 MiB
  (macOS). jemalloc it is, everywhere but Windows (tikv-jemallocator has no MSVC
  support); cross-compiling for Linux from a Mac now needs a Linux C compiler.
- buck2's `max_concurrency_per_connection = 1` (one call per connection): 4 × 512 MiB
  warm `-M all` 2.60 → 2.12 s, but 32 × 16 MiB 1.01 → 1.74 s. Default kept.
- Tried and rejected, because there was no measurable gain: 4 MiB read chunks, a
  16 MiB batch limit, more read-ahead per stream, and 16 MiB HTTP/2 receive windows.

## Release

CI cannot run the tests on macOS (it only cross-builds there), so a release starts
on a Mac:

1. On a Mac, at the commit to release: `cargo test --locked` passes.
2. Bump `version` in `Cargo.toml` and merge it.
3. Tag that commit `v<version>` and push the tag. The `release` workflow builds the six
   archives and publishes them; it refuses a tag that does not match `Cargo.toml`.

## Provenance

The store and RPC layer started as a copy of
[rebuck2](https://github.com/gilescope/rebuck)'s driver store and REAPI surface,
specialised here for one long-running local daemon. No code is shared with rebuck2.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
