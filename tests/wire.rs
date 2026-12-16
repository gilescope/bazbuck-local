//! Over-the-wire tests: tonic - the client stack buck2 uses - against our
//! hand-written HTTP/2 server on an ephemeral port. The transport (framing,
//! flow control, message limits, streaming) is its own failure surface.

use std::sync::Arc;

use bazbuck_local::digest::Dig;
use bazbuck_local::h2;
use bazbuck_local::rpc::{Cache, Config, RpcStats};
use bazbuck_local::store::Store;
use bazel_remote_apis::build::bazel::remote::execution::v2 as re;
use bazel_remote_apis::google::bytestream as bs;
use tonic::transport::Channel;

struct Rig {
    _dir: tempfile::TempDir,
    addr: std::net::SocketAddr,
    store: Arc<Store>,
    ch: Channel,
}

async fn rig(max: u64) -> Rig {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path().join("s"), max).unwrap();
    rig_on(dir, store).await
}

async fn rig_on(dir: tempfile::TempDir, store: Arc<Store>) -> Rig {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = Cache::new(
        store.clone(),
        Arc::new(RpcStats::default()),
        Config::default(),
    );
    let never = std::future::pending();
    tokio::spawn(h2::serve(
        listener,
        Arc::new(svc),
        never,
        std::time::Duration::ZERO,
    ));
    h2::self_check(addr, std::time::Duration::from_secs(10))
        .await
        .unwrap();
    let ch = Channel::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    Rig {
        _dir: dir,
        addr,
        store,
        ch,
    }
}

fn rd(d: &Dig) -> re::Digest {
    re::Digest {
        hash: d.key.hex(),
        size_bytes: i64::try_from(d.size).unwrap(),
    }
}

fn cas(
    r: &Rig,
) -> re::content_addressable_storage_client::ContentAddressableStorageClient<Channel> {
    re::content_addressable_storage_client::ContentAddressableStorageClient::new(r.ch.clone())
        .max_decoding_message_size(usize::MAX)
        .max_encoding_message_size(usize::MAX)
}

fn ac(r: &Rig) -> re::action_cache_client::ActionCacheClient<Channel> {
    re::action_cache_client::ActionCacheClient::new(r.ch.clone())
}

fn bytestream(r: &Rig) -> bs::byte_stream_client::ByteStreamClient<Channel> {
    bs::byte_stream_client::ByteStreamClient::new(r.ch.clone())
}

async fn batch_put(r: &Rig, blobs: &[&[u8]]) -> Vec<i32> {
    let requests = blobs
        .iter()
        .map(|b| re::batch_update_blobs_request::Request {
            digest: Some(rd(&Dig::of(b))),
            data: b.to_vec(),
            compressor: 0,
        })
        .collect();
    cas(r)
        .batch_update_blobs(re::BatchUpdateBlobsRequest {
            requests,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .responses
        .into_iter()
        .map(|x| x.status.unwrap().code)
        .collect()
}

#[tokio::test]
async fn find_missing_normalises_uppercase_digests() {
    let r = rig(1 << 30).await;
    assert_eq!(batch_put(&r, &[b"abc"]).await, [0]);
    let mut up = rd(&Dig::of(b"abc"));
    up.hash = up.hash.to_ascii_uppercase();
    let absent = rd(&Dig::of(b"absent"));
    let missing = cas(&r)
        .find_missing_blobs(re::FindMissingBlobsRequest {
            blob_digests: vec![up, absent.clone()],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .missing_blob_digests;
    assert_eq!(missing, [absent]);
}

#[tokio::test]
async fn batch_update_reports_a_lying_digest_per_entry() {
    let r = rig(1 << 30).await;
    let requests = vec![
        re::batch_update_blobs_request::Request {
            digest: Some(rd(&Dig::of(b"declared"))),
            data: b"actual".to_vec(),
            compressor: 0,
        },
        re::batch_update_blobs_request::Request {
            digest: Some(rd(&Dig::of(b"fine"))),
            data: b"fine".to_vec(),
            compressor: 0,
        },
    ];
    let codes: Vec<i32> = cas(&r)
        .batch_update_blobs(re::BatchUpdateBlobsRequest {
            requests,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .responses
        .into_iter()
        .map(|x| x.status.unwrap().code)
        .collect();
    assert_eq!(codes, [i32::from(tonic::Code::InvalidArgument), 0]);
}

/// A full batch (exactly the advertised limit, split over entries) plus
/// protobuf framing must decode server-side and encode on the way back.
#[tokio::test]
async fn batch_at_the_advertised_limit_round_trips() {
    let r = rig(1 << 30).await;
    let limit = usize::try_from(Config::default().max_batch).unwrap();
    let blobs: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; limit / 4]).collect();
    let refs: Vec<&[u8]> = blobs.iter().map(Vec::as_slice).collect();
    assert_eq!(batch_put(&r, &refs).await, [0, 0, 0, 0]);
    let got = cas(&r)
        .batch_read_blobs(re::BatchReadBlobsRequest {
            digests: blobs.iter().map(|b| rd(&Dig::of(b))).collect(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .responses;
    for (resp, b) in got.iter().zip(&blobs) {
        assert_eq!(resp.status.as_ref().unwrap().code, 0);
        assert_eq!(&resp.data, b);
    }
}

#[tokio::test]
async fn batch_read_over_the_limit_is_refused() {
    let r = rig(1 << 30).await;
    let big = Dig {
        size: Config::default().max_batch + 1,
        ..Dig::of(b"x")
    };
    let err = cas(&r)
        .batch_read_blobs(re::BatchReadBlobsRequest {
            digests: vec![rd(&big)],
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument);
}

fn write_reqs(d: &Dig, data: &[u8], chunk: usize, skew: i64) -> Vec<bs::WriteRequest> {
    let name = format!("uploads/u-1/blobs/{}/{}", d.key.hex(), d.size);
    let n = data.chunks(chunk).count();
    data.chunks(chunk)
        .enumerate()
        .map(|(i, c)| bs::WriteRequest {
            resource_name: if i == 0 { name.clone() } else { String::new() },
            write_offset: i64::try_from(i * chunk).unwrap() + if i == 1 { skew } else { 0 },
            finish_write: i + 1 == n,
            data: c.to_vec(),
        })
        .collect()
}

/// Larger than a batch: must stream through ByteStream, and read back with
/// offset/limit honoured.
#[tokio::test]
async fn bytestream_round_trips_a_blob_larger_than_a_batch() {
    let r = rig(1 << 30).await;
    let data: Vec<u8> = (0..6u32 << 20)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    let d = Dig::of(&data);
    let resp = bytestream(&r)
        .write(tokio_stream::iter(write_reqs(&d, &data, 1 << 20, 0)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(resp.committed_size, i64::try_from(d.size).unwrap());
    assert!(r.store.has(&d));

    let mut s = bytestream(&r)
        .read(bs::ReadRequest {
            resource_name: format!("blobs/{}/{}", d.key.hex(), d.size),
            read_offset: 1000,
            read_limit: 3 << 20,
        })
        .await
        .unwrap()
        .into_inner();
    let mut got = Vec::new();
    while let Some(m) = s.message().await.unwrap() {
        got.extend_from_slice(&m.data);
    }
    assert_eq!(got, data[1000..1000 + (3 << 20)]);
}

#[tokio::test]
async fn bytestream_refuses_non_contiguous_offsets_and_leaves_no_blob() {
    let r = rig(1 << 30).await;
    let data = vec![9u8; 3 << 20];
    let d = Dig::of(&data);
    let err = bytestream(&r)
        .write(tokio_stream::iter(write_reqs(&d, &data, 1 << 20, 7)))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");
    assert!(err.message().contains("expected 1048576"), "{err}");
    assert!(!r.store.has(&d));
}

#[tokio::test]
async fn bytestream_read_of_a_missing_blob_is_not_found() {
    let r = rig(1 << 30).await;
    let d = Dig::of(b"nope");
    let err = bytestream(&r)
        .read(bs::ReadRequest {
            resource_name: format!("blobs/{}/{}", d.key.hex(), d.size),
            read_offset: 0,
            read_limit: 0,
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
}

fn action_result(out: &Dig) -> re::ActionResult {
    re::ActionResult {
        output_files: vec![re::OutputFile {
            path: "out".into(),
            digest: Some(rd(out)),
            ..Default::default()
        }],
        execution_metadata: Some(Default::default()),
        ..Default::default()
    }
}

async fn ac_lookup(r: &Rig, action: &Dig) -> Result<re::ActionResult, tonic::Status> {
    ac(r)
        .get_action_result(re::GetActionResultRequest {
            action_digest: Some(rd(action)),
            ..Default::default()
        })
        .await
        .map(|x| x.into_inner())
}

#[tokio::test]
async fn ac_hit_requires_and_refreshes_its_closure() {
    let r = rig(1 << 30).await;
    let out = Dig::of(b"output");
    let action = Dig::of(b"action");
    batch_put(&r, &[b"output"]).await;
    ac(&r)
        .update_action_result(re::UpdateActionResultRequest {
            action_digest: Some(rd(&action)),
            action_result: Some(action_result(&out)),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(ac_lookup(&r, &action).await.unwrap(), action_result(&out));
}

/// buck2 uploads only the outputs `FindMissingBlobs` says are missing, so an
/// output identical to an older build's is not sent again. Writing the
/// result must make that old copy as recent as the result, or eviction takes
/// it first and the result is dropped at its next lookup.
#[tokio::test]
async fn ac_write_refreshes_outputs_it_did_not_upload() {
    // Above the segment threshold: each blob is its own file, evicted alone.
    let blob = |i: u8| vec![i; 300 << 10];
    let r = rig(5 * (300 << 10) - 1).await;
    let old = Dig::of(&blob(0));
    batch_put(&r, &[&blob(0), &blob(1), &blob(2)]).await;
    let missing = cas(&r)
        .find_missing_blobs(re::FindMissingBlobsRequest {
            blob_digests: vec![rd(&old)],
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .missing_blob_digests;
    assert!(missing.is_empty(), "present, so buck2 does not upload it");
    let action = Dig::of(b"action");
    ac(&r)
        .update_action_result(re::UpdateActionResultRequest {
            action_digest: Some(rd(&action)),
            action_result: Some(action_result(&old)),
            ..Default::default()
        })
        .await
        .unwrap();
    batch_put(&r, &[&blob(3), &blob(4)]).await;
    r.store.evict();
    assert_eq!(ac_lookup(&r, &action).await.unwrap(), action_result(&old));
    assert!(
        !r.store.has(&Dig::of(&blob(1))),
        "the least recently used blob goes"
    );
}

/// A result's files were made recent when it was written or last hit:
/// another hit soon after, with nothing removed since, need not walk them
/// again. A result can name thousands of files.
#[tokio::test]
async fn ac_hits_soon_after_do_not_touch_the_closure_again() {
    let r = rig(1 << 30).await;
    let out = Dig::of(b"output");
    let action = Dig::of(b"action");
    batch_put(&r, &[b"output"]).await;
    ac(&r)
        .update_action_result(re::UpdateActionResultRequest {
            action_digest: Some(rd(&action)),
            action_result: Some(action_result(&out)),
            ..Default::default()
        })
        .await
        .unwrap();
    let touched = || {
        r.store
            .stats
            .touched
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let before = touched();
    for _ in 0..3 {
        assert_eq!(ac_lookup(&r, &action).await.unwrap(), action_result(&out));
    }
    assert_eq!(touched(), before, "hits inside the cool-off touched again");
}

/// Recency is relative: once half the store's size has been written or used
/// since a result's files were made recent, they are no longer safe from
/// the next eviction, and a hit makes them recent again, however soon.
#[tokio::test]
async fn ac_hit_after_much_activity_touches_the_closure_again() {
    let r = rig(2 << 20).await;
    let out = Dig::of(b"output");
    let action = Dig::of(b"action");
    batch_put(&r, &[b"output"]).await;
    ac(&r)
        .update_action_result(re::UpdateActionResultRequest {
            action_digest: Some(rd(&action)),
            action_result: Some(action_result(&out)),
            ..Default::default()
        })
        .await
        .unwrap();
    let touched = || {
        r.store
            .stats
            .touched
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let before = touched();
    let other: Vec<Vec<u8>> = (0..4u8).map(|i| vec![i; 300 << 10]).collect();
    batch_put(&r, &other.iter().map(Vec::as_slice).collect::<Vec<_>>()).await;
    ac_lookup(&r, &action).await.unwrap();
    assert!(
        touched() > before,
        "a hit after 1.2 MB of 2 MB did not touch"
    );
}

/// An entry removed other than by eviction (its file vanished, its write
/// failed): a hit checks its files again, as one may be gone.
#[tokio::test]
async fn ac_hit_after_a_removal_checks_the_closure_again() {
    let r = rig(1 << 30).await;
    // Above the segment threshold, so it has its own file to lose.
    let blob = vec![9u8; 300 << 10];
    let out = Dig::of(&blob);
    let action = Dig::of(b"action");
    batch_put(&r, &[&blob]).await;
    ac(&r)
        .update_action_result(re::UpdateActionResultRequest {
            action_digest: Some(rd(&action)),
            action_result: Some(action_result(&out)),
            ..Default::default()
        })
        .await
        .unwrap();
    ac_lookup(&r, &action).await.unwrap();
    let hex = out.key.hex();
    std::fs::remove_file(r._dir.path().join("s/cas").join(&hex[..2]).join(&hex)).unwrap();
    assert!(r.store.get(&out).unwrap().is_none(), "the store notices");
    let err = ac_lookup(&r, &action).await.unwrap_err();
    assert!(err.message().contains("evicted"), "{err}");
}

/// The output blob vanishes (eviction, disk cleanup) after the AC entry was
/// written: the lookup must miss - and drop the entry - rather than promise
/// a blob buck2 will fail to download.
#[tokio::test]
async fn ac_entry_with_a_lost_output_is_a_miss_and_is_dropped() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("s");
    // Above the segment threshold, so it has its own file to lose.
    let blob = vec![9u8; 300 << 10];
    let out = Dig::of(&blob);
    let action = Dig::of(b"action");
    {
        let s = Store::open(root.clone(), 1 << 30).unwrap();
        s.put(&out, &blob).unwrap();
        s.ac_put(
            &action.key,
            &prost::Message::encode_to_vec(&action_result(&out)),
        )
        .unwrap();
        s.flush();
    }
    // Lose the blob behind the store's back, then reopen (rebuilds the index).
    let hex = out.key.hex();
    std::fs::remove_file(root.join("cas").join(&hex[..2]).join(&hex)).unwrap();
    let store = Store::open(root, 1 << 30).unwrap();
    let r = rig_on(dir, store).await;
    let err = ac_lookup(&r, &action).await.unwrap_err();
    assert_eq!(err.code(), tonic::Code::NotFound);
    assert!(err.message().contains("evicted"), "{err}");
    assert_eq!(
        r.store.counts(),
        (0, 0),
        "unservable AC entry must be dropped"
    );
    let again = ac_lookup(&r, &action).await.unwrap_err();
    assert!(again.message().contains("not cached"), "{again}");
}

// ---------------------------------------------------------- raw HTTP/2 frames

fn frame(ty: u8, flags: u8, stream: u32, payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
    let mut f = len[1..].to_vec();
    f.extend_from_slice(&[ty, flags]);
    f.extend_from_slice(&stream.to_be_bytes());
    f.extend_from_slice(payload);
    f
}

/// A client speaking raw frames: preface + empty SETTINGS, then `frames`.
/// Returns every frame the server sends, as (type, flags, stream, payload),
/// until it closes or goes quiet.
async fn raw_exchange(
    addr: std::net::SocketAddr,
    frames: &[Vec<u8>],
) -> Vec<(u8, u8, u32, Vec<u8>)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut out = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
    out.extend(frame(0x4, 0, 0, &[]));
    for f in frames {
        out.extend_from_slice(f);
    }
    s.write_all(&out).await.unwrap();
    let mut buf = Vec::new();
    let quiet = std::time::Duration::from_millis(300);
    loop {
        let mut chunk = [0u8; 4096];
        match tokio::time::timeout(quiet, s.read(&mut chunk)).await {
            Ok(Ok(n)) if n > 0 => buf.extend_from_slice(&chunk[..n]),
            _ => break,
        }
    }
    let mut got = Vec::new();
    let mut at = 0;
    while buf.len() - at >= 9 {
        let h = &buf[at..at + 9];
        let len = usize::from(h[0]) << 16 | usize::from(h[1]) << 8 | usize::from(h[2]);
        let stream = u32::from_be_bytes([h[5], h[6], h[7], h[8]]);
        got.push((h[3], h[4], stream, buf[at + 9..at + 9 + len].to_vec()));
        at += 9 + len;
    }
    got
}

/// The error code of the server's GOAWAY, if it sent one.
fn goaway(frames: &[(u8, u8, u32, Vec<u8>)]) -> Option<u32> {
    frames
        .iter()
        .find(|f| f.0 == 0x7)
        .map(|f| u32::from_be_bytes(f.3[4..8].try_into().unwrap()))
}

/// HEADERS for `path`: a literal without indexing, no Huffman.
fn request_headers(stream: u32, path: &str, end_stream: bool) -> Vec<u8> {
    let mut block = vec![0x00, 5];
    block.extend_from_slice(b":path");
    block.push(u8::try_from(path.len()).unwrap());
    block.extend_from_slice(path.as_bytes());
    frame(0x1, 0x4 | u8::from(end_stream), stream, &block)
}

#[tokio::test]
async fn protocol_violations_get_a_goaway_with_the_rfc_code() {
    let r = rig(1 << 30).await;
    let cases: [(&str, Vec<u8>, u32); 5] = [
        ("RST_STREAM on stream 0", frame(0x3, 0, 0, &[0; 4]), 0x1),
        ("RST_STREAM of 3 bytes", frame(0x3, 0, 1, &[0; 3]), 0x6),
        (
            "RST_STREAM on an idle stream",
            frame(0x3, 0, 9, &[0; 4]),
            0x1,
        ),
        ("DATA on an idle stream", frame(0x0, 0, 1, b"x"), 0x1),
        (
            "zero WINDOW_UPDATE on a stream",
            frame(0x8, 0, 1, &[0; 4]),
            0x1,
        ),
    ];
    for (what, f, code) in cases {
        let got = raw_exchange(r.addr, &[f]).await;
        assert_eq!(goaway(&got), Some(code), "{what}: {got:?}");
    }
    let overflow = frame(0x8, 0, 0, &0x7fff_ffffu32.to_be_bytes());
    let got = raw_exchange(r.addr, &[overflow]).await;
    assert_eq!(
        goaway(&got),
        Some(0x3),
        "connection window past 2^31-1: {got:?}"
    );
}

/// An unknown method with a request body: answered UNIMPLEMENTED, then reset
/// so the client stops sending instead of stalling on a stream window.
#[tokio::test]
async fn unknown_method_with_a_body_is_answered_then_reset() {
    let r = rig(1 << 30).await;
    let got = raw_exchange(r.addr, &[request_headers(1, "/no.Such/Method", false)]).await;
    assert!(goaway(&got).is_none(), "{got:?}");
    let ended = got.iter().any(|f| f.0 == 0x1 && f.2 == 1 && f.1 & 0x1 != 0);
    assert!(ended, "trailers-only reply expected: {got:?}");
    let reset = got.iter().any(|f| f.0 == 0x3 && f.2 == 1);
    assert!(reset, "RST_STREAM expected after the reply: {got:?}");
}

/// A streaming method that never reads its request: whatever the client
/// sends stays buffered, so only flow control bounds it.
struct Stuck;

impl h2::Service for Stuck {
    type Method = ();

    fn route(&self, _path: &[u8]) -> Option<((), bool)> {
        Some(((), true))
    }

    fn max_message(&self) -> usize {
        64 << 20
    }

    async fn call(self: Arc<Self>, _m: (), body: h2::Body, reply: h2::Reply) {
        let _held = (body, reply);
        std::future::pending::<()>().await;
    }
}

/// Past the 16 MiB stream window the server must reset the stream with
/// FLOW_CONTROL_ERROR instead of buffering what the client keeps sending.
#[tokio::test]
async fn data_past_the_stream_window_is_a_flow_control_error() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(h2::serve(
        listener,
        Arc::new(Stuck),
        std::future::pending(),
        std::time::Duration::ZERO,
    ));
    let mut frames = vec![request_headers(1, "/stuck/Write", false)];
    let mib = vec![0u8; 1 << 20];
    for _ in 0..16 {
        frames.push(frame(0x0, 0, 1, &mib)); // exactly the window: fine
    }
    let within = raw_exchange(addr, &frames).await;
    assert!(
        !within.iter().any(|f| f.0 == 0x3 || f.0 == 0x7),
        "{within:?}"
    );
    frames.push(frame(0x0, 0, 1, b"one byte too many"));
    let got = raw_exchange(addr, &frames).await;
    let reset = got
        .iter()
        .find(|f| f.0 == 0x3 && f.2 == 1)
        .map(|f| u32::from_be_bytes(f.3[..4].try_into().unwrap()));
    assert_eq!(
        reset,
        Some(0x3),
        "RST_STREAM(FLOW_CONTROL_ERROR) expected: {got:?}"
    );
}
