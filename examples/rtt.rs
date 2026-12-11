//! Serial round-trip latency against a running server - the floor a
//! dependency chain pays per lookup. `cargo run --release --example rtt -- ADDR [N]`
//!
//! The channel is built the way buck2's OSS client builds it
//! (`remote_execution/oss/re_grpc/src/pool.rs`): its own `HttpConnector`,
//! which leaves TCP_NODELAY off, and a lazy connect. `RTT_NODELAY=1` turns
//! nodelay on to show what Nagle costs. `RTT_ONLY=i` runs one probe.
//! `RTT_BIG=MiB` instead streams one blob of that size up and down
//! (ByteStream, 4 MiB upload chunks as buck2 sends them) and prints MB/s;
//! `RTT_PAR=n` runs n such blobs at once on the one channel, as buck2 would;
//! `RTT_REPS=n` downloads each n times (for profiling the send path);
//! `RTT_WINDOW_MIB=w` raises the client's receive windows above hyper's defaults.

use std::time::Instant;

use bazbuck_local::digest::Dig;
use bazel_remote_apis::build::bazel::remote::execution::v2 as re;
use bazel_remote_apis::google::bytestream as bs;

fn pct(v: &mut [u128], p: usize) -> f64 {
    v.sort_unstable();
    let i = (v.len() - 1) * p / 100;
    v[i] as f64 / 1e3 // display only: ns -> us
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let addr = args.next().unwrap_or_else(|| "127.0.0.1:9192".into());
    let n: usize = args.next().map(|s| s.parse()).transpose()?.unwrap_or(5000);
    let mut ep = tonic::transport::Channel::from_shared(format!("http://{addr}"))?;
    // Not buck2-shaped: shows what the client's own windows cost.
    if let Some(mib) = std::env::var("RTT_WINDOW_MIB")
        .ok()
        .and_then(|v| v.parse::<u32>().ok())
    {
        ep = ep
            .initial_stream_window_size(mib << 20)
            .initial_connection_window_size(4 * (mib << 20));
    }
    let ch = ep.connect().await?;
    if let Some(mib) = std::env::var("RTT_BIG")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
    {
        let par: usize = std::env::var("RTT_PAR")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(1);
        let tasks: Vec<_> = (0..par)
            .map(|_| tokio::spawn(big(ch.clone(), mib << 20)))
            .collect();
        for t in tasks {
            t.await?.map_err(|e| e.to_string())?;
        }
        return Ok(());
    }
    let mut caps = re::capabilities_client::CapabilitiesClient::new(ch.clone());
    let mut ac = re::action_cache_client::ActionCacheClient::new(ch.clone());
    let mut cas = re::content_addressable_storage_client::ContentAddressableStorageClient::new(ch);
    let miss = Dig::of(b"rtt-probe-never-stored");
    let d = re::Digest {
        hash: miss.key.hex(),
        size_bytes: 22,
    };
    // Per-run salt: a rerun must store fresh blobs, not hit dedupe.
    let salt = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let mut blob = vec![7u8; 4096];
    blob[8..24].copy_from_slice(&salt.to_le_bytes());
    let only: Option<usize> = std::env::var("RTT_ONLY").ok().and_then(|v| v.parse().ok());
    for (name, i) in [
        ("GetCapabilities", 0),
        ("GetActionResult miss", 1),
        ("FindMissingBlobs x1", 2),
        ("BatchUpdateBlobs 4KiB", 3),
    ] {
        if only.is_some_and(|o| o != i) {
            continue;
        }
        let mut v = Vec::with_capacity(n);
        for k in 0..n {
            let t = Instant::now();
            match i {
                0 => drop(
                    caps.get_capabilities(re::GetCapabilitiesRequest::default())
                        .await?,
                ),
                1 => drop(
                    ac.get_action_result(re::GetActionResultRequest {
                        action_digest: Some(d.clone()),
                        ..Default::default()
                    })
                    .await,
                ),
                2 => drop(
                    cas.find_missing_blobs(re::FindMissingBlobsRequest {
                        blob_digests: vec![d.clone()],
                        ..Default::default()
                    })
                    .await?,
                ),
                _ => {
                    // Fresh content each call: measures a real store, not a dedupe hit.
                    let mut b = blob.clone();
                    b[..8].copy_from_slice(&u64::try_from(k)?.to_le_bytes());
                    let bd = Dig::of(&b);
                    let r = re::batch_update_blobs_request::Request {
                        digest: Some(re::Digest {
                            hash: bd.key.hex(),
                            size_bytes: 4096,
                        }),
                        data: b,
                        compressor: 0,
                    };
                    drop(
                        cas.batch_update_blobs(re::BatchUpdateBlobsRequest {
                            requests: vec![r],
                            ..Default::default()
                        })
                        .await?,
                    );
                }
            }
            v.push(t.elapsed().as_nanos());
        }
        println!(
            "{name:24} p50 {:7.1} us  p90 {:7.1} us  p99 {:7.1} us",
            pct(&mut v, 50),
            pct(&mut v, 90),
            pct(&mut v, 99)
        );
    }
    Ok(())
}

/// One `size`-byte blob up (ByteStream Write) and back down (Read), discarded.
async fn big(
    ch: tonic::transport::Channel,
    size: usize,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let salt = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let mut blob = vec![0u8; size];
    for (i, b) in blob.iter_mut().enumerate() {
        *b = u8::try_from(i % 251)?; // incompressible enough, cheap to make
    }
    blob[..16].copy_from_slice(&salt.to_le_bytes());
    let d = Dig::of(&blob);
    let hash = d.key.hex();
    let mut client =
        bs::byte_stream_client::ByteStreamClient::new(ch).max_decoding_message_size(64 << 20);
    let chunk = 4 << 20;
    let reqs: Vec<_> = blob
        .chunks(chunk)
        .enumerate()
        .map(|(i, c)| bs::WriteRequest {
            resource_name: format!("uploads/x/blobs/{hash}/{size}"),
            write_offset: i64::try_from(i * chunk).unwrap(),
            finish_write: (i + 1) * chunk >= size,
            data: c.to_vec(),
        })
        .collect();
    drop(blob);
    let t = Instant::now();
    client.write(tokio_stream::iter(reqs)).await?;
    let up = t.elapsed().as_secs_f64();
    let reps: u32 = std::env::var("RTT_REPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1);
    let t = Instant::now();
    for _ in 0..reps {
        let mut got = 0;
        let mut s = client
            .read(bs::ReadRequest {
                resource_name: format!("blobs/{hash}/{size}"),
                read_offset: 0,
                read_limit: 0,
            })
            .await?
            .into_inner();
        while let Some(m) = s.message().await? {
            got += m.data.len();
        }
        assert_eq!(got, size);
    }
    let down = t.elapsed().as_secs_f64() / f64::from(reps);
    let mb = size as f64 / 1e6; // display only
    println!(
        "ByteStream {} MiB  up {:6.0} MB/s  down {:6.0} MB/s",
        size >> 20,
        mb / up,
        mb / down
    );
    Ok(())
}
