//! Transport floor experiments: how far below tonic's ~46 us round trip can a
//! loopback request go?
//!
//! `cargo run --release --example floor -- tcp`   raw 64-byte TCP ping-pong
//! `cargo run --release --example floor -- h2`    bare hyper HTTP/2 server with a
//!     canned gRPC GetCapabilities reply, measured with the tonic client
//! `cargo run --release --example floor -- ours` bazbuck-local's server (Capabilities)
//! `cargo run --release --example floor -- bulk [CONNS]` raw TCP bulk throughput:
//!     the ceiling any download on CONNS loopback connections can reach

use std::time::{Duration, Instant};

use bazel_remote_apis::build::bazel::remote::execution::v2 as re;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const N: usize = 20000;

fn report(name: &str, mut v: Vec<u128>) {
    v.sort_unstable();
    let p = |q: usize| v[(v.len() - 1) * q / 100] as f64 / 1e3; // display only
    println!(
        "{name:28} p50 {:6.1} us  p90 {:6.1} us  p99 {:6.1} us",
        p(50),
        p(90),
        p(99)
    );
}

/// Server half of the ping-pong. The client half is always tokio (as buck2's is).
#[derive(Clone, Copy, PartialEq)]
enum Echo {
    /// tokio task on the reactor.
    Tokio,
    /// std thread blocked in read(2): the kernel wakes it directly.
    Thread,
    /// std thread spinning on a non-blocking socket: no sleep, burns a core.
    Spin,
}

async fn tcp(mode: Echo) -> Result<(), Box<dyn std::error::Error>> {
    let l = std::net::TcpListener::bind("127.0.0.1:0")?;
    let addr = l.local_addr()?;
    if mode == Echo::Tokio {
        let l = tokio::net::TcpListener::from_std({
            l.set_nonblocking(true)?;
            l
        })?;
        tokio::spawn(async move {
            let (mut s, _) = l.accept().await.unwrap();
            s.set_nodelay(true).unwrap();
            let mut b = [0u8; 64];
            while s.read_exact(&mut b).await.is_ok() {
                s.write_all(&b).await.unwrap();
            }
        });
    } else {
        std::thread::spawn(move || {
            use std::io::{ErrorKind, Read, Write};
            let (mut s, _) = l.accept().unwrap();
            s.set_nodelay(true).unwrap();
            s.set_nonblocking(mode == Echo::Spin).unwrap();
            let mut b = [0u8; 64];
            let mut got = 0;
            loop {
                match s.read(&mut b[got..]) {
                    Ok(0) => return,
                    Ok(n) => got += n,
                    Err(e) if e.kind() == ErrorKind::WouldBlock => std::hint::spin_loop(),
                    Err(_) => return,
                }
                if got == b.len() {
                    got = 0;
                    if s.write_all(&b).is_err() {
                        return;
                    }
                }
            }
        });
    }
    let mut c = tokio::net::TcpStream::connect(addr).await?;
    c.set_nodelay(true)?;
    let mut b = [0u8; 64];
    let mut v = Vec::with_capacity(N);
    for _ in 0..N {
        let t = Instant::now();
        c.write_all(&b).await?;
        c.read_exact(&mut b).await?;
        v.push(t.elapsed().as_nanos());
    }
    let name = match mode {
        Echo::Tokio => "raw TCP, tokio server",
        Echo::Thread => "raw TCP, blocking-thread server",
        Echo::Spin => "raw TCP, spinning server",
    };
    report(name, v);
    Ok(())
}

/// A gRPC response is HTTP/2 headers + a length-prefixed protobuf + trailers.
async fn h2() -> Result<(), Box<dyn std::error::Error>> {
    use hyper::body::Bytes;
    let caps = prost::Message::encode_to_vec(&re::ServerCapabilities {
        cache_capabilities: Some(Default::default()),
        ..Default::default()
    });
    let mut framed = vec![0u8];
    framed.extend_from_slice(&u32::try_from(caps.len())?.to_be_bytes());
    framed.extend_from_slice(&caps);
    let body = Bytes::from(framed);
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = l.local_addr()?;
    tokio::spawn(async move {
        loop {
            let (s, _) = l.accept().await.unwrap();
            s.set_nodelay(true).unwrap();
            let body = body.clone();
            tokio::spawn(async move {
                let svc =
                    hyper::service::service_fn(move |req: http::Request<hyper::body::Incoming>| {
                        let body = body.clone();
                        async move {
                            // Drain the request: replying first resets the stream, and
                            // h2's reset-flood guard GOAWAYs after ~1000 of those.
                            let _ = http_body_util::BodyExt::collect(req.into_body()).await;
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
                            let b = GrpcBody {
                                data: Some(body),
                                trailers: Some(trailers),
                            };
                            Ok::<_, std::convert::Infallible>(
                                http::Response::builder()
                                    .header("content-type", "application/grpc")
                                    .body(b)
                                    .unwrap(),
                            )
                        }
                    });
                let _ =
                    hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
                        .serve_connection(hyper_util::rt::TokioIo::new(s), svc)
                        .await;
            });
        }
    });
    caps_loop("bare hyper h2, canned gRPC", addr).await
}

/// Body yielding one data frame then trailers - the shape of a unary gRPC reply.
struct GrpcBody {
    data: Option<hyper::body::Bytes>,
    trailers: Option<http::HeaderMap>,
}

impl hyper::body::Body for GrpcBody {
    type Data = hyper::body::Bytes;
    type Error = std::convert::Infallible;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        if let Some(d) = self.data.take() {
            return std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(d))));
        }
        std::task::Poll::Ready(
            self.trailers
                .take()
                .map(|t| Ok(hyper::body::Frame::trailers(t))),
        )
    }
}

/// Hand-rolled HTTP/2: just enough to answer unary gRPC calls with a canned
/// reply. No HPACK decoding (requests are never routed); the reply's header
/// block is static. One write(2) per batch of replies.
async fn raw_h2(blocking_thread: bool) -> Result<(), Box<dyn std::error::Error>> {
    let caps = prost::Message::encode_to_vec(&re::ServerCapabilities {
        cache_capabilities: Some(Default::default()),
        ..Default::default()
    });
    let l = std::net::TcpListener::bind("127.0.0.1:0")?;
    let addr = l.local_addr()?;
    std::thread::spawn(move || {
        let (s, _) = l.accept().unwrap();
        s.set_nodelay(true).unwrap();
        if blocking_thread {
            h2_serve_blocking(s, &caps);
        } else {
            s.set_nonblocking(true).unwrap();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            // from_std needs the reactor: build the stream inside block_on.
            rt.block_on(async move {
                h2_serve_tokio(tokio::net::TcpStream::from_std(s).unwrap(), caps).await
            });
        }
    });
    let name = if blocking_thread {
        "raw h2, blocking thread"
    } else {
        "raw h2, tokio current-thread"
    };
    caps_loop(name, addr).await
}

fn frame(out: &mut Vec<u8>, ty: u8, flags: u8, stream: u32, payload: &[u8]) {
    let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
    out.extend_from_slice(&len[1..]);
    out.extend_from_slice(&[ty, flags]);
    out.extend_from_slice(&stream.to_be_bytes());
    out.extend_from_slice(payload);
}

/// HEADERS(:status 200, content-type application/grpc) + DATA + trailers.
fn reply(out: &mut Vec<u8>, stream: u32, msg: &[u8]) {
    // 0x88: indexed :status 200. 0x0f 0x10: literal, name = static index 31
    // (content-type). Trailers: grpc-status as a literal with a new name.
    let mut hdr = vec![0x88, 0x0f, 0x10, 16];
    hdr.extend_from_slice(b"application/grpc");
    frame(out, 0x1, 0x4, stream, &hdr);
    let mut data = vec![0u8];
    data.extend_from_slice(&u32::try_from(msg.len()).unwrap().to_be_bytes());
    data.extend_from_slice(msg);
    frame(out, 0x0, 0x0, stream, &data);
    let mut tr = vec![0x00, 11];
    tr.extend_from_slice(b"grpc-status");
    tr.extend_from_slice(&[1, b'0']);
    frame(out, 0x1, 0x5, stream, &tr);
}

/// Connection state: bytes not yet parsed, and whether the preface is done.
#[derive(Default)]
struct H2 {
    buf: Vec<u8>,
    pre: bool,
    hello: bool,
}

impl H2 {
    fn on_bytes(&mut self, input: &[u8], msg: &[u8], out: &mut Vec<u8>) {
        self.buf.extend_from_slice(input);
        if !self.hello {
            frame(out, 0x4, 0, 0, &[]); // our SETTINGS: all defaults
            self.hello = true;
        }
        let mut at = 0;
        if !self.pre {
            if self.buf.len() < 24 {
                return;
            }
            at = 24;
            self.pre = true;
        }
        while self.buf.len() - at >= 9 {
            let h = &self.buf[at..at + 9];
            let len = usize::from(h[0]) << 16 | usize::from(h[1]) << 8 | usize::from(h[2]);
            if self.buf.len() - at < 9 + len {
                break;
            }
            let (ty, flags) = (h[3], h[4]);
            let stream = u32::from_be_bytes([h[5], h[6], h[7], h[8]]) & 0x7fff_ffff;
            let body = at + 9..at + 9 + len;
            match ty {
                0x4 if flags & 1 == 0 => frame(out, 0x4, 1, 0, &[]), // SETTINGS ack
                0x6 if flags & 1 == 0 => {
                    let p = self.buf[body.clone()].to_vec();
                    frame(out, 0x6, 1, 0, &p); // PING ack
                }
                0x0 => {
                    if len > 0 {
                        // Hand the connection's flow-control credit straight back.
                        frame(out, 0x8, 0, 0, &u32::try_from(len).unwrap().to_be_bytes());
                    }
                    if flags & 1 != 0 {
                        reply(out, stream, msg);
                    }
                }
                0x1 if flags & 1 != 0 => reply(out, stream, msg), // HEADERS + END_STREAM
                _ => {}
            }
            at = body.end;
        }
        self.buf.drain(..at);
    }
}

fn h2_serve_blocking(mut s: std::net::TcpStream, msg: &[u8]) {
    use std::io::{Read, Write};
    let (mut st, mut b, mut out) = (H2::default(), vec![0u8; 64 << 10], Vec::new());
    while let Ok(n) = s.read(&mut b) {
        if n == 0 {
            return;
        }
        st.on_bytes(&b[..n], msg, &mut out);
        if !out.is_empty() && s.write_all(&out).is_err() {
            return;
        }
        out.clear();
    }
}

async fn h2_serve_tokio(mut s: tokio::net::TcpStream, msg: Vec<u8>) {
    let (mut st, mut b, mut out) = (H2::default(), vec![0u8; 64 << 10], Vec::new());
    while let Ok(n) = s.read(&mut b).await {
        if n == 0 {
            return;
        }
        st.on_bytes(&b[..n], &msg, &mut out);
        if !out.is_empty() && s.write_all(&out).await.is_err() {
            return;
        }
        out.clear();
    }
}

/// bazbuck-local's own server: hand-written HTTP/2 plus real routing.
async fn ours() -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("s");
    let store = bazbuck_local::store::Store::open(path, 1 << 30).map_err(|e| e.to_string())?;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = l.local_addr()?;
    let svc = bazbuck_local::rpc::Cache::new(store, Default::default(), Default::default());
    let never = std::future::pending();
    tokio::spawn(bazbuck_local::h2::serve(
        l,
        std::sync::Arc::new(svc),
        never,
        Duration::ZERO,
    ));
    caps_loop("bazbuck-local server", addr).await
}

async fn caps_loop(
    name: &str,
    addr: std::net::SocketAddr,
) -> Result<(), Box<dyn std::error::Error>> {
    let ch = tonic::transport::Channel::from_shared(format!("http://{addr}"))?
        .connect()
        .await?;
    let mut c = re::capabilities_client::CapabilitiesClient::new(ch);
    let mut v = Vec::with_capacity(N);
    for _ in 0..N {
        let t = Instant::now();
        c.get_capabilities(re::GetCapabilitiesRequest::default())
            .await?;
        v.push(t.elapsed().as_nanos());
    }
    report(name, v);
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    match std::env::args().nth(1).as_deref() {
        Some("tcp") => tcp(Echo::Tokio).await,
        Some("tcp-thread") => tcp(Echo::Thread).await,
        Some("tcp-spin") => tcp(Echo::Spin).await,
        Some("h2") => h2().await,
        Some("raw-h2") => raw_h2(false).await,
        Some("raw-h2-thread") => raw_h2(true).await,
        Some("ours") => ours().await,
        Some("bulk") => {
            let conns = std::env::args()
                .nth(2)
                .map(|c| c.parse())
                .transpose()?
                .unwrap_or(1);
            bulk(conns).await
        }
        _ => Err(
            "usage: floor tcp|tcp-thread|tcp-spin|h2|raw-h2|raw-h2-thread|ours|bulk [CONNS]".into(),
        ),
    }
}

/// Push 4 GiB per connection through loopback in 1 MiB writes; print GB/s.
async fn bulk(conns: usize) -> Result<(), Box<dyn std::error::Error>> {
    const TOTAL: usize = 4 << 30;
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = l.local_addr()?;
    let t = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..conns {
        tasks.push(tokio::spawn(async move {
            let mut c = tokio::net::TcpStream::connect(addr).await.unwrap();
            let mut buf = vec![0u8; 1 << 20];
            let mut got = 0;
            while got < TOTAL {
                got += c.read(&mut buf).await.unwrap();
            }
        }));
        let (mut s, _) = l.accept().await?;
        tasks.push(tokio::spawn(async move {
            let buf = vec![7u8; 1 << 20];
            for _ in 0..TOTAL >> 20 {
                s.write_all(&buf).await.unwrap();
            }
        }));
    }
    for t in tasks {
        t.await?;
    }
    let gb = (conns * TOTAL) as f64 / 1e9 / t.elapsed().as_secs_f64(); // display only
    println!("raw TCP bulk, {conns} connection(s): {gb:5.2} GB/s total");
    Ok(())
}
