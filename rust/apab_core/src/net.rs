//! Connection actors: the feed's WebSocket connections, read off the interpreter lock.
//!
//! One `Net` per process owns a small tokio runtime (`io_threads` worker threads) and one actor
//! task per connection. An actor does the TCP connect, TLS (`rustls` with `ring`, the
//! `webpki-roots` trust anchors plus, for tests and the bench only, one extra root given by the
//! caller), the WebSocket handshake and protocol (`tungstenite`: no extension offered, so no
//! permessage-deflate; frames and messages of any size), the read and the receipt stamp. It
//! decides nothing: it never reconnects, never pings by itself and never times out a silent
//! server (all of that is the Python feed's policy); it reports.
//!
//! Commands come from Python (`open`, `send`, `close`); events go to one queue that Python
//! drains on its event loop (`drain`), woken through a socket pair whose read end the loop
//! watches (one byte per wake: written only when the queue had not signalled yet). The queue is
//! bounded per connection by frames and by bytes: when a connection's share is full its actor
//! stops reading that socket until the drain has taken its frames, so TCP pushes back on the
//! server and a loop that is behind shows as lag, never as memory (as `websockets`' `max_queue`).
//!
//! The order of the queue is the order in which the actors completed their messages (receipt
//! order across connections, ties broken by the queue's mutex); per connection it is the order
//! of the socket. A panic in an actor is caught by its supervisor task: the connection is reported
//! closed with the panic's text (Python reconnects as after any close) and a log event says so
//! once. No `unsafe`.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use rustc_hash::FxHashMap;
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{ClientConfig, RootCertStore};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::runtime::Runtime;
use tokio::sync::{mpsc, Notify};
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message, Utf8Bytes};
use tokio_tungstenite::{client_async_with_config, WebSocketStream};

/// Opening (TCP + TLS + WebSocket handshake) and closing handshake limits, as `websockets`'
/// `open_timeout` / `close_timeout` in `apab.polymarket.ws.WS_CONNECT_OPTIONS`.
pub const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
pub const CLOSE_TIMEOUT: Duration = Duration::from_secs(10);
/// One text frame written to the socket (the feed's PING, a subscription): a write that does not
/// complete in this time ends the connection as lost (the feed reconnects).
pub const SEND_TIMEOUT: Duration = Duration::from_secs(10);

/// A message's text: as received (a text frame, valid UTF-8 by the protocol) or a binary
/// message decoded as UTF-8 with replacement (Python's `bytes.decode("utf-8", "replace")`).
pub enum Payload {
    Text(Utf8Bytes),
    Lossy(String),
}

impl Payload {
    pub fn as_str(&self) -> &str {
        match self {
            Payload::Text(t) => t.as_str(),
            Payload::Lossy(s) => s.as_str(),
        }
    }
}

/// Why a connection ended, as the Python feed needs it: `error` None is a clean end (the server's
/// close frame with code 1000 / 1001, or the closing handshake this side asked for); otherwise
/// the text of what went wrong (`websockets`' words where it has the same case).
pub struct End {
    pub code: Option<u16>,
    pub reason: String,
    pub error: Option<String>,
}

pub enum Event {
    Connected(u64),
    Frame { id: u64, text: Payload, rx_s: f64, q: Arc<ConnQ> },
    /// The handshake was answered with an HTTP status other than 101.
    Refused(u64, u16),
    /// The open failed before the connection was up (DNS, TCP, TLS, timeout, protocol).
    Failed(u64, String),
    Closed(u64, End),
    /// A line for the Python log (level, text): the panic of an actor, once each.
    Log(u8, String),
}

/// One connection's share of the queue (frames and bytes not drained yet).
#[derive(Default)]
pub struct ConnQ {
    frames: AtomicUsize,
    bytes: AtomicUsize,
    space: Notify,
}

enum Cmd {
    Send(String),
    Close(u16, String),
    Panic,
}

struct Shared {
    queue: Mutex<VecDeque<Event>>,
    signalled: AtomicBool,
    wake_w: UnixStream,
    conns: Mutex<FxHashMap<u64, mpsc::UnboundedSender<Cmd>>>,
    max_frames: usize,
    max_bytes: usize,
    frames_read: AtomicU64,
    bytes_read: AtomicU64,
    queued_frames: AtomicUsize,
    queued_bytes: AtomicUsize,
    hw_frames: AtomicUsize,
    hw_bytes: AtomicUsize,
    panics: AtomicU64,
    opened: AtomicU64,
    ended: AtomicU64,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn wall_s() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or(0.0)
}

impl Shared {
    fn push(&self, ev: Event) {
        lock(&self.queue).push_back(ev);
        if !self.signalled.swap(true, Ordering::SeqCst) {
            // (a full socket buffer means a wake is already waiting to be read: nothing lost)
            let _ = (&self.wake_w).write(b"x");
        }
    }

    fn push_frame(&self, id: u64, text: Payload, q: &Arc<ConnQ>) {
        let rx_s = wall_s();
        let n = text.as_str().len();
        self.frames_read.fetch_add(1, Ordering::Relaxed);
        self.bytes_read.fetch_add(n as u64, Ordering::Relaxed);
        q.frames.fetch_add(1, Ordering::AcqRel);
        q.bytes.fetch_add(n, Ordering::AcqRel);
        let f = self.queued_frames.fetch_add(1, Ordering::AcqRel) + 1;
        let b = self.queued_bytes.fetch_add(n, Ordering::AcqRel) + n;
        self.hw_frames.fetch_max(f, Ordering::Relaxed);
        self.hw_bytes.fetch_max(b, Ordering::Relaxed);
        self.push(Event::Frame { id, text, rx_s, q: q.clone() });
    }

    fn full(&self, q: &ConnQ) -> bool {
        q.frames.load(Ordering::Acquire) >= self.max_frames || q.bytes.load(Ordering::Acquire) >= self.max_bytes
    }
}

/// Statistics of a `Net` (the status's `feed.core.sockets`).
pub struct NetStats {
    pub io_threads: usize,
    pub frames_read: u64,
    pub bytes_read: u64,
    pub queued_frames: usize,
    pub queued_bytes: usize,
    pub hw_frames: usize,
    pub hw_bytes: usize,
    pub panics: u64,
    pub open: usize,
    pub opened: u64,
    pub ended: u64,
}

pub struct Net {
    shared: Arc<Shared>,
    rt: Mutex<Option<Runtime>>,
    wake_r: UnixStream,
    next_id: AtomicU64,
    tls: Arc<ClientConfig>,
    io_threads: usize,
}

/// The TLS client configuration: `ring`, the `webpki-roots` anchors and `extra_root` (DER; tests
/// and the bench: a loopback server's throwaway certificate). Certificate and host name
/// verification are always on.
pub fn tls_config(extra_root: Option<&[u8]>) -> Result<ClientConfig, String> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(der) = extra_root {
        roots.add(CertificateDer::from(der.to_vec())).map_err(|e| format!("extra root certificate: {e}"))?;
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let cfg = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS configuration: {e}"))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(cfg)
}

impl Net {
    pub fn new(io_threads: usize, extra_root: Option<&[u8]>, max_frames: usize, max_bytes: usize) -> Result<Net, String> {
        let io_threads = io_threads.clamp(1, 4);
        let (wake_r, wake_w) = UnixStream::pair().map_err(|e| format!("wake socket pair: {e}"))?;
        wake_r.set_nonblocking(true).map_err(|e| e.to_string())?;
        wake_w.set_nonblocking(true).map_err(|e| e.to_string())?;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(io_threads)
            .max_blocking_threads(2)
            .thread_keep_alive(Duration::from_secs(5))
            .thread_name("apab-core-io")
            .enable_io()
            .enable_time()
            .build()
            .map_err(|e| format!("the I/O runtime: {e}"))?;
        let shared = Arc::new(Shared {
            queue: Mutex::new(VecDeque::new()),
            signalled: AtomicBool::new(false),
            wake_w,
            conns: Mutex::new(FxHashMap::default()),
            max_frames: max_frames.max(1),
            max_bytes: max_bytes.max(1),
            frames_read: AtomicU64::new(0),
            bytes_read: AtomicU64::new(0),
            queued_frames: AtomicUsize::new(0),
            queued_bytes: AtomicUsize::new(0),
            hw_frames: AtomicUsize::new(0),
            hw_bytes: AtomicUsize::new(0),
            panics: AtomicU64::new(0),
            opened: AtomicU64::new(0),
            ended: AtomicU64::new(0),
        });
        Ok(Net {
            shared,
            rt: Mutex::new(Some(rt)),
            wake_r,
            next_id: AtomicU64::new(1),
            tls: Arc::new(tls_config(extra_root)?),
            io_threads,
        })
    }

    pub fn wake_fd(&self) -> i32 {
        use std::os::fd::AsRawFd;
        self.wake_r.as_raw_fd()
    }

    /// Start a connection to `url` (`wss://` or `ws://`): its id. The actor reports `Connected`,
    /// `Refused` or `Failed`, then frames and finally `Closed`.
    pub fn open(&self, url: &str) -> Result<u64, String> {
        let guard = lock(&self.rt);
        let rt = guard.as_ref().ok_or_else(|| "the I/O runtime is shut down".to_string())?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        lock(&self.shared.conns).insert(id, tx);
        self.shared.opened.fetch_add(1, Ordering::Relaxed);
        let shared = self.shared.clone();
        let tls = self.tls.clone();
        let url = url.to_string();
        let handle = rt.spawn(actor(shared.clone(), id, url, tls, rx));
        rt.spawn(async move {
            // the supervisor: a panic of the actor ends its connection with the panic's text
            let res = handle.await;
            lock(&shared.conns).remove(&id);
            shared.ended.fetch_add(1, Ordering::Relaxed);
            if let Err(e) = res {
                let text = if e.is_panic() {
                    let p = e.into_panic();
                    if let Some(s) = p.downcast_ref::<&str>() {
                        (*s).to_string()
                    } else if let Some(s) = p.downcast_ref::<String>() {
                        s.clone()
                    } else {
                        "(no text)".to_string()
                    }
                } else {
                    "cancelled".to_string()
                };
                shared.panics.fetch_add(1, Ordering::Relaxed);
                shared.push(Event::Log(40, format!("core sockets: the actor of connection {id} panicked: {text}")));
                shared.push(Event::Closed(id, End { code: None, reason: String::new(), error: Some(format!("panic: {text}")) }));
            }
        });
        Ok(id)
    }

    fn command(&self, id: u64, cmd: Cmd) -> bool {
        match lock(&self.shared.conns).get(&id) {
            Some(tx) => tx.send(cmd).is_ok(),
            None => false,
        }
    }

    /// Queue a text frame on connection `id` (false: no such connection, or it has ended).
    pub fn send(&self, id: u64, text: String) -> bool {
        self.command(id, Cmd::Send(text))
    }

    /// Start the closing handshake (`code`, `reason`); the actor waits up to `CLOSE_TIMEOUT` for
    /// the server's answer, then drops the socket, and reports `Closed`.
    pub fn close(&self, id: u64, code: u16, reason: String) -> bool {
        self.command(id, Cmd::Close(code, reason))
    }

    /// Tests only: make the actor of `id` panic.
    pub fn panic_actor(&self, id: u64) -> bool {
        self.command(id, Cmd::Panic)
    }

    /// Everything queued (at most `max` events: the rest stays and the wake is raised again).
    /// Each connection's share of the queue is released; actors that waited for room read on.
    pub fn drain(&self, max: usize) -> Vec<Event> {
        // the wake bytes first, then the flag, then the queue: an event pushed after the flag is
        // cleared writes a new byte (a wake that may find the queue empty: harmless), never none
        let mut buf = [0u8; 256];
        while let Ok(n) = (&self.wake_r).read(&mut buf) {
            if n == 0 {
                break;
            }
        }
        self.shared.signalled.store(false, Ordering::SeqCst);
        let out: Vec<Event> = {
            let mut q = lock(&self.shared.queue);
            if q.len() <= max {
                q.drain(..).collect()
            } else {
                let v: Vec<Event> = q.drain(..max).collect();
                if !self.shared.signalled.swap(true, Ordering::AcqRel) {
                    let _ = (&self.shared.wake_w).write(b"x");
                }
                v
            }
        };
        let mut touched: Vec<&Arc<ConnQ>> = Vec::new();
        let (mut nf, mut nb) = (0usize, 0usize);
        for ev in &out {
            if let Event::Frame { text, q, .. } = ev {
                let n = text.as_str().len();
                q.frames.fetch_sub(1, Ordering::AcqRel);
                q.bytes.fetch_sub(n, Ordering::AcqRel);
                nf += 1;
                nb += n;
                if !touched.iter().any(|t| Arc::ptr_eq(t, q)) {
                    touched.push(q);
                }
            }
        }
        self.shared.queued_frames.fetch_sub(nf, Ordering::AcqRel);
        self.shared.queued_bytes.fetch_sub(nb, Ordering::AcqRel);
        for q in touched {
            q.space.notify_one();
        }
        out
    }

    pub fn stats(&self) -> NetStats {
        let s = &self.shared;
        NetStats {
            io_threads: self.io_threads,
            frames_read: s.frames_read.load(Ordering::Relaxed),
            bytes_read: s.bytes_read.load(Ordering::Relaxed),
            queued_frames: s.queued_frames.load(Ordering::Relaxed),
            queued_bytes: s.queued_bytes.load(Ordering::Relaxed),
            hw_frames: s.hw_frames.load(Ordering::Relaxed),
            hw_bytes: s.hw_bytes.load(Ordering::Relaxed),
            panics: s.panics.load(Ordering::Relaxed),
            open: lock(&s.conns).len(),
            opened: s.opened.load(Ordering::Relaxed),
            ended: s.ended.load(Ordering::Relaxed),
        }
    }

    pub fn is_shut_down(&self) -> bool {
        lock(&self.rt).is_none()
    }

    /// Stop every actor (their sockets are dropped) and the I/O threads.
    pub fn shutdown(&self) {
        let rt = lock(&self.rt).take();
        if let Some(rt) = rt {
            rt.shutdown_timeout(Duration::from_secs(2));
        }
        lock(&self.shared.conns).clear();
    }
}

impl Drop for Net {
    fn drop(&mut self) {
        self.shutdown();
    }
}

enum OpenErr {
    Refused(u16),
    Failed(String),
}

enum Ws {
    Plain(Box<WebSocketStream<TcpStream>>),
    Tls(Box<WebSocketStream<tokio_rustls::client::TlsStream<TcpStream>>>),
}

fn ws_config() -> WebSocketConfig {
    // frames and messages of any size (websockets' max_size None)
    WebSocketConfig::default().max_message_size(None).max_frame_size(None)
}

fn ws_err(e: WsError) -> OpenErr {
    match e {
        WsError::Http(resp) => OpenErr::Refused(resp.status().as_u16()),
        other => OpenErr::Failed(other.to_string()),
    }
}

async fn connect(url: &str, tls: &Arc<ClientConfig>) -> Result<Ws, OpenErr> {
    let req = url.into_client_request().map_err(|e| OpenErr::Failed(e.to_string()))?;
    let uri = req.uri().clone();
    let secure = match uri.scheme_str() {
        Some("wss") => true,
        Some("ws") => false,
        other => return Err(OpenErr::Failed(format!("unsupported scheme {other:?}"))),
    };
    let host = uri.host().ok_or_else(|| OpenErr::Failed("no host in the URL".to_string()))?;
    let host = host.trim_start_matches('[').trim_end_matches(']').to_string();
    let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
    let tcp = TcpStream::connect((host.as_str(), port)).await.map_err(|e| OpenErr::Failed(e.to_string()))?;
    let _ = tcp.set_nodelay(true);
    if secure {
        let name = ServerName::try_from(host.clone()).map_err(|e| OpenErr::Failed(format!("server name {host:?}: {e}")))?;
        let stream = TlsConnector::from(tls.clone())
            .connect(name, tcp)
            .await
            .map_err(|e| OpenErr::Failed(format!("TLS: {e}")))?;
        let (ws, _resp) = client_async_with_config(req, stream, Some(ws_config())).await.map_err(ws_err)?;
        Ok(Ws::Tls(Box::new(ws)))
    } else {
        let (ws, _resp) = client_async_with_config(req, tcp, Some(ws_config())).await.map_err(ws_err)?;
        Ok(Ws::Plain(Box::new(ws)))
    }
}

async fn actor(shared: Arc<Shared>, id: u64, url: String, tls: Arc<ClientConfig>, rx: mpsc::UnboundedReceiver<Cmd>) {
    let mut rx = rx;
    let opened = tokio::select! {
        r = tokio::time::timeout(OPEN_TIMEOUT, connect(&url, &tls)) => r,
        // a close (or the feed dropping the connection) while it opens: give up at once
        _ = wait_close(&mut rx) => {
            shared.push(Event::Failed(id, "closed while opening".to_string()));
            return;
        }
    };
    let ws = match opened {
        Err(_) => {
            shared.push(Event::Failed(id, "timed out during opening handshake".to_string()));
            return;
        }
        Ok(Err(OpenErr::Refused(status))) => {
            shared.push(Event::Refused(id, status));
            return;
        }
        Ok(Err(OpenErr::Failed(msg))) => {
            shared.push(Event::Failed(id, msg));
            return;
        }
        Ok(Ok(ws)) => ws,
    };
    shared.push(Event::Connected(id));
    let q = Arc::new(ConnQ::default());
    let end = match ws {
        Ws::Plain(ws) => run(&shared, id, *ws, rx, &q).await,
        Ws::Tls(ws) => run(&shared, id, *ws, rx, &q).await,
    };
    shared.push(Event::Closed(id, end));
}

/// Wait for a close command (or the sender gone); other commands are dropped (nothing to send on).
async fn wait_close(rx: &mut mpsc::UnboundedReceiver<Cmd>) {
    loop {
        match rx.recv().await {
            None | Some(Cmd::Close(..)) => return,
            Some(Cmd::Panic) => panic!("test panic requested while opening"),
            Some(Cmd::Send(_)) => {}
        }
    }
}

fn lost(e: &WsError) -> String {
    match e {
        WsError::Protocol(tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake) => {
            "no close frame received or sent".to_string()
        }
        other => other.to_string(),
    }
}

async fn run<S>(shared: &Shared, id: u64, mut ws: WebSocketStream<S>, mut rx: mpsc::UnboundedReceiver<Cmd>, q: &Arc<ConnQ>) -> End
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut closing: Option<tokio::time::Instant> = None;
    let mut cmds_open = true;
    let mut got_close: Option<(u16, String)> = None;
    loop {
        let full = closing.is_none() && shared.full(q);
        let deadline = closing.unwrap_or_else(|| tokio::time::Instant::now() + CLOSE_TIMEOUT);
        tokio::select! {
            biased;
            cmd = rx.recv(), if cmds_open => match cmd {
                Some(Cmd::Send(text)) => {
                    if closing.is_none() {
                        // (a peer that takes nothing any more: without a limit the actor would sit
                        // in this write for ever, deaf to the close the feed sends next)
                        match tokio::time::timeout(SEND_TIMEOUT, ws.send(Message::text(text))).await {
                            Err(_) => {
                                let error = Some("timed out sending".to_string());
                                return End { code: None, reason: String::new(), error };
                            }
                            Ok(Err(e)) => return End { code: None, reason: String::new(), error: Some(lost(&e)) },
                            Ok(Ok(())) => {}
                        }
                    }
                }
                Some(Cmd::Panic) => panic!("test panic requested"),
                Some(Cmd::Close(code, reason)) => {
                    if closing.is_none() {
                        closing = Some(tokio::time::Instant::now() + CLOSE_TIMEOUT);
                        let frame = CloseFrame { code: CloseCode::from(code), reason: reason.into() };
                        if !matches!(tokio::time::timeout(CLOSE_TIMEOUT, ws.close(Some(frame))).await, Ok(Ok(()))) {
                            return End { code: None, reason: String::new(), error: None };
                        }
                    }
                }
                None => {
                    cmds_open = false;
                    if closing.is_none() {
                        closing = Some(tokio::time::Instant::now() + CLOSE_TIMEOUT);
                        if !matches!(tokio::time::timeout(CLOSE_TIMEOUT, ws.close(None)).await, Ok(Ok(()))) {
                            return End { code: None, reason: String::new(), error: None };
                        }
                    }
                }
            },
            _ = tokio::time::sleep_until(deadline), if closing.is_some() => {
                // (our closing handshake was not answered in time: the socket is dropped)
                return End { code: None, reason: String::new(), error: None };
            }
            _ = q.space.notified(), if full => {}
            msg = ws.next(), if !full => match msg {
                None => {
                    return match (got_close, closing) {
                        (_, Some(_)) => End { code: None, reason: String::new(), error: None },
                        (Some((code, reason)), None) if code == 1000 || code == 1001 => End { code: Some(code), reason, error: None },
                        (Some((code, reason)), None) => {
                            let error = Some(format!("received {code} ({reason})"));
                            End { code: Some(code), reason, error }
                        }
                        (None, None) => End { code: None, reason: String::new(), error: Some("no close frame received or sent".to_string()) },
                    };
                }
                Some(Ok(Message::Text(t))) => {
                    if closing.is_none() {
                        shared.push_frame(id, Payload::Text(t), q);
                    }
                }
                Some(Ok(Message::Binary(b))) => {
                    if closing.is_none() {
                        shared.push_frame(id, Payload::Lossy(String::from_utf8_lossy(&b).into_owned()), q);
                    }
                }
                Some(Ok(Message::Close(frame))) => {
                    let (code, reason) = match frame {
                        Some(f) => (u16::from(f.code), f.reason.to_string()),
                        None => (1005, String::new()),
                    };
                    got_close = Some((code, reason));
                }
                Some(Ok(_)) => {} // protocol pings are answered by the library; pongs and raw frames ignored
                Some(Err(e)) => {
                    // after the server's close frame, the end of the socket (even without TLS
                    // close_notify) only completes the closing handshake
                    let ended = matches!(e, WsError::ConnectionClosed | WsError::AlreadyClosed);
                    if closing.is_some() {
                        return End { code: None, reason: String::new(), error: None };
                    }
                    if ended || got_close.is_some() {
                        let (code, reason) = got_close.clone().unwrap_or((1005, String::new()));
                        let clean = code == 1000 || code == 1001;
                        let error = if clean { None } else { Some(format!("received {code} ({reason})")) };
                        return End { code: Some(code), reason, error };
                    }
                    return End { code: Some(1006), reason: String::new(), error: Some(lost(&e)) };
                }
            },
        }
    }
}
