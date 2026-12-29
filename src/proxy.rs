//! One port per branch. The proxy follows Postgres messages when it can see them. A TLS listener ends encryption here,
//! so the client keeps its TLS connection even when its report goes on in a copy.

use std::io::Cursor;
use std::net::Shutdown;
use std::os::fd::AsRawFd;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use socket2::{SockRef, TcpKeepalive};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::tcp::{ReadHalf, WriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::{sleep, timeout};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use tokio_rustls::{TlsAcceptor, rustls, server::TlsStream};
use virtax::MachineId;

use crate::branch::Branch;
use crate::moving::{Berth, REMOTE_READY, REPLAY_DIVISOR};
use crate::vm;
use crate::wire::{Form, Wire};

pub const MAX_CONNECTIONS: usize = 100;
/// Five connections stay free, so that pgfork's own psql always gets in.
const MAX_SOCKETS: usize = MAX_CONNECTIONS - 5;
/// What a Postgres client sends before it closes: Terminate, 'X' and a length of 4.
const TERMINATE: [u8; 5] = [b'X', 0, 0, 0, 4];
/// What a client can open its connection with in place of a start-up message.
const CANCEL: u32 = 80_877_102;
const SSL: u32 = 80_877_103;
const GSS: u32 = 80_877_104;
/// How much is kept until it is known whether the client gets it.
const MOST_KEPT: usize = 64 << 20;
const REPLY: usize = 64 * 1024;
/// Detect a silent VM failure. A branch may sleep, so only watch its connection during a move.
pub(crate) const WATCH: TcpKeepalive =
    TcpKeepalive::new().with_time(Duration::from_secs(5)).with_interval(Duration::from_secs(5)).with_retries(3);

/// Where a session's answers come from.
#[derive(Clone, PartialEq)]
pub enum Place {
    Production,
    /// Reserved for a move. Until the cut, a streaming report still answers from production.
    Held,
    /// From nowhere, until it is known how its report has ended on production. This identifies its copy.
    Decided(MachineId),
    Copy(MachineId),
}

/// A session with visible Postgres messages.
pub struct Session {
    pub wire: Mutex<Wire>,
    pub place: watch::Sender<Place>,
    orders: mpsc::Sender<Order>,
}

/// Asks a session to hold still, and then tells it what to do.
pub struct Order {
    /// How many answers had ended when its report was looked at. None for a dump, which may be anywhere in its transaction.
    pub ended: Option<usize>,
    pub held: oneshot::Sender<Held>,
    /// For a remote report, keep forwarding until asked for the overlap.
    pub cut: Option<(usize, mpsc::Receiver<Replay>)>,
    /// Dropped without a verdict, it stays where it is.
    pub verdict: oneshot::Receiver<Verdict>,
}

/// While a copy verifies the first part, keep sending original bytes at a
/// fraction of the verified rate. Only the tail needs a stopped client.
pub enum Replay {
    Prefix(oneshot::Sender<Vec<u8>>),
    Allow(usize),
    Cut(oneshot::Sender<(Instant, Vec<u8>)>),
}

/// What a session that holds still knows of its connection to production.
pub struct Held {
    /// How many bytes production has been sent.
    up: u64,
    /// All bytes already read from production, including any still due to the client.
    down: u64,
    /// The time on its next TCP packet.
    pub stamp: u32,
}

/// The copy can reproduce the bytes after `acknowledged` through `sent`.
pub struct Boundary {
    acknowledged: u64,
    sent: u64,
    started: bool,
}

impl Held {
    /// Checked while production is still running. A gap in either direction leaves the report there.
    pub fn boundary(&self, reply: &str) -> Option<Boundary> {
        let mut fields = reply.split_ascii_whitespace();
        let got = fields.next()?.parse::<u64>().ok()?;
        let acknowledged = fields.next()?.parse::<u64>().ok()?;
        let waiting = fields.next()?.parse::<u32>().ok()?;
        let sent = acknowledged.checked_add(u64::from(waiting))?;
        (fields.next().is_none() && self.up == got && self.down <= sent).then_some(Boundary {
            acknowledged,
            sent,
            started: false,
        })
    }

    /// The copy starts at its TCP acknowledgement. Only the bytes preceding the
    /// snapshot are known to agree. Check every later byte before cancelling.
    pub async fn catch_up(
        &mut self,
        boundary: &mut Boundary,
        read: &mut (impl AsyncRead + Unpin),
        write: &mut (impl AsyncWrite + Unpin),
        overlap: &[u8],
        live: Option<&mpsc::Sender<Replay>>,
    ) -> Result<()> {
        let end = self.down + overlap.len() as u64;
        if overlap.is_empty() || end <= boundary.acknowledged {
            self.down = end;
            return Ok(());
        }
        if !boundary.started {
            write.write_all(b"G").await?;
        }
        let mut pos = boundary.acknowledged;
        let start = pos.max(self.down);
        let mut buf = [0; 8192];
        while pos < end {
            let n = (end - pos).min(buf.len() as u64) as usize;
            read.read_exact(&mut buf[..n]).await?;
            let skip = self.down.saturating_sub(pos).min(n as u64) as usize;
            let offset = pos.saturating_sub(self.down) as usize;
            if buf[skip..n] != overlap[offset..offset + (n - skip)] {
                bail!("the streams disagree before handoff");
            }
            pos += n as u64;
            if let Some(tx) = live {
                // Cumulative credit. A full channel just delays the increase.
                let _ = tx.try_send(Replay::Allow(pos.saturating_sub(start) as usize / REPLAY_DIVISOR));
            }
        }
        self.down = end;
        *boundary = Boundary { acknowledged: end, sent: end, started: true };
        Ok(())
    }
}

pub enum Verdict {
    /// Production was told to end the report. Once it has, the copy goes on, and `moved` hears how long the client waited.
    Go { berth: Berth, boundary: Boundary, moved: oneshot::Sender<Duration> },
    /// Nobody knows whether production was told.
    Close,
}

impl Session {
    pub fn order(&self, order: Order) -> bool {
        self.orders.try_send(order).is_ok()
    }

    /// Ends its hold: for its client, which cancels, or for its move. No: the other was first.
    pub fn release(&self, to: Place) -> bool {
        self.place.send_if_modified(|place| {
            let held = *place == Place::Held;
            if held {
                *place = to;
            }
            held
        })
    }
}

/// Keeps a session in its branch's list for as long as it lasts, even if it is dropped half way.
struct Listed<'a>(&'a Branch, Arc<Session>);

impl<'a> Listed<'a> {
    fn new(branch: &'a Branch, session: Arc<Session>) -> Self {
        branch.sessions.lock().unwrap().push(session.clone());
        Self(branch, session)
    }
}

impl Drop for Listed<'_> {
    fn drop(&mut self) {
        self.0.sessions.lock().unwrap().retain(|session| !Arc::ptr_eq(session, &self.1));
        self.1.place.send_replace(Place::Production);
    }
}

/// Whether a client has left, with nothing more to say than goodbye. The same bytes can also be the middle of a message,
/// so they count only if the client then closes its end, which takes it a moment, and nothing came after them.
async fn has_left(client: &mut (impl AsyncRead + Unpin), buffer: &mut [u8], read: &mut usize) -> std::io::Result<bool> {
    if buffer[..*read] != TERMINATE {
        return Ok(*read == 0);
    }
    match timeout(Duration::from_secs(1), client.read(&mut buffer[*read..])).await {
        Ok(Ok(0)) => Ok(true),
        Ok(Ok(more)) => {
            *read += more;
            Ok(false)
        }
        Ok(Err(error)) => Err(error),
        Err(_) => Ok(false),
    }
}

/// Counts something for as long as it lasts, even if it is dropped half way.
struct Counted<'a>(&'a AtomicUsize);

impl<'a> Counted<'a> {
    fn new(count: &'a AtomicUsize) -> Self {
        count.fetch_add(1, Relaxed);
        Self(count)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

/// Load both PEM files before the daemon opens any ports or starts recovery.
pub fn tls(cert: &Path, key: &Path) -> Result<TlsAcceptor> {
    let chain = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("reading TLS certificate {}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key).with_context(|| format!("reading TLS key {}", key.display()))?;
    #[expect(deprecated, reason = "reuse Virtax's ring provider, which has no post-quantum groups")]
    let provider = rustls::crypto::ring::default_provider();
    let mut config = rustls::ServerConfig::builder_with_provider(provider.into())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .context("loading TLS certificate and private key")?;
    config.alpn_protocols.push(b"postgresql".to_vec());
    Ok(TlsAcceptor::from(Arc::new(config)))
}

pub async fn serve(branch: Arc<Branch>, listener: TcpListener, tls: Option<TlsAcceptor>) {
    let mut gone = branch.gone.subscribe();
    loop {
        let client = tokio::select! {
            _ = gone.changed() => return,
            accepted = listener.accept() => match accepted {
                Ok((client, _)) => client,
                Err(error) => {
                    eprintln!("{}: accepting a client failed: {error}", branch.name());
                    sleep(Duration::from_millis(100)).await;
                    continue;
                }
            },
        };
        let (branch, mut gone, tls) = (branch.clone(), branch.gone.subscribe(), tls.clone());
        tokio::spawn(async move {
            let _counted = Counted::new(&branch.clients);
            tokio::select! {
                _ = gone.changed() => {}
                _ = session(&branch, client, tls) => {}
            }
        });
    }
}

/// Takes a connection slot, waiting for one that Postgres is just closing. After a snapshot that can take seconds.
async fn slot(branch: &Branch) -> bool {
    let began = Instant::now();
    loop {
        let take = |open| (open < MAX_SOCKETS).then_some(open + 1);
        if branch.sockets.try_update(Relaxed, Relaxed, take).is_ok() {
            return true;
        }
        let left = Duration::from_secs(5).saturating_sub(began.elapsed());
        if left.is_zero() || timeout(left, branch.socket_freed.notified()).await.is_err() {
            return false;
        }
    }
}

/// A connection to a branch's Postgres. It wakes the branch.
async fn reach(branch: &Arc<Branch>) -> Result<TcpStream> {
    let awake = branch.awake().await?;
    if let Ok(backend) = vm::connect(branch.address, Duration::from_secs(5)).await {
        return Ok(backend);
    }
    drop(awake);
    // Somebody with `vx` may have put it to sleep a moment ago.
    branch.check().await;
    let _awake = branch.awake().await?;
    let connected = vm::connect(branch.address, Duration::from_secs(5)).await;
    connected.inspect_err(|error| eprintln!("{}: {error:#}", branch.name()))
}

/// Reads from a client that has not logged in yet, for as long as Postgres itself waits for one.
async fn hear(client: &mut (impl AsyncRead + Unpin), buffer: &mut [u8]) -> Result<()> {
    timeout(Duration::from_secs(60), client.read_exact(buffer)).await??;
    Ok(())
}

/// Only SSLRequest gets an S. A direct TLS hello must negotiate PostgreSQL using ALPN.
/// Older libpq clients send a standalone cancel without TLS, even for encrypted logins.
async fn negotiate(branch: &Branch, mut client: TcpStream, tls: TlsAcceptor) -> Result<Option<TlsStream<TcpStream>>> {
    let mut first = [0u8; 1];
    let direct = client.peek(&mut first).await? == 1 && first[0] == 22;
    if !direct {
        let mut header = client.read_u64().await?;
        if header == (8 << 32) | u64::from(GSS) {
            client.write_all(b"N").await?;
            header = client.read_u64().await?;
        }
        let length = (header >> 32) as usize;
        if header as u32 == CANCEL && (12..=300).contains(&length) {
            let mut request = header.to_be_bytes().to_vec();
            request.resize(length, 0);
            hear(&mut client, &mut request[8..]).await?;
            cancel(branch, &request).await;
            return Ok(None);
        }
        if header != (8 << 32) | u64::from(SSL) {
            client.write_all(&fatal("08004", "this listener requires TLS 1.3")).await?;
            return Ok(None);
        }
        client.write_all(b"S").await?;
    }
    let client = tls.accept(client).await?;
    if direct && client.get_ref().1.alpn_protocol() != Some(b"postgresql") {
        bail!("direct TLS requires PostgreSQL ALPN");
    }
    Ok(Some(client))
}

/// How a client has opened its connection.
struct Opening {
    /// Its first message to pass on.
    first: Vec<u8>,
    /// Encryption continues to Postgres. A connection terminated at this listener has visible messages instead.
    encrypted: bool,
    /// The connection on which Postgres was asked about encryption, and how often it was.
    backend: Option<TcpStream>,
    asked: u64,
}

/// Reads what a client says first, before anything is woken or counted for it: a cancel request must get through when all
/// connections are in use, and has no business waking a branch. None if that was all.
async fn opening(
    branch: &Arc<Branch>,
    client: &mut (impl AsyncRead + AsyncWrite + Unpin),
    terminated: bool,
) -> Result<Option<Opening>> {
    let (mut backend, mut asked) = (None, 0);
    loop {
        let mut first = vec![0u8; 8];
        hear(client, &mut first).await?;
        let word = |at: usize| u32::from_be_bytes([first[at], first[at + 1], first[at + 2], first[at + 3]]);
        let (length, code) = (word(0) as usize, word(4));
        match code {
            CANCEL if (12..=300).contains(&length) => {
                first.resize(length, 0);
                hear(client, &mut first[8..]).await?;
                cancel(branch, &first).await;
                return Ok(None);
            }
            SSL | GSS if !terminated && length == 8 => {
                // Only Postgres knows whether it is set up for that.
                let postgres = match &mut backend {
                    Some(postgres) => postgres,
                    none => none.insert(reach(branch).await?),
                };
                let mut answer = [0u8; 1];
                postgres.write_all(&first).await?;
                postgres.read_exact(&mut answer).await?;
                client.write_all(&answer).await?;
                asked += 1;
                if answer != *b"N" {
                    return Ok(Some(Opening { first: Vec::new(), encrypted: true, backend, asked }));
                }
            }
            _ if code >> 16 == 3 && (8..=10_000).contains(&length) => {
                first.resize(length, 0);
                hear(client, &mut first[8..]).await?;
                return Ok(Some(Opening { first, encrypted: false, backend, asked }));
            }
            _ if terminated => bail!("expected Postgres startup or cancel after TLS"),
            // A TLS hello that was not announced, or nothing that Postgres knows. It gets it as it is.
            _ => return Ok(Some(Opening { first, encrypted: true, backend, asked })),
        }
    }
}

/// Passes a cancel request on to where the session is. Postgres itself checks the key.
async fn cancel(branch: &Branch, request: &[u8]) {
    let pass_on = async |copy: Option<MachineId>| {
        // Longer than a snapshot stops a VM, and than a new copy takes to answer.
        let limit = Duration::from_secs(30);
        let passed = async {
            let mut postgres = match copy {
                Some(id) => vm::tunnel(&branch.client, &id, 5432).await?,
                None => vm::Pipe::tcp(vm::connect(branch.address, limit).await?),
            };
            postgres.write.write_all(request).await?;
            // Postgres closes once it has sent the signal, and the client waits for that.
            anyhow::Ok(postgres.read.read(&mut [0u8; 1]).await?)
        };
        let _ = timeout(limit, passed).await;
    };
    // By its secret too: once a dump has moved, production may give its process ID to another session.
    let named = |session: &&Arc<Session>| {
        session.wire.lock().unwrap().says.key.as_ref().is_some_and(|key| request[8..] == key[..])
    };
    let session = branch.sessions.lock().unwrap().iter().find(named).cloned();
    let mut place = Place::Production;
    if let Some(session) = session {
        // In this order: a session that is about to be held sees the mark.
        session.wire.lock().unwrap().cancel();
        session.release(Place::Production);
        place = session.place.borrow().clone();
    }
    let on_production = async {
        // Held, so that the branch stays awake until it is done.
        let asleep = branch.gate.read().await;
        if !*asleep {
            pass_on(None).await;
        }
    };
    match place {
        Place::Copy(copy) => pass_on(Some(copy)).await,
        // The client waits for the end of both.
        Place::Decided(copy) => drop(tokio::join!(on_production, pass_on(Some(copy)))),
        Place::Production | Place::Held => on_production.await,
    }
}

async fn session(branch: &Arc<Branch>, mut client: TcpStream, tls: Option<TlsAcceptor>) {
    let _ = (client.set_nodelay(true), SockRef::from(&client).set_keepalive(true));
    if let Some(tls) = tls {
        if let Ok(Ok(Some(mut stream))) = timeout(Duration::from_secs(60), negotiate(branch, client, tls)).await {
            connected(branch, &mut stream, true).await;
            let _ = timeout(Duration::from_secs(5), stream.shutdown()).await;
        }
    } else {
        connected(branch, &mut client, false).await;
    }
}

async fn connected(branch: &Arc<Branch>, client: &mut (impl AsyncRead + AsyncWrite + Unpin), terminated: bool) {
    let name = branch.name();
    let Ok(Some(opening)) = opening(branch, client, terminated).await else {
        return;
    };
    // A new client wakes the branch and then meets the cap: in that order sockets kept for clients that left are closed
    // before they can make a sleeping branch refuse someone.
    let Ok(awake) = branch.awake().await else {
        return;
    };
    if !slot(branch).await {
        if !opening.encrypted {
            let _ = client.write_all(&fatal("53300", "sorry, too many clients already")).await;
        }
        return eprintln!("{name}: refused a client, all {MAX_SOCKETS} connections are in use");
    }
    drop(awake);
    let backend = match opening.backend {
        Some(backend) => Ok(backend),
        None => reach(branch).await,
    };
    let Ok(mut backend) = backend else {
        return branch.socket_closed();
    };
    let _ = backend.set_nodelay(true);
    branch.touch();

    let (orders, ordered) = mpsc::channel(1);
    let session =
        Arc::new(Session { wire: Mutex::new(Wire::NEW), place: watch::Sender::new(Place::Production), orders });
    let shared = Shared {
        branch,
        session: session.clone(),
        encrypted: opening.encrypted,
        pen: tokio::sync::Mutex::new(None),
        // Counted while the last bytes are the client's.
        asking: Mutex::new(None),
        up: AtomicU64::new(8 * opening.asked + opening.first.len() as u64),
        left: AtomicBool::new(false),
        freed: AtomicBool::new(false),
    };
    let postgres_closed = {
        let _listed = (!opening.encrypted).then(|| Listed::new(branch, session));
        let (from_client, to_client) = tokio::io::split(client);
        let (from_postgres, mut to_postgres) = backend.split();
        let first = async {
            let _awake = branch.awake().await?;
            to_postgres.write_all(&opening.first).await?;
            anyhow::Ok(())
        };
        match first.await {
            Err(_) => false,
            Ok(()) => {
                let (down, due, ends, writing) = (opening.asked, Cursor::new(Vec::with_capacity(REPLY)), false, None);
                let down = Down { shared: &shared, from_postgres, to_client, down, due, ends, writing };
                tokio::select! {
                    _ = shared.to_backend(from_client, to_postgres) => false,
                    postgres_closed = down.run(ordered) => postgres_closed,
                }
            }
        }
    };
    if postgres_closed || shared.freed.load(Relaxed) {
        drop(backend);
        if !shared.freed.load(Relaxed) {
            branch.socket_closed();
        }
    } else {
        // An idle listener can disconnect while its wake probe is armed.
        let _ = SockRef::from(&backend).set_keepalive(false);
        branch.retire(backend).await;
    }
}

/// What the two directions of a session share.
struct Shared<'a> {
    branch: &'a Arc<Branch>,
    session: Arc<Session>,
    encrypted: bool,
    /// Only its holder may forward bytes from the client, to production or to a copy.
    pen: tokio::sync::Mutex<Option<vm::Writer>>,
    asking: Mutex<Option<Counted<'a>>>,
    /// How many bytes production has been sent on this connection.
    up: AtomicU64,
    /// The client has closed its end, but may still wait for an answer from a copy.
    left: AtomicBool,
    /// Production has ended the session of a dump that was moved, and its connection is counted no more.
    freed: AtomicBool,
}

impl<'a> Shared<'a> {
    /// Only the write to Postgres holds the gate. Waiting for another TLS record must not keep the VM awake.
    async fn to_backend(&self, mut from_client: impl AsyncRead + Unpin, mut to_postgres: WriteHalf<'_>) -> Result<()> {
        let branch = self.branch;
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            let mut read = from_client.read(&mut buffer).await?;
            let mut pen = self.pen.lock().await;
            if let Some(copy) = &mut *pen {
                if read == 0 {
                    self.left.store(true, Relaxed);
                    if !self.session.wire.lock().unwrap().open() {
                        return Ok(());
                    }
                    drop(pen);
                    return std::future::pending().await;
                }
                // Its goodbye is not for the copy: there a session that ends can take a transaction ID.
                let goodbye = self.asked(&buffer[..read]);
                copy.write_all(&buffer[..goodbye.unwrap_or(read)]).await?;
                if goodbye.is_some() {
                    return Ok(());
                }
                continue;
            }
            // Nobody's goodbye is a reason to wake a VM. An awake one is told: it may still have an answer to send.
            let awake = match branch.gate.try_read().ok().filter(|gate| !**gate) {
                Some(awake) => awake,
                None => {
                    if has_left(&mut from_client, &mut buffer, &mut read).await? && *branch.gate.read().await {
                        return Ok(());
                    }
                    branch.awake().await?
                }
            };
            if read == 0 {
                self.left.store(true, Relaxed);
                to_postgres.shutdown().await?;
                drop((awake, pen));
                return std::future::pending().await;
            }
            self.asked(&buffer[..read]);
            self.up.fetch_add(read as u64, Relaxed);
            to_postgres.write_all(&buffer[..read]).await?;
            branch.client_sent();
            *self.asking.lock().unwrap() = Some(Counted::new(&branch.asking));
        }
    }

    /// Follows what the client says, and tells where its goodbye begins.
    fn asked(&self, mut data: &[u8]) -> Option<usize> {
        if self.encrypted {
            return None;
        }
        let (mut wire, all) = (self.session.wire.lock().unwrap(), data.len());
        loop {
            let before = all - data.len();
            if wire.asks.cut(&mut data)?.kind == b'X' {
                return Some(before);
            }
        }
    }

    /// Follows what Postgres says, and tells whether an answer has ended in it.
    fn said(&self, mut data: &[u8]) -> bool {
        if self.encrypted {
            return false;
        }
        let mut wire = self.session.wire.lock().unwrap();
        let before = wire.says.ended;
        while wire.says.cut(&mut data).is_some() {}
        wire.says.ended > before
    }
}

/// A fatal error in Postgres's own form.
fn fatal(code: &str, message: &str) -> Vec<u8> {
    let body = format!("SFATAL\0VFATAL\0C{code}\0M{message}\0\0");
    [b"E", &(body.len() as u32 + 4).to_be_bytes()[..], body.as_bytes()].concat()
}

/// The way from Postgres to the client.
struct Down<'s, 'a, W> {
    shared: &'s Shared<'a>,
    from_postgres: ReadHalf<'s>,
    to_client: W,
    /// How many bytes production has sent on this connection.
    down: u64,
    /// Those that wait for the client. It may be slow to read, and must not keep its report here by that.
    due: Cursor<Vec<u8>>,
    /// The end of an answer is among them. What it says is done must reach the client, so nothing is risked until then.
    ends: bool,
    /// While some do, nothing is read from production, and it may have more.
    writing: Option<Counted<'a>>,
}

impl<W: AsyncWrite + Unpin> Down<'_, '_, W> {
    /// Says whether production has closed the connection. Else the client has.
    /// No gate on this way: a client that stops reading would hold it and block the next wake.
    async fn run(mut self, mut ordered: mpsc::Receiver<Order>) -> bool {
        let (shared, branch) = (self.shared, self.shared.branch);
        let mut probe = None;
        loop {
            tokio::select! {
                biased;
                Some(order) = ordered.recv() => {
                    let moved = self.follow(order).await;
                    shared.session.place.send_replace(Place::Production);
                    match moved {
                        Ok(()) => continue,
                        Err(error) => {
                            eprintln!("{}: a moved session ended: {error:#}", branch.name());
                            return false;
                        }
                    }
                }
                // On a sealed VM the first outbound notification after wake may wait for
                // traffic from this socket. Refresh the path without sending SQL or TLS data.
                _ = branch.woke.notified() => {
                    let keep = TcpKeepalive::new().with_time(Duration::from_secs(1));
                    let _ = SockRef::from(self.from_postgres.as_ref()).set_tcp_keepalive(&keep);
                    probe = Some(Box::pin(sleep(Duration::from_secs(3))));
                    continue;
                }
                _ = async { probe.as_mut().unwrap().await }, if probe.is_some() => {
                    let _ = SockRef::from(self.from_postgres.as_ref()).set_keepalive(false);
                    probe = None;
                    continue;
                }
                read = self.forward(None) => match read {
                    Ok(Some(0)) => return true,
                    Err(_) => return false,
                    _ => {}
                },
            }
        }
    }

    /// Keep the cursor across interruptions, including a pending TLS flush.
    async fn flush(&mut self) -> std::io::Result<()> {
        self.to_client.write_all_buf(&mut self.due).await?;
        self.to_client.flush().await?;
        self.due.get_mut().clear();
        self.due.set_position(0);
        (self.writing, self.ends) = (None, false);
        Ok(())
    }

    /// Normally forward in one turn. During a move, let follow record the
    /// overlap before flushing and observe each completed flush separately.
    async fn forward(&mut self, room: Option<usize>) -> std::io::Result<Option<usize>> {
        if !self.due.get_ref().is_empty() {
            self.flush().await?;
            return Ok(None);
        }
        let mut source = (&mut self.from_postgres).take(room.unwrap_or(REPLY) as u64);
        let n = source.read_buf(self.due.get_mut()).await.unwrap_or(0);
        self.shared.branch.touch();
        *self.shared.asking.lock().unwrap() = None;
        self.down += n as u64;
        self.ends |= self.shared.said(self.due.get_ref());
        if n > 0 {
            self.writing = Some(Counted::new(&self.shared.branch.writing));
            if room.is_none() {
                self.flush().await?;
            }
        }
        Ok(Some(n))
    }

    /// Carries out an order. Ok: the session's answers come from production again. An error ends it.
    async fn follow(&mut self, order: Order) -> Result<()> {
        let shared = self.shared;
        let mut place = shared.session.place.subscribe();
        // From here on a cancel ends the hold. One that came before has left its mark.
        shared.session.place.send_replace(Place::Held);
        // Its client is sending something, or has closed its end.
        let Ok(mut pen) = shared.pen.try_lock() else {
            return Ok(());
        };
        if shared.left.load(Relaxed) || self.ends {
            return Ok(());
        }
        let form = {
            let wire = shared.session.wire.lock().unwrap();
            let form = wire.single();
            let other = order.ended.is_some_and(|ended| wire.says.ended != ended || form.is_none());
            if other || wire.says.ending() || wire.cancelled() {
                return Ok(());
            }
            form
        };
        let dump = order.ended.is_none();
        let production = self.from_postgres.as_ref();
        let mut began = Instant::now();
        while option(production, libc::TIOCOUTQ).unwrap_or(1) > 0 {
            if began.elapsed() > Duration::from_millis(50) {
                return Ok(());
            }
            sleep(Duration::from_millis(2)).await;
        }
        let Ok(stamp) = stamp(production) else {
            return Ok(());
        };
        let held = Held { up: shared.up.load(Relaxed), down: self.down, stamp };
        if order.held.send(held).is_err() {
            return Ok(());
        }
        if let Some((reports, mut cut)) = order.cut {
            // Share one overlap budget across the move, even with many reports.
            let mut limit = MOST_KEPT / reports;
            // A fast report fills its half while the copy starts. Pause it then, as without streaming.
            let most = limit / 2;
            let mut allowed = None;
            let mut overlap = Vec::new();
            loop {
                let room = allowed.unwrap_or(most).saturating_sub(overlap.len()).min(REPLY);
                let bounded = allowed.is_some() || overlap.len() >= most;
                tokio::select! {
                    biased;
                    _ = place.wait_for(|p| *p == Place::Production) => return Ok(()),
                    _ = tokio::time::sleep_until((began + REMOTE_READY).into()), if bounded => return Ok(()),
                    msg = cut.recv() => match msg {
                        None => return Ok(()),
                        Some(Replay::Prefix(tx)) => {
                            limit = limit.saturating_sub(overlap.capacity());
                            if tx.send(std::mem::take(&mut overlap)).is_err() {
                                return Ok(());
                            }
                            began = Instant::now();
                            allowed = Some(0);
                        }
                        Some(Replay::Allow(n)) => allowed = Some(n.min(limit)),
                        Some(Replay::Cut(tx)) => {
                            if !bounded {
                                began = Instant::now();
                            }
                            if tx.send((began, overlap)).is_err() {
                                return Ok(());
                            }
                            break;
                        }
                    },
                    read = self.forward(Some(room)), if room > 0 || !self.due.get_ref().is_empty() => {
                        let Some(n) = read? else {
                            began = Instant::now();
                            continue;
                        };
                        if n == 0 {
                            bail!("production closed while the report was streaming");
                        }
                        if self.ends || shared.session.wire.lock().unwrap().says.ending() || overlap.len() + n > limit {
                            return Ok(());
                        }
                        if overlap.len() + n > overlap.capacity() && overlap.capacity() * 2 > limit {
                            overlap.reserve_exact(limit - overlap.len());
                        }
                        overlap.extend_from_slice(self.due.get_ref());
                    }
                }
            }
        }
        let verdict = tokio::select! {
            _ = place.wait_for(|place| *place == Place::Production) => return Ok(()),
            verdict = order.verdict => verdict,
        };
        let (mut berth, boundary, moved) = match verdict {
            Err(_) => return Ok(()),
            Ok(Verdict::Close) => bail!("production did not say whether it had ended the report there"),
            Ok(Verdict::Go { berth, boundary, moved }) => (berth, boundary, moved),
        };

        // Production has been told to end the report. The copy goes on once it has, so it must not sleep.
        self.writing.get_or_insert_with(|| Counted::new(&shared.branch.writing));
        // No read is allowed between the cut and this verdict.
        let Boundary { acknowledged, sent, started } = boundary;
        if self.down > sent {
            bail!("production passed the verified copy boundary during the hold");
        }
        let ahead = acknowledged.saturating_sub(self.down) as usize;
        let skip = self.down.saturating_sub(acknowledged) as usize;
        // What the copy will not send, because production had sent it; and what no copy may tell.
        let (mut late, mut aside) = (Vec::new(), Vec::new());
        let mut back = shared.session.wire.lock().unwrap().says.clone();
        let (end, mut ended, mut to_aside) = (back.ended + 1, None, false);
        let _ = SockRef::from(self.from_postgres.as_ref()).set_tcp_keepalive(&WATCH);
        let mut buffer = vec![0u8; 64 * 1024];
        while dump || ended.is_none() {
            let read = self.from_postgres.read(&mut buffer).await.unwrap_or(0);
            if read == 0 {
                break;
            }
            self.down += read as u64;
            let (mut first, mut rest) = buffer[..read].split_at(read.min(ahead - late.len()));
            late.extend_from_slice(first);
            while back.cut(&mut first).is_some() {}
            while let Some(piece) = back.cut(&mut rest) {
                if piece.first {
                    to_aside = matches!(piece.kind, b'A' | b'S') || back.ended == end && piece.kind != b'Z';
                }
                if to_aside {
                    aside.extend_from_slice(piece.raw);
                }
                // Now, because a notification may follow, and would begin something new.
                if back.ended == end && ended.is_none() {
                    ended = Some((back.completed, back.error));
                }
            }
            if aside.len() > MOST_KEPT {
                bail!("more notifications have come for it than pgfork keeps");
            }
        }
        let _ = SockRef::from(self.from_postgres.as_ref()).set_keepalive(false);
        self.shared.branch.touch();
        *shared.asking.lock().unwrap() = None;
        if !dump && ended.is_none() {
            bail!("production has ended the whole session");
        }
        // It may have been done all the same: the cancel came too late, or a function caught it. A simple one says so after
        // it has committed, and an error can still follow.
        let (completed, code) = ended.unwrap_or_default();
        let done = completed && (code.is_none() || form == Some(Form::Simple));
        if dump {
            // Closed now, while production is sure to be awake.
            let _ = SockRef::from(self.from_postgres.as_ref()).shutdown(Shutdown::Both);
            shared.freed.store(true, Relaxed);
            shared.branch.socket_closed();
        }
        if late.len() < ahead {
            bail!("production's connection broke before it had sent all of its part");
        }

        // The copy goes on.
        shared.session.place.send_replace(Place::Copy(berth.copy.machine.id.clone()));
        if !started {
            berth
                .write
                .as_mut()
                .context("the copy lost its writer")?
                .write_all(b"G")
                .await
                .context("telling the copy to go on")?;
        }
        let _ = moved.send(began.elapsed());
        if dump {
            *pen = berth.write.take();
            drop(pen);
        }
        self.pass_on(berth, dump, late, skip, done).await?;
        if !dump {
            shared.session.wire.lock().unwrap().says = back;
            self.to_client.write_all(&aside).await?;
            self.to_client.flush().await?;
        }
        Ok(())
    }

    /// Passes answers on: one for a single report, all until the end for a dump. It begins with what production had sent
    /// and the copy won't, and leaves out what the copy sends again. The end of an answer waits until it is sure that it
    /// is true at home. "Done" is, if nothing was changed in the copy, because that would be lost. An error says that
    /// nothing was changed at all, which nobody knows if production's run was `done` too.
    async fn pass_on(
        &mut self,
        mut berth: Berth,
        dump: bool,
        late: Vec<u8>,
        mut skip: usize,
        done: bool,
    ) -> Result<()> {
        let shared = self.shared;
        self.writing = None;
        self.flush().await?;
        let (mut read, mut buffer, mut from_copy) = (late.len(), late, false);
        // Its own, so that the shared one says that a request is answered only when the client has the answer.
        let mut says = shared.session.wire.lock().unwrap().says.clone();
        let (mut end, mut ending, mut dropped) = (Vec::new(), false, false);
        loop {
            let mut data = &buffer[skip.min(read)..read];
            skip -= read - data.len();
            while !data.is_empty() {
                let (mut pass, mut ended) = (Vec::new(), false);
                while !ended && let Some(piece) = says.cut(&mut data) {
                    if piece.first {
                        // Production has these too, and more of them.
                        dropped = from_copy && !dump && matches!(piece.kind, b'A' | b'S');
                        ending |= matches!(piece.kind, b'C' | b's' | b'Z') || done && piece.kind == b'E';
                    }
                    match (dropped, ending) {
                        (true, _) => {}
                        (_, true) => end.extend_from_slice(piece.raw),
                        _ => pass.extend_from_slice(piece.raw),
                    }
                    ended = piece.kind == b'Z' && piece.last;
                }
                self.to_client.write_all(&pass).await?;
                if end.len() > MOST_KEPT {
                    bail!("the end of an answer is longer than pgfork keeps");
                }
                if !ended {
                    continue;
                }
                let idle = says.status == b'I';
                berth.done = !dump;
                if dump && (idle || says.block_ended) {
                    let words = "a pg_dump that was moved to a copy cannot end its transaction there";
                    self.to_client.write_all(&fatal("25000", words)).await?;
                    bail!("{words}");
                }
                let unknown = done && says.error.is_some();
                let holds = idle && !unknown && (!says.completed || berth.copy.unchanged(berth.pid).await);
                if !dump && !holds {
                    if done {
                        bail!("its run on production was done too, and nobody knows what that one has changed");
                    }
                    let words = "something was changed in the copy that this report had been moved to, and nothing of \
                                 that was kept";
                    self.to_client.write_all(&fatal("40001", words)).await?;
                    bail!("{words}");
                }
                self.to_client.write_all(&end).await?;
                (end, ending) = (Vec::new(), false);
                if !dump {
                    return Ok(());
                }
                let mut wire = shared.session.wire.lock().unwrap();
                wire.says = says.clone();
                if shared.left.load(Relaxed) && !wire.open() {
                    bail!("its client has left");
                }
            }
            self.to_client.flush().await?;
            buffer.resize(64 * 1024, 0);
            read = tokio::select! {
                read = berth.read.read(&mut buffer) => read.context("reading from the copy")?,
                _ = berth.gone.wait_for(|gone| *gone) => 0,
            };
            if read == 0 {
                bail!("the copy's session ended");
            }
            from_copy = true;
        }
    }
}

/// A number that the kernel keeps about a connection.
fn option(stream: &TcpStream, which: libc::Ioctl) -> Result<i32> {
    let mut value: libc::c_int = 0;
    // SAFETY: the descriptor is open as long as `stream` is borrowed, and the kernel writes one int.
    let result = unsafe { libc::ioctl(stream.as_raw_fd(), which, &mut value) };
    if result < 0 { Err(std::io::Error::last_os_error().into()) } else { Ok(value) }
}

/// The time that the connection's next packet would carry. Those of the far end in the copy must not look older.
fn stamp(stream: &TcpStream) -> Result<u32> {
    let (mut value, mut size) = (0u32, size_of::<u32>() as libc::socklen_t);
    // SAFETY: the descriptor is open as long as `stream` is borrowed, and the kernel writes `size` bytes at most.
    let result = unsafe {
        libc::getsockopt(stream.as_raw_fd(), libc::IPPROTO_TCP, libc::TCP_TIMESTAMP, (&raw mut value).cast(), &mut size)
    };
    if result < 0 { Err(anyhow!(std::io::Error::last_os_error())) } else { Ok(value) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_copy_must_cover_every_byte_already_read() {
        let held = Held { up: 10, down: 100, stamp: 0 };
        assert_eq!(held.boundary("10 80 20\n").unwrap().acknowledged, 80);
        assert!(held.boundary("10 80 19\n").is_none());
    }

    #[tokio::test]
    async fn replay_must_match_and_leave_the_next_byte_for_the_client() {
        let mut held = Held { up: 10, down: 100, stamp: 0 };
        let mut boundary = held.boundary("10 98 2").unwrap();
        let mut copy = &b"ab1234567890xy"[..];
        let (tx, mut rx) = mpsc::channel(1);
        let mut commands = Vec::new();
        held.catch_up(&mut boundary, &mut copy, &mut commands, b"1234567890", Some(&tx)).await.unwrap();
        assert!(matches!(rx.try_recv(), Ok(Replay::Allow(1))));
        held.catch_up(&mut boundary, &mut copy, &mut commands, b"x", None).await.unwrap();
        assert_eq!(commands, b"G");
        assert_eq!((boundary.acknowledged, copy), (111, &b"y"[..]));

        held.down = 100;
        let mut boundary = held.boundary("10 101 1").unwrap();
        assert!(held.catch_up(&mut boundary, &mut &b"x3"[..], &mut commands, b"123", None).await.is_err());
        assert!(!boundary.started);
    }

    #[tokio::test]
    async fn only_a_client_that_closes_has_left() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut there = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let mut here = listener.accept().await.unwrap().0;
        let (mut client, _) = here.split();
        let mut buffer = [0; 64];
        there.write_all(&TERMINATE).await.unwrap();
        let mut read = client.read_exact(&mut buffer[..5]).await.unwrap();
        // So far the five bytes can be the middle of a message.
        assert!(!has_left(&mut client, &mut buffer, &mut read).await.unwrap());
        // And they are, if something follows.
        let late = async {
            sleep(Duration::from_millis(50)).await;
            there.write_all(b"more").await.unwrap();
            drop(there);
        };
        assert!(!tokio::join!(has_left(&mut client, &mut buffer, &mut read), late).0.unwrap());
        client.read_exact(&mut buffer[read..9]).await.unwrap();
        assert_eq!(&buffer[5..9], b"more");
        read = client.read(&mut buffer).await.unwrap();
        assert!(has_left(&mut client, &mut buffer, &mut read).await.unwrap());
    }
}
