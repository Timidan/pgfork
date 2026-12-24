//! One port per branch. Bytes pass through untouched, so TLS, SCRAM and cancel requests need no code here.

use std::io::ErrorKind;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use socket2::SockRef;
use tokio::io::{AsyncReadExt, AsyncWriteExt, Interest};
use tokio::net::tcp::ReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

use crate::branch::Branch;
use crate::vm;

pub const MAX_CONNECTIONS: usize = 100;
/// Five connections stay free, so that pgfork's own psql always gets in.
const MAX_SOCKETS: usize = MAX_CONNECTIONS - 5;
/// What a Postgres client sends before it closes: Terminate, 'X' and a length of 4.
const TERMINATE: [u8; 5] = [b'X', 0, 0, 0, 4];

/// Whether a client has left, with nothing more to say than goodbye. The same bytes can also be the middle of a message,
/// so they count only if the client then closes its end, which takes it a moment, and nothing came after them.
async fn has_left(client: &mut ReadHalf<'_>) -> std::io::Result<bool> {
    let began = Instant::now();
    let mut first = [0u8; TERMINATE.len() + 1];
    loop {
        // In this order: once the end has come, all that was sent before it is here too.
        let closed = client.ready(Interest::READABLE).await?.is_read_closed();
        match client.peek(&mut first).await? {
            0 => return Ok(true),
            waiting if first[..waiting] != TERMINATE => return Ok(false),
            _ if closed => return Ok(true),
            _ if began.elapsed() > Duration::from_secs(1) => return Ok(false),
            _ => sleep(Duration::from_millis(10)).await,
        }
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

pub async fn serve(branch: Arc<Branch>, listener: TcpListener) {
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
        let (branch, mut gone) = (branch.clone(), branch.gone.subscribe());
        tokio::spawn(async move {
            let _counted = Counted::new(&branch.clients);
            tokio::select! {
                _ = gone.changed() => {}
                _ = session(&branch, client) => {}
            }
        });
    }
}

/// Takes a connection slot, waiting up to a second for one that Postgres is just closing.
async fn slot(branch: &Branch) -> bool {
    let began = Instant::now();
    loop {
        let take = |open| (open < MAX_SOCKETS).then_some(open + 1);
        if branch.sockets.try_update(Relaxed, Relaxed, take).is_ok() {
            return true;
        }
        let left = Duration::from_secs(1).saturating_sub(began.elapsed());
        if left.is_zero() || timeout(left, branch.socket_freed.notified()).await.is_err() {
            return false;
        }
    }
}

async fn session(branch: &Arc<Branch>, mut client: TcpStream) {
    let name = branch.name();
    // A new client wakes the branch, then meets the cap, then connects, all under the guard: in that order
    // sockets kept for clients that left are closed before they can make a sleeping branch refuse someone.
    let mut checked = false;
    let mut backend = loop {
        let Ok(awake) = branch.awake().await else {
            return;
        };
        if !slot(branch).await {
            return eprintln!("{name}: refused a client, all {MAX_SOCKETS} connections are in use");
        }
        match vm::connect(branch.address, Duration::from_secs(5)).await {
            Ok(backend) => break backend,
            Err(error) => {
                branch.socket_closed();
                drop(awake);
                if checked {
                    return eprintln!("{name}: {error:#}");
                }
                // Somebody with `vx` may have put it to sleep a moment ago.
                branch.check().await;
                checked = true;
            }
        }
    };
    // Postgres notices a client that vanished by keepalives, but from here it sees only the proxy.
    let _ = (client.set_nodelay(true), backend.set_nodelay(true), SockRef::from(&client).set_keepalive(true));
    branch.touch();

    // Counted while the last bytes are the client's.
    let asking = Mutex::new(None);
    let postgres_closed = {
        let (mut from_client, mut to_client) = client.split();
        let (mut from_postgres, mut to_postgres) = backend.split();
        // Each write to Postgres holds the gate shared, so the branch cannot go to sleep under it.
        let to_backend = async {
            let mut buffer = vec![0u8; 64 * 1024];
            loop {
                from_client.readable().await?;
                // Without waiting for a wake that is under way: awake() then takes that wake's result.
                let maybe_asleep = branch.gate.try_read().map_or(true, |gate| *gate);
                // Nobody's goodbye is a reason to wake a VM. An awake one is told: it may still have an answer to send.
                if maybe_asleep && has_left(&mut from_client).await? && *branch.gate.read().await {
                    return anyhow::Ok(());
                }
                let awake = branch.awake().await?;
                // Never wait for the client with the guard held: that would keep the branch awake for good.
                match from_client.try_read(&mut buffer) {
                    Ok(0) => {
                        // The client may still wait for an answer. Once Postgres has sent everything, it closes too.
                        to_postgres.shutdown().await?;
                        drop(awake);
                        return std::future::pending().await;
                    }
                    Ok(read) => {
                        to_postgres.write_all(&buffer[..read]).await?;
                        branch.client_sent();
                        *asking.lock().unwrap() = Some(Counted::new(&branch.asking));
                    }
                    Err(error) if error.kind() == ErrorKind::WouldBlock => {}
                    Err(error) => return Err(error.into()),
                }
                drop(awake);
            }
        };
        // No gate on the way back: a client that stops reading would hold it and block the next wake.
        let to_client = async {
            let mut buffer = vec![0u8; 64 * 1024];
            loop {
                let read = from_postgres.read(&mut buffer).await.unwrap_or(0);
                branch.touch();
                *asking.lock().unwrap() = None;
                if read == 0 {
                    return true;
                }
                let _writing = Counted::new(&branch.writing);
                if to_client.write_all(&buffer[..read]).await.is_err() {
                    return false;
                }
            }
        };
        tokio::select! {
            _ = to_backend => false,
            postgres_closed = to_client => postgres_closed,
        }
    };
    if postgres_closed {
        drop(backend);
        branch.socket_closed();
    } else {
        branch.retire(backend).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_a_client_that_closes_has_left() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut there = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let mut here = listener.accept().await.unwrap().0;
        let (mut client, _) = here.split();
        there.write_all(&TERMINATE).await.unwrap();
        // So far the five bytes can be the middle of a message.
        assert!(!has_left(&mut client).await.unwrap());
        // And they are, if something follows.
        let late = async {
            sleep(Duration::from_millis(50)).await;
            there.write_all(b"more").await.unwrap();
            drop(there);
        };
        assert!(!tokio::join!(has_left(&mut client), late).0.unwrap());
        client.read_exact(&mut [0u8; 4]).await.unwrap();
        assert!(!has_left(&mut client).await.unwrap());
        client.read_exact(&mut [0u8; 5]).await.unwrap();
        assert!(has_left(&mut client).await.unwrap());
    }
}
