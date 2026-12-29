//! Every call to Virtax goes through here, with a time limit and a checked result.

use std::collections::HashMap;
use std::future::IntoFuture;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use tokio::io::{AsyncBufRead, AsyncWrite, BufReader};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_stream::{Stream, StreamExt};
use tokio_util::io::{ReaderStream, StreamReader, simplex};
use virtax::{
    Arrival, Arriving, Bytes, Client, Disk, DiskId, DiskState, Ended, Error, Exec, Exhausted, Health, Machine,
    MachineId, Member, Membership, NetworkId, NodeName, Phase, Placement, Point, PointId, PointState, StoreId,
    TunnelTo, Typed, Written,
};

pub const TAG: &str = "pgfork";
/// The label on a copy of a disk that is some VM's history: that VM's id.
pub const HISTORY_OF: &str = "pgfork.history-of";
/// The label with the time at which such a copy was known to be complete.
pub const COPIED: &str = "pgfork.copied";
/// The worker's own record of each VM's memory layers.
const HELD: &str = "/var/lib/virtax/worker/held.json";
/// The most memory layers Virtax gives one VM.
pub const LAYER_LIMIT: usize = 64;

/// What pgfork keeps about a branch, stored as labels on its VM.
#[derive(Clone, Debug)]
pub struct Meta {
    pub branch: String,
    pub parent: String,
    pub port: u16,
    pub idle: u64,
    pub ready: bool,
    pub secret: String,
    /// Seconds between two copies of its disk; 0 keeps no history.
    pub history: u64,
}

impl Meta {
    /// The common labels, before adding a fork's migration record.
    pub fn labels(&self) -> [(&'static str, String); 7] {
        [
            ("pgfork.branch", self.branch.clone()),
            ("pgfork.parent", self.parent.clone()),
            ("pgfork.port", self.port.to_string()),
            ("pgfork.idle", self.idle.to_string()),
            ("pgfork.state", if self.ready { "ready" } else { "new" }.into()),
            ("pgfork.secret", self.secret.clone()),
            ("pgfork.history", self.history.to_string()),
        ]
    }

    pub fn of(machine: &Machine) -> Option<Self> {
        let label = |key: &str| machine.labels.get(key).cloned();
        Some(Self {
            branch: label("pgfork.branch")?,
            parent: label("pgfork.parent")?,
            port: label("pgfork.port")?.parse().ok()?,
            idle: label("pgfork.idle")?.parse().ok()?,
            ready: label("pgfork.state")? == "ready",
            secret: label("pgfork.secret")?,
            history: label("pgfork.history")?.parse().ok()?,
        })
    }
}

/// One call with a time limit; the SDK's waits have none of their own.
pub async fn within<T>(what: &str, secs: u64, call: impl IntoFuture<Output = Result<T, Error>>) -> Result<T> {
    match timeout(Duration::from_secs(secs), call.into_future()).await {
        Ok(answer) => answer.map_err(|error| anyhow!("{what}: {error}")),
        Err(_) => bail!("{what}: Virtax did not finish within {secs} s"),
    }
}

/// Asks for a VM to run, and asks again while Virtax says that no server has room for it. The worker measures its
/// memory every 10 s, so what a delete has just freed doesn't count yet.
pub async fn with_room(name: &str, patience: Duration, ask: impl Fn() -> Arriving) -> Result<Arrival, Error> {
    let (began, mut told) = (Instant::now(), false);
    loop {
        match ask().await {
            Err(Error::Exhausted(Exhausted::NoRoom { .. })) if began.elapsed() < patience => {
                if !std::mem::replace(&mut told, true) {
                    eprintln!("{name}: waiting for the server to have memory for it");
                }
                sleep(Duration::from_millis(250)).await
            }
            answer => return answer,
        }
    }
}

/// A wait on a machine: an Ok from the SDK can still mean it never got there.
pub async fn arrived(what: &str, secs: u64, wait: impl Future<Output = Result<Arrival, Error>>) -> Result<Machine> {
    match within(what, secs, wait).await? {
        Arrival::Arrived(machine) => Ok(machine),
        Arrival::CalledOff { why, .. } => bail!("{what}: Virtax called it off: {why}"),
        Arrival::Overtaken(machine) => {
            bail!("{what}: something else asked for the machine to be {} meanwhile", machine.wanted)
        }
    }
}

/// The machine once it is where it is wanted, or as it is when the time is up.
pub async fn settled(client: &Client, id: &MachineId, limit: Duration) -> Result<Machine> {
    let began = Instant::now();
    loop {
        let now = within("reading the machine", 5, client.machine(id).get()).await;
        if now.as_ref().is_ok_and(|now| now.phase == now.wanted) || began.elapsed() >= limit {
            return now;
        }
        sleep(Duration::from_millis(100)).await;
    }
}

/// Lets a paused VM run on. It tries for as long as it takes: until then the database stands still. Virtax refuses while
/// the pause is still under way.
pub async fn resume(client: &Client, id: &MachineId) {
    let machine = client.machine(id);
    while arrived("resuming the VM", 30, machine.resume().wait()).await.is_err() {
        match timeout(Duration::from_secs(5), machine.get()).await {
            // It runs, or somebody else has asked something else of it.
            Ok(Ok(now)) if now.wanted != Phase::Paused => return,
            Ok(Err(Error::Missing(_))) => return,
            _ => sleep(Duration::from_millis(50)).await,
        }
    }
}

/// A new machine's start, with the server's "no room" said in plain words after `patience`.
pub async fn started(name: &str, memory: Bytes, patience: Duration, ask: impl Fn() -> Arriving) -> Result<Machine> {
    let no_room = |why: Option<String>| {
        let why = why.map(|why| format!(" ({why})")).unwrap_or_default();
        // The worker reports a change of its memory only when it is more than 1 GiB.
        anyhow!("the server has no room for {name}: it needs {memory} of free memory, and up to 1 GiB more on top{why}")
    };
    match timeout(Duration::from_secs(60), with_room(name, patience, ask)).await {
        Err(_) => bail!("{name} did not start within 60 s"),
        Ok(Err(Error::Exhausted(Exhausted::NoRoom { why, .. }))) => Err(no_room(why)),
        Ok(Err(error)) => bail!("starting {name}: {error}"),
        Ok(Ok(Arrival::Arrived(machine))) => Ok(machine),
        Ok(Ok(Arrival::CalledOff { why, .. })) if why.contains("no worker has room") => Err(no_room(Some(why))),
        Ok(Ok(Arrival::CalledOff { why, .. })) => bail!("{name} did not start: {why}"),
        Ok(Ok(Arrival::Overtaken(machine))) => {
            bail!("{name} did not start: it is now wanted {}", machine.wanted)
        }
    }
}

/// Makes a disk and waits for it. `made` has its id from the start, so that a failure after that can still remove it.
pub async fn ready_disk(
    client: &Client,
    what: &str,
    secs: u64,
    make: impl IntoFuture<Output = Result<Disk, Error>>,
    made: &mut Option<DiskId>,
) -> Result<Disk> {
    let id = made.insert(within(what, secs, make).await?.id);
    let disk = within(what, secs, client.disk(&*id).ready()).await?;
    // ready() answers Ok for a failed disk too.
    match disk.state {
        DiskState::Ready => Ok(disk),
        DiskState::Failed { why } => bail!("{what}: the disk could not be made: {why}"),
        DiskState::Making { .. } => bail!("{what}: the disk is not ready"),
    }
}

/// A point once all of it is in the pool.
pub async fn ready_point(client: &Client, point: &Point, secs: u64) -> Result<Point> {
    let point = within("waiting for the snapshot", secs, client.point(point).ready()).await?;
    match point.state {
        PointState::Ready => Ok(point),
        PointState::Failed { why } => bail!("the snapshot could not be kept: {why}"),
        PointState::Keeping => bail!("the snapshot is not ready"),
    }
}

/// Runs SQL as the postgres user inside the VM, through its local socket, and returns what psql printed.
pub async fn psql(client: &Client, id: &MachineId, sql: &str, secs: u64) -> Result<String> {
    psql_in(client, id, "postgres", sql, secs).await
}

pub async fn psql_in(client: &Client, id: &MachineId, database: &str, sql: &str, secs: u64) -> Result<String> {
    // As a connection string, because psql would take some names for one.
    let database = format!("dbname='{}'", database.replace('\\', "\\\\").replace('\'', "\\'"));
    let psql = ["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-d", &database];
    exec(client, id, &psql, "postgres", sql, secs).await
}

/// Waits until Postgres takes commands. After a start from a copied disk it first replays its log.
pub async fn accepting(client: &Client, id: &MachineId, limit: Duration) -> Result<()> {
    let began = Instant::now();
    while let Err(error) = psql(client, id, "select 1", 5).await {
        if began.elapsed() > limit {
            return Err(error);
        }
        sleep(Duration::from_millis(100)).await;
    }
    Ok(())
}

/// Flushes the VM's files to its disk, so that a forced stop right after cannot lose them.
/// The image's start script, for one, adds the network login rule to pg_hba.conf without an fsync.
pub async fn sync(client: &Client, id: &MachineId) -> Result<()> {
    exec(client, id, &["sync"], "root", "", 30).await.map(drop)
}

/// All that a command is given to read.
pub fn typed(input: &[u8]) -> impl Stream<Item = Typed> + Send + 'static {
    let mut pieces: Vec<Typed> = input.chunks(1 << 16).map(|piece| Typed::Chunk(piece.to_vec())).collect();
    pieces.push(Typed::End);
    tokio_stream::iter(pieces)
}

pub async fn fingerprint(client: &Client, id: &MachineId) -> Result<String> {
    let dump = r"pg_dump --schema-only postgres | sed -E '/^\\(un)?restrict [[:alnum:]]+$/d' | sha256sum";
    let command = ["bash", "-o", "pipefail", "-c", dump];
    exec(client, id, &command, "postgres", "", 60).await.context("reading the schema")
}

#[derive(Debug)]
pub struct Unconfirmed(pub &'static str);

impl std::fmt::Display for Unconfirmed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

/// Runs a command inside the VM and returns its output. Only an exit code of 0 in the last message is success.
async fn exec(client: &Client, id: &MachineId, command: &[&str], user: &str, input: &str, secs: u64) -> Result<String> {
    let (program, began) = (command[0], Instant::now());
    let exec = Exec::new(command.iter().copied()).user(user).timeout(Duration::from_secs(secs));
    let run = async {
        let mut written = client.machine(id).exec(exec, typed(input.as_bytes())).await?;
        let (mut output, mut errors, mut ended) = (Vec::new(), Vec::new(), None);
        while let Some(part) = written.next().await {
            // Only the last message may say how it ended.
            ended = None;
            match part? {
                Written::Output(bytes) => output.extend(bytes),
                Written::Errors(bytes) => errors.extend(bytes),
                Written::Exited(how) => ended = Some(how),
                _ => {}
            }
        }
        Ok((output, errors, ended))
    };
    let (output, errors, ended) = within(&format!("running {program} in the VM"), secs + 5, run)
        .await
        .context(Unconfirmed("the VM did not confirm the outcome"))?;
    let errors = String::from_utf8_lossy(&errors);
    let error = match &ended {
        Some(Ended::Code(0)) => return Ok(String::from_utf8_lossy(&output).trim().to_owned()),
        Some(Ended::Code(code)) => anyhow!("{program} in the VM exited with code {code}: {}", errors.trim()),
        Some(Ended::Signal(_)) if began.elapsed().as_secs() >= secs => {
            anyhow!("{program} in the VM took longer than {secs} s")
        }
        Some(Ended::Signal(signal)) => anyhow!("{program} in the VM was ended by {signal}: {}", errors.trim()),
        None => anyhow!("{program} in the VM ended without an exit code: {}", errors.trim()),
    };
    // ON_ERROR_STOP exits 3 on a SQL error. Losing psql itself cannot establish a rollback.
    if program == "psql" && !(ended == Some(Ended::Code(3)) && output.is_empty()) {
        return Err(error.context(Unconfirmed("the VM did not confirm the outcome")));
    }
    Err(error)
}

/// A VM's memory layers, as the worker records them.
#[derive(Debug, PartialEq)]
pub struct Layers {
    /// The layer each region writes now; a snapshot or a sleep gives it a new name.
    pub own: Vec<String>,
    pub count: usize,
}

#[derive(Deserialize)]
struct Held {
    regions: Vec<Region>,
}

#[derive(Deserialize)]
struct Region {
    own: String,
    #[serde(default)]
    under: Vec<String>,
}

/// None when the worker holds no such VM, as while it sleeps.
fn parse_held(text: &str, id: &str) -> serde_json::Result<Option<Layers>> {
    let mut all: HashMap<String, serde_json::Value> = serde_json::from_str(text)?;
    let Some(entry) = all.remove(id) else {
        return Ok(None);
    };
    let held: Held = serde_json::from_value(entry)?;
    Ok(Some(Layers {
        count: held.regions.iter().map(|region| region.under.len() + 1).max().unwrap_or(0),
        own: held.regions.into_iter().map(|region| region.own).collect(),
    }))
}

pub async fn layers(id: &MachineId) -> Result<Option<Layers>> {
    let mut last = None;
    // A read can land in the middle of the worker's write.
    for _ in 0..50 {
        let text = match tokio::fs::read_to_string(HELD).await {
            Ok(text) => text,
            Err(error)
                if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::PermissionDenied) =>
            {
                return Ok(None);
            }
            Err(error) => return Err(error).with_context(|| format!("reading {HELD}")),
        };
        match parse_held(&text, id.as_str()) {
            Ok(layers) => return Ok(layers),
            Err(error) => last = Some(error),
        }
        sleep(Duration::from_millis(2)).await;
    }
    Err(anyhow!("{HELD} is not readable as JSON: {last:?}"))
}

/// Waits until Virtax has taken a snapshot of a paused VM: once memory and disk are frozen, the VM's top layer has a new
/// name.
pub async fn taken(id: &MachineId, before: &Layers) -> Result<()> {
    let asked = Instant::now();
    while asked.elapsed() < Duration::from_secs(20) {
        if layers(id).await?.context("the VM ended before Virtax took the snapshot")?.own != before.own {
            return Ok(());
        }
        sleep(Duration::from_millis(2)).await;
    }
    bail!("Virtax did not take the snapshot within 20 s")
}

// Virtax keeps 5% (at least 64 GiB, at most a quarter) of the space this worker
// can allocate. Accounting in bytes rounds the fractional segment towards safety.
fn worker_room(capacity: u64, used: u64) -> u64 {
    let kept = (capacity / 20).max(64 << 30).min(capacity / 4);
    capacity.saturating_sub(kept).saturating_sub(used)
}

/// Room above both reserves. Space already handed to a peer cannot fund this worker's next write.
pub async fn pool_room(client: &Client, worker: Option<&NodeName>) -> Result<u64> {
    let pool = within("reading the pool", 10, client.pool()).await?;
    let size: u64 = pool.volumes.iter().map(|volume| volume.size.get()).sum();
    let used: u64 = pool.volumes.iter().map(|volume| volume.used.get()).sum();
    let room = size.saturating_sub(pool.reserve.get()).saturating_sub(used);
    let Some(worker) = worker else { return Ok(room) };
    let mut capacity = 0;
    let mut local_used = 0;
    for volume in &pool.volumes {
        capacity += volume.size.get().saturating_sub(volume.handed.get());
        for share in &volume.by {
            if &share.node == worker {
                capacity += share.handed.get();
                local_used += share.used.get();
            }
        }
    }
    Ok(room.min(worker_room(capacity, local_used)))
}

pub fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

/// Why there is too little of the pool left to use more of it, if there is. A sleep can save the VM's whole memory, and
/// at the reserve Virtax gives disks no more space: Postgres then hangs on its next write.
pub async fn pool_full(client: &Client, memory: Bytes, worker: Option<&NodeName>) -> Result<Option<String>> {
    let (room, needed) = (pool_room(client, worker).await?, memory.get().saturating_add(1 << 30));
    Ok((room < needed).then(|| {
        format!(
            "the storage pool{} has {} above reserve, and pgfork stops at {}. Delete unused branches to free space",
            worker.map_or_else(String::new, |node| format!(" on {node}")),
            gib(room),
            gib(needed)
        )
    }))
}

/// The source and chosen destination. Only a single-worker cluster may keep the copy at home.
pub async fn copy_workers(client: &Client, id: &MachineId, memory: Bytes) -> Result<(NodeName, NodeName)> {
    let machine = client.machine(id);
    let (main, nodes) = tokio::try_join!(
        within("reading the source worker", 5, machine.get()),
        within("reading the workers", 10, client.nodes()),
    )?;
    let home = running_on(&main).context("the source has no stable running worker")?;
    let workers: Vec<_> = nodes
        .members
        .iter()
        .filter_map(|member| {
            let Member::Worker(worker) = member else { return None };
            let eligible = worker.health == Health::Alive
                && worker.membership == Membership::Serving
                && worker.placement == Placement::Included
                && worker.held.is_none()
                && worker.has.as_ref().is_none_or(|has| has.architecture == main.needs.architecture);
            let free = || Some(worker.memory_total?.get().saturating_sub(worker.memory_in_use?.get()));
            Some((&worker.name, if eligible { free() } else { None }))
        })
        .collect();
    let target = destination(home, &workers, memory)?;
    if &target != home
        && let Some(why) = pool_full(client, memory, Some(&target)).await?
    {
        bail!("{why}");
    }
    Ok((home.clone(), target))
}

fn destination(home: &NodeName, workers: &[(&NodeName, Option<u64>)], memory: Bytes) -> Result<NodeName> {
    if !workers.iter().any(|(name, _)| *name == home) {
        bail!("the source worker is missing from the cluster");
    }
    let (worker, free) = workers
        .iter()
        .copied()
        .filter(|(name, _)| workers.len() == 1 || *name != home)
        .filter_map(|(name, free)| Some((name, free?)))
        .max_by_key(|(_, free)| *free)
        .context("no eligible worker has reported its free memory for the copy")?;
    if free < memory.get() {
        bail!("a copy needs {memory} of free memory, and {worker} has {}", gib(free));
    }
    Ok(worker.clone())
}

/// An unpinned create or fork learns where its disk will grow only after placement.
pub async fn check_placement(client: &Client, machine: &Machine, target: Option<&NodeName>) -> Result<()> {
    let worker = running_on(machine).context("the new machine has no stable running worker")?;
    if let Some(target) = target {
        if worker != target {
            bail!("{} did not start on {target}", machine.name);
        }
    } else if let Some(why) = pool_full(client, machine.shape.memory, Some(worker)).await? {
        bail!("{why}");
    }
    Ok(())
}

pub fn running_on(machine: &Machine) -> Option<&NodeName> {
    if machine.phase != Phase::Running
        || machine.wanted != Phase::Running
        || machine.moving.is_some()
        || machine.arriving.is_some()
    {
        return None;
    }
    machine.on.as_ref()
}

pub type Reader = Box<dyn AsyncBufRead + Unpin + Send>;
pub type Writer = Box<dyn AsyncWrite + Unpin + Send>;

/// A helper connection or a cancel request. Ordinary database traffic keeps its original TCP socket.
pub struct Pipe {
    pub read: Reader,
    pub write: Writer,
}

impl Pipe {
    pub fn tcp(stream: TcpStream) -> Self {
        let (read, write) = stream.into_split();
        Self { read: Box::new(BufReader::new(read)), write: Box::new(write) }
    }
}

/// Backpressure in both directions without a pump task. Dropping the writer ends the request stream;
/// dropping an unfinished response cancels the tunnel in Virtax.
pub async fn tunnel(client: &Client, id: &MachineId, port: u16) -> Result<Pipe> {
    let (write, sent) = outgoing();
    let to = TunnelTo::Port { port, address: None };
    let incoming = within("opening a tunnel", 15, client.machine(id).tunnel(to, sent)).await?;
    Ok(Pipe { read: replies(incoming), write })
}

fn replies(incoming: impl Stream<Item = Result<Vec<u8>, Error>> + Send + Unpin + 'static) -> Reader {
    let bytes = incoming.map(|part| part.map(tokio_util::bytes::Bytes::from).map_err(std::io::Error::other));
    Box::new(StreamReader::new(bytes))
}

fn outgoing() -> (Writer, impl Stream<Item = Vec<u8>> + Send) {
    let (write, read) = simplex::new(64 * 1024);
    let sent = ReaderStream::with_capacity(read, 64 * 1024).map_while(|part| part.ok().map(|bytes| bytes.to_vec()));
    (Box::new(write), sent)
}

/// The address of the VM's Postgres.
pub fn address(machine: &Machine) -> Result<SocketAddr> {
    let address = machine.shape.nets().find_map(|net| net.address.as_deref());
    let address = address.with_context(|| format!("the machine {} has no address", machine.id))?;
    Ok(SocketAddr::new(address.parse()?, 5432))
}

/// Connects once the VM answers. A SYN sent too early is lost and only repeated after 1 s, so try often.
pub async fn connect(address: SocketAddr, limit: Duration) -> Result<TcpStream> {
    let began = Instant::now();
    loop {
        // A little longer each time, because on a very busy server the answer can take a while too.
        let patience = Duration::from_millis(20).max(began.elapsed() / 5);
        match timeout(patience, TcpStream::connect(address)).await {
            Ok(Ok(stream)) => return Ok(stream),
            _ if began.elapsed() > limit => {
                bail!("Postgres at {address} did not answer within {} s", limit.as_secs())
            }
            Ok(Err(_)) => sleep(Duration::from_millis(20)).await,
            Err(_) => {}
        }
    }
}

/// Removes one thing. Gone already counts as done, and a refusal is retried, as a disk its worker has not let go yet.
async fn remove<T, F: Future<Output = Result<T, Error>>>(what: String, call: impl Fn() -> F) -> Result<()> {
    let began = Instant::now();
    loop {
        let error = match timeout(Duration::from_secs(10), call()).await {
            Ok(Ok(_)) | Ok(Err(Error::Missing(_))) => return Ok(()),
            Ok(Err(error)) => error.to_string(),
            Err(_) => "no answer from Virtax".into(),
        };
        if began.elapsed() > Duration::from_secs(15) {
            bail!("removing {what}: {error}");
        }
        sleep(Duration::from_millis(250)).await;
    }
}

pub async fn remove_disk(client: &Client, disk: &DiskId) -> Result<()> {
    remove(format!("the disk {disk}"), || {
        let handle = client.disk(disk);
        async move { handle.remove().await }
    })
    .await
}

pub async fn remove_point(client: &Client, point: &PointId) -> Result<()> {
    remove(format!("the snapshot {point}"), || {
        let handle = client.point(point);
        async move { handle.remove().await }
    })
    .await
}

pub async fn remove_network(client: &Client, network: &NetworkId) -> Result<()> {
    remove(format!("the network {network}"), || {
        let handle = client.network(network);
        async move { handle.remove().await }
    })
    .await
}

pub async fn remove_store(client: &Client, store: &StoreId) -> Result<()> {
    remove(format!("the secret store {store}"), || {
        let handle = client.store(store);
        async move { handle.remove_store().await }
    })
    .await
}

/// Reports a clean-up that failed. The daemon tries it again when it next starts.
pub fn left_behind(result: Result<()>) {
    if let Err(error) = result {
        eprintln!("left behind: {error:#}");
    }
}

/// Removes a VM with its disks and its networks. Virtax removes only a stopped or sleeping VM.
/// An error means the VM is still there.
pub async fn destroy(client: &Client, machine: &Machine) -> Result<()> {
    let handle = client.machine(&machine.id);
    // A VM that was only just made says "stopped" too, but it wants to run.
    if let Ok(now) = within("reading the machine", 10, handle.get()).await
        && !(matches!(now.phase, Phase::Hibernated | Phase::Stopped) && now.wanted == now.phase)
    {
        // Virtax first finishes a merge of the VM's memory layers.
        arrived("stopping the machine", 120, handle.stop().force().wait()).await?;
    }
    remove(format!("the machine {}", machine.id), || handle.remove().into_future()).await?;
    for block in machine.shape.blocks() {
        left_behind(remove_disk(client, &block.disk).await);
    }
    for net in machine.shape.nets() {
        left_behind(remove_network(client, &net.network).await);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_writes_stop_at_the_workers_own_reserve() {
        // 63 free 64 MiB segments on a 16 GiB worker, with 65.7 GiB free cluster-wide.
        assert_eq!(worker_room(16 << 30, 193 << 26), 0);
        assert_eq!(worker_room(64 << 30, 36 << 26), 48 * (1 << 30) - (36 << 26));
    }

    #[test]
    fn the_roomiest_other_worker_or_home_only_when_alone() {
        let (home, a, b) = (NodeName::from("home"), NodeName::from("a"), NodeName::from("b"));
        let source = (&home, Some(100));
        let memory = Bytes::new(20);
        assert_eq!(destination(&home, &[source], memory).unwrap(), home);
        assert_eq!(destination(&home, &[source, (&a, Some(30)), (&b, Some(20))], memory).unwrap(), a);
        assert!(destination(&home, &[source, (&a, None), (&b, Some(19))], memory).is_err());
    }

    #[tokio::test]
    async fn tunnel_drains_before_eof_and_rejects_writes_after_drop() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut write, sent) = outgoing();
        let mut read = replies(sent.map(Ok));
        let data = vec![42; 100_000];
        let mut received = Vec::new();
        let send = async {
            write.write_all(&data).await.unwrap();
            drop(write);
        };
        timeout(Duration::from_secs(2), async {
            let ((), count) = tokio::join!(send, read.read_to_end(&mut received));
            assert_eq!(count.unwrap(), data.len());
        })
        .await
        .unwrap();
        assert_eq!(received, data);
        let (mut write, sent) = outgoing();
        drop(sent);
        assert!(write.write_all(b"gone").await.is_err());
    }

    #[test]
    fn held_counts_the_layers_under_the_top_one() {
        let text = r#"{"mch_a": {"regions": [{"name": "region-12", "at": 0, "size": 1073741824,
            "under": ["mch_a.1", "mch_a.2", "mch_a.3"], "own": "mch_a.4"}], "taps": ["t"]},
            "mch_b": {"anything": 1}}"#;
        let layers = parse_held(text, "mch_a").unwrap().unwrap();
        assert_eq!(layers, Layers { own: vec!["mch_a.4".into()], count: 4 });
        assert_eq!(parse_held(text, "mch_asleep").unwrap(), None);
    }

    #[test]
    fn a_half_written_held_file_is_an_error_to_retry() {
        assert!(parse_held(r#"{"mch_a": {"regions": [{"own": "#, "mch_a").is_err());
        assert!(parse_held(r#"{"mch_a": {"regions": [{"under": []}]}}"#, "mch_a").is_err());
    }
}
