//! The daemon: start-up recovery, and the commands that arrive on its socket.

use std::collections::{BTreeMap, HashSet};
use std::fs::Permissions;
use std::net::IpAddr;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, PermissionsExt};
use std::os::unix::net;
use std::path::Path;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use rustix::process::{Resource, getrlimit, setrlimit};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixListener, UnixStream};
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_rustls::TlsAcceptor;
use virtax::{
    Bytes, Client, CreateOci, Disk, DiskId, Egress, Machine, Net, NetworkId, NodeName, Phase, Point, SecretFile, Size,
    StoreId,
};

use crate::branch::{Branch, age};
use crate::proxy::{self, Place};
use crate::vm::{self, COPIED, HISTORY_OF, Meta, TAG, within};
use crate::{Reply, Request, cleanup, guard, merge, moving};

const PASSWORD_FILE: &str = "/run/secrets/postgres-password";
/// Virtax takes ports below this and from 30000 on the server.
const FIRST_PORT: u16 = 5432;
const FORKS_AT_ONCE: usize = 4;
/// How long a new branch waits for memory that a delete has just freed.
const PATIENCE: Duration = Duration::from_secs(12);
/// The name of every VM's network card.
const NET: &str = "eth0";

/// What a fork is made from.
pub enum Source {
    /// Memory and disk of one instant: the fork carries on where its parent was.
    Snapshot(Point),
    /// A disk from history: Postgres starts on it.
    Copy(Disk),
}

pub struct Daemon {
    pub client: Client,
    images: BTreeMap<u8, DiskId>,
    listen: IpAddr,
    tls: Option<TlsAcceptor>,
    /// A name without a branch is being made, or could not be opened when the daemon started.
    branches: Mutex<BTreeMap<String, Option<Arc<Branch>>>>,
    /// Those of the branches that could not be opened. On another branch their clients would get in with the same password.
    kept_ports: Mutex<HashSet<u16>>,
}

/// Serves until it is asked to stop.
pub async fn serve(
    listen: IpAddr,
    socket: &Path,
    tls: Option<TlsAcceptor>,
    image_disks: Vec<String>,
) -> Result<String> {
    // A session is two open files, also while its branch sleeps. At the usual limit of 1,024 the 503rd would fail.
    let mut files = getrlimit(Resource::Nofile);
    files.current = files.maximum;
    setrlimit(Resource::Nofile, files).context("raising the limit of open files")?;
    // Held for as long as it runs: a second daemon would delete what the first one is in the middle of making.
    let name = net::SocketAddr::from_abstract_name("pgfork")?;
    let _only = match net::UnixListener::bind_addr(&name) {
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            bail!("another `pgfork serve` is running on this server")
        }
        result => result.context("binding the pgfork daemon lock socket")?,
    };
    let client = Client::from_env().await.context("connecting to Virtax; set VIRTAX_API and VIRTAX_API_KEY")?;
    let mut images = BTreeMap::new();
    for id in image_disks {
        let disk = within("checking --image-disk", 10, client.disk(DiskId::from(id)).get()).await?;
        if disk.pinned.is_none()
            || disk.state != virtax::DiskState::Ready
            || disk.tags.iter().any(|tag| tag == TAG)
            || disk.labels.contains_key("pgfork.branch")
        {
            bail!("--image-disk {} must be ready, pinned and independent of pgfork", disk.id);
        }
        let image = disk.says.as_ref().context("--image-disk must be made from a Postgres image")?;
        let major = (16..=19)
            .find(|v| image.image == format!("docker.io/library/postgres:{v}"))
            .context("--image-disk must use docker.io/library/postgres:16 through :19")?;
        if images.insert(major, disk.id).is_some() {
            bail!("more than one --image-disk for PostgreSQL {major}");
        }
    }
    if let Some(folder) = socket.parent() {
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(folder)?;
    }
    // Left by a daemon that was killed. Anything else there is somebody's file, and the next line fails.
    if std::fs::symlink_metadata(socket).is_ok_and(|file| file.file_type().is_socket()) {
        std::fs::remove_file(socket)?;
    }
    let commands = UnixListener::bind(socket).with_context(|| format!("opening {}", socket.display()))?;
    std::fs::set_permissions(socket, Permissions::from_mode(0o600))?;
    let daemon =
        Arc::new(Daemon { client, images, listen, tls, branches: Mutex::default(), kept_ports: Mutex::default() });
    daemon.recover().await?;
    eprintln!("pgfork serves {} branches; commands on {}", daemon.all().len(), socket.display());
    let (mut interrupt, mut terminate) = (signal(SignalKind::interrupt())?, signal(SignalKind::terminate())?);
    loop {
        let accepted = tokio::select! {
            accepted = commands.accept() => accepted,
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
        };
        let Ok((stream, _)) = accepted else {
            sleep(Duration::from_millis(100)).await;
            continue;
        };
        // The work belongs to this task, not to the connection: a command that hangs up still finishes.
        tokio::spawn(daemon.clone().answer(stream));
    }
    // A snapshot pauses its VM for a moment, and a VM left paused stands still until the next start. So this waits for
    // each branch's locks, and never gives them back. All else that a stop can leave behind, recover() puts right.
    let (all, mut turns, mut locks) = (daemon.all(), Vec::new(), Vec::new());
    let moved = async {
        for branch in &all {
            turns.push(branch.moving.lock().await);
        }
    };
    let moved = timeout(Duration::from_secs(10), moved).await.is_ok();
    let quiet = async {
        for branch in &all {
            locks.push(branch.ops.lock().await);
        }
    };
    let quiet = timeout(Duration::from_secs(10), quiet).await.is_ok();
    std::mem::forget((turns, locks));
    // Their reports have lost their clients.
    let copies = async {
        for branch in &all {
            let copies = branch.copies.lock().unwrap().clone();
            for copy in copies {
                vm::left_behind(copy.delete(branch).await);
            }
        }
    };
    let _ = timeout(Duration::from_secs(10), copies).await;
    let gone = all.iter().all(|branch| branch.copies.lock().unwrap().is_empty());
    if !(moved && quiet && gone) {
        bail!(
            "stopped in the middle of its work. The next start lets a paused VM run on and deletes a copy that is left"
        );
    }
    Ok("pgfork has stopped, and the databases run on".into())
}

fn valid(name: &str) -> Result<()> {
    let ok = (1..=40).contains(&name.len())
        && name.starts_with(|first: char| first.is_ascii_lowercase())
        && name.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if !ok {
        bail!("{name:?} is not a branch name: use 1 to 40 of a-z, 0-9 and -, starting with a letter");
    }
    Ok(())
}

pub fn random_password() -> Result<String> {
    use std::io::Read;
    let mut bytes = [0u8; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
}

impl Daemon {
    fn all(&self) -> Vec<Arc<Branch>> {
        self.branches.lock().unwrap().values().flatten().cloned().collect()
    }

    pub fn branch(&self, name: &str) -> Result<Arc<Branch>> {
        match self.branches.lock().unwrap().get(name) {
            Some(Some(branch)) => Ok(branch.clone()),
            Some(None) => bail!(
                "{name} is still being made, or it could not be opened when the daemon started. In that case the \
                 daemon's log says why, and a restart tries again"
            ),
            None => bail!("there is no branch named {name}"),
        }
    }

    fn reserve(&self, names: &[String]) -> Result<()> {
        let mut branches = self.branches.lock().unwrap();
        if let Some(taken) = names.iter().find(|name| branches.contains_key(*name)) {
            bail!("a branch named {taken} exists already");
        }
        if names.iter().collect::<HashSet<_>>().len() != names.len() {
            bail!("each new branch needs its own name");
        }
        branches.extend(names.iter().map(|name| (name.clone(), None)));
        Ok(())
    }

    /// Takes the lowest free port. The bound socket itself keeps it for the branch.
    async fn bind(&self) -> Result<(TcpListener, u16)> {
        let kept = self.kept_ports.lock().unwrap().clone();
        for port in (FIRST_PORT..FIRST_PORT + 1000).filter(|port| !kept.contains(port)) {
            if let Ok(listener) = TcpListener::bind((self.listen, port)).await {
                return Ok((listener, port));
            }
        }
        bail!("no port from {FIRST_PORT} to {} is free on {}", FIRST_PORT + 999, self.listen)
    }

    fn url(&self, port: u16, password: &str) -> String {
        let address = std::net::SocketAddr::new(self.listen, port);
        let options = if self.tls.is_some() { "?sslmode=verify-full" } else { "" };
        format!("postgres://postgres{password}@{address}/postgres{options}")
    }

    fn open(&self, branch: Arc<Branch>, listener: TcpListener) {
        branch.touch();
        self.branches.lock().unwrap().insert(branch.name(), Some(branch.clone()));
        tokio::spawn(proxy::serve(branch.clone(), listener, self.tls.clone()));
        tokio::spawn(branch.tend());
    }

    /// On start: nothing survives from the last run except what Virtax holds, so put that in order.
    async fn recover(self: &Arc<Self>) -> Result<()> {
        let client = &self.client;
        // An order that the last run gave just before it was killed is in no list until Virtax has agreed on it. It takes
        // one after the other, so once it has looked for a network that doesn't exist, those before are through.
        if let Err(error) = vm::remove_network(client, &NetworkId::from("pgfork-start")).await {
            eprintln!("an order of the last run may still come through: {error:#}");
        }
        let (mut keep_history, mut disks, mut networks, mut stores) =
            (HashSet::new(), HashSet::new(), HashSet::new(), HashSet::new());
        // Now, because the first branch that opens may begin a new copy for its history.
        let all_disks = within("listing disks", 30, client.disks().list().tag(TAG)).await;
        let mut found = within("listing machines", 30, client.machines().list().tag(TAG)).await?;
        // The paused ones first: the last run ended in the middle of their snapshot, and their databases stand still.
        found.sort_by_key(|machine| machine.wanted != Phase::Paused);
        for machine in found {
            // A VM that somebody started from a branch's snapshot has the branch's labels, but not its name.
            let meta = Meta::of(&machine).filter(|meta| meta.branch == machine.name);
            if meta.as_ref().is_some_and(|meta| !meta.ready) {
                // Made by a create or a fork that never finished.
                eprintln!("removing the unfinished machine {} ({})", machine.name, machine.id);
                vm::left_behind(vm::destroy(client, &machine).await);
                continue;
            }
            if meta.as_ref().is_none_or(|meta| meta.history > 0) {
                keep_history.insert(machine.id.to_string());
            }
            disks.extend(machine.shape.blocks().map(|block| block.disk.clone()));
            networks.extend(machine.shape.nets().map(|net| net.network.clone()));
            stores.extend(machine.labels.get("pgfork.secret").cloned());
            let Some(meta) = meta else {
                eprintln!("{} ({}) is left alone: it is no branch that this pgfork made", machine.name, machine.id);
                continue;
            };
            // One that cannot open keeps its name and everything it has, and does not stop the others.
            let (name, port) = (meta.branch.clone(), meta.port);
            self.branches.lock().unwrap().insert(name.clone(), None);
            if let Err(error) = self.reopen(machine, meta).await {
                eprintln!("{name}: not opened: {error:#}");
                self.kept_ports.lock().unwrap().insert(port);
            }
        }
        // Whatever else carries the tag was left behind by work that never finished. A copy or a snapshot that somebody
        // made of a branch has the tag too, but no name from here.
        let ours = |name: &str| name.starts_with("pgfork-");
        for point in within("listing snapshots", 30, client.points().list().tag(TAG)).await? {
            if ours(&point.name) {
                vm::left_behind(vm::remove_point(client, &point.id).await);
            }
        }
        for disk in all_disks? {
            let history = disk.labels.get(HISTORY_OF).is_some_and(|of| keep_history.contains(of))
                && disk.labels.contains_key(COPIED);
            if ours(&disk.name) && !history && !disks.contains(&disk.id) {
                vm::left_behind(vm::remove_disk(client, &disk.id).await);
            }
        }
        for network in within("listing networks", 30, client.networks().list().tag(TAG)).await? {
            if !networks.contains(&network.id) {
                vm::left_behind(vm::remove_network(client, &network.id).await);
            }
        }
        for store in within("listing secret stores", 30, client.secrets().list_stores().tag(TAG)).await? {
            if !stores.contains(store.id.as_str()) {
                vm::left_behind(vm::remove_store(client, &store.id).await);
            }
        }
        Ok(())
    }

    async fn reopen(self: &Arc<Self>, machine: Machine, meta: Meta) -> Result<()> {
        // Before all that can fail, because its database stands still.
        let (client, id, paused) = (self.client.clone(), machine.id.clone(), machine.wanted == Phase::Paused);
        let resumed = tokio::spawn(async move {
            if paused {
                vm::resume(&client, &id).await;
            }
        });
        // A sleep or a wake cut short by the last stop finishes by itself.
        let machine = vm::settled(&self.client, &machine.id, Duration::from_secs(30)).await?;
        let listener = TcpListener::bind((self.listen, meta.port))
            .await
            .with_context(|| format!("opening port {} for it", meta.port))?;
        let branch = Branch::new(self.client.clone(), &machine, meta)?;
        branch.stale.store(machine.wanted != Phase::Stopped, Relaxed);
        let asleep = *branch.gate.read().await;
        if machine.wanted == Phase::Stopped {
            eprintln!("{}", branch.stopped());
        }
        let daemon = self.clone();
        let opened = tokio::spawn(async move {
            let _ = resumed.await;
            // Those of a sleeping branch end when it wakes.
            if !asleep && machine.wanted != Phase::Stopped {
                branch.end_stale_sessions().await;
            }
            daemon.open(branch, listener);
        });
        // One that takes longer opens later, and does not keep the others waiting.
        let _ = timeout(Duration::from_secs(30), opened).await;
        Ok(())
    }

    async fn answer(self: Arc<Self>, stream: UnixStream) {
        let (read, mut write) = stream.into_split();
        let Ok(Some(line)) = BufReader::new(read).lines().next_line().await else {
            return;
        };
        let result = match serde_json::from_str(&line) {
            Ok(request) => self.run(request).await,
            Err(error) => Err(error.into()),
        };
        let reply = match result {
            Ok(text) => Reply { ok: true, text },
            Err(error) => Reply { ok: false, text: format!("{error:#}") },
        };
        let _ = write.write_all(serde_json::to_string(&reply).unwrap_or_default().as_bytes()).await;
    }

    async fn run(self: &Arc<Self>, request: Request) -> Result<String> {
        match request {
            Request::Create { name, postgres, worker, cpus, memory, disk, idle, password } => {
                valid(&name)?;
                if !(16..=19).contains(&postgres) {
                    bail!("expected PostgreSQL 16 through 19");
                }
                self.reserve(std::slice::from_ref(&name))?;
                let size = Size::new(cpus, Bytes::new(memory));
                let made = self
                    .create(&name, worker.map(NodeName::from), (size, Bytes::new(disk)), postgres, idle, password)
                    .await;
                if made.is_err() {
                    self.branches.lock().unwrap().remove(&name);
                }
                made
            }
            Request::Fork { parent, names, at, idle } => {
                names.iter().try_for_each(|name| valid(name))?;
                let parent = self.branch(&parent)?;
                self.reserve(&names)?;
                let made = self.fork(&parent, &names, at.map(Duration::from_secs), idle).await;
                // Names whose fork did not open are free again.
                self.branches.lock().unwrap().retain(|name, branch| branch.is_some() || !names.contains(name));
                made
            }
            Request::List { json } => self.list(json).await,
            Request::History { name, every } => {
                let branch = self.branch(&name)?;
                if every > 0
                    && let Some(why) = branch.pool_full().await?
                {
                    bail!("{why}");
                }
                // Told first, so that the copy being made now is the last one.
                branch.set_meta(|meta| meta.history = every).await?;
                *branch.note.lock().unwrap() = None;
                if every > 0 {
                    return Ok(format!(
                        "{name}'s disk is copied every {every} s while clients use it. Each copy keeps about 128 MiB of \
                         the storage pool until {name} is deleted"
                    ));
                }
                let _ops = branch.ops.lock().await;
                branch.drop_history().await?;
                Ok(format!("{name} has no history any more"))
            }
            Request::Move { name, pids, older_than } => {
                moving::run(self, &self.branch(&name)?, &pids, older_than, None).await
            }
            Request::Migrate { name, ddl, lock_timeout, timeout } => {
                let branch = self.branch(&name)?;
                let mut record = branch.schema.write().await;
                merge::migrate(self, &branch, &mut record, &ddl, lock_timeout, timeout).await
            }
            Request::Merge { name } => merge::run(self, &self.branch(&name)?).await,
            Request::Watch { name, lock_wait, dead_tuples, xmin_age } => {
                guard::poll(self, &self.branch(&name)?, lock_wait, dead_tuples, xmin_age).await
            }
            Request::Sleep { name } => match self.branch(&name)?.sleep(true).await? {
                None => Ok(format!("{name} is asleep")),
                Some(why) => bail!("{name} stays awake: {why}"),
            },
            Request::Wake { name } => {
                let branch = self.branch(&name)?;
                drop(branch.awake().await?);
                let machine = within("reading the machine", 10, self.client.machine(&branch.id).get()).await?;
                if machine.phase == Phase::Stopped {
                    return Err(branch.stopped());
                }
                Ok(format!("{name} is awake"))
            }
            Request::Delete { names } => {
                let mut failed = Vec::new();
                for name in &names {
                    if let Err(error) = self.delete(name).await {
                        failed.push(format!("{name} was not deleted: {error:#}"));
                    }
                }
                match failed.is_empty() {
                    true => Ok(format!("deleted {}", names.join(", "))),
                    false => bail!("{}", failed.join("\n")),
                }
            }
        }
    }

    async fn create(
        &self,
        name: &str,
        worker: Option<NodeName>,
        (size, disk_size): (Size, Bytes),
        postgres: u8,
        idle: u64,
        password: Option<String>,
    ) -> Result<String> {
        let (client, memory) = (&self.client, size.memory);
        if let Some(why) = vm::pool_full(client, memory, worker.as_ref()).await? {
            bail!("{why}");
        }
        let (listener, port) = self.bind().await?;
        // A password the user gave is theirs to keep, and is not printed back.
        let (password, shown) = match password {
            Some(password) => (password, String::new()),
            None => {
                let password = random_password()?;
                (password.clone(), format!(":{password}"))
            }
        };
        let label = format!("pgfork-{name}");
        let (mut store, mut disk, mut network) = (None, None, None);
        let made = async {
            let create = client.secrets().create_store().name(&label).tag(TAG).secret("password", &password);
            let secret = store.insert(within("keeping the password", 10, create).await?).id.clone();
            let cached = self.images.get(&postgres);
            let boot = if let Some(id) = cached {
                let copy = client.disk(id).copy().name(&label).tag(TAG).label("pgfork.branch", name);
                vm::ready_disk(client, "copying the pinned Postgres image", 60, copy, &mut disk).await?
            } else {
                let image =
                    client.disks().from_image(format!("docker.io/library/postgres:{postgres}")).name(&label).tag(TAG);
                vm::ready_disk(client, "making a disk from the Postgres image", 600, image, &mut disk).await?
            };
            if boot.size < disk_size {
                within("growing the disk", 30, client.disk(&boot.id).grow(disk_size)).await?;
            }
            let net = network
                .insert(within("making the network", 10, client.networks().create().name(&label).tag(TAG)).await?);
            let meta = Meta {
                branch: name.into(),
                parent: String::new(),
                port,
                idle,
                ready: false,
                secret: secret.to_string(),
                history: 0,
            };
            let file =
                SecretFile::new(PASSWORD_FILE, client.store(&secret).secret("password")).mode(0o400).user("postgres");
            // A writer zeroes the next WAL file at rollover: small files keep that short on a copy-on-write disk.
            // initdb would scale the limit down with them, so it gets PostgreSQL's usual one.
            let create = self
                .cold(&meta, size, &boot.id, &net.id)
                .env("POSTGRES_PASSWORD_FILE", PASSWORD_FILE)
                .env("POSTGRES_INITDB_ARGS", "--wal-segsize=2 -c max_wal_size=1GB")
                .file(file);
            // The entrypoint silently reuses an existing database and ignores the new password.
            // Only this copy, marked on its first boot, may restart with an initialized PGDATA.
            let create = if cached.is_some() {
                let fresh = r#"test -e "/.pgfork-$0" || { test ! -e "$PGDATA/PG_VERSION"; touch "/.pgfork-$0"; }
                    exec docker-entrypoint.sh "$@""#;
                create.command(["sh", "-ec", fresh, boot.id.as_ref()])
            } else {
                create
            };
            let create = match &worker {
                Some(worker) => create.on(worker),
                None => create,
            };
            let machine = vm::started(name, memory, PATIENCE, || create.clone().wait()).await?;
            vm::check_placement(client, &machine, worker.as_ref()).await?;
            // On its first start the image runs a server on a local socket only; the port opens when it is done.
            drop(vm::connect(vm::address(&machine)?, Duration::from_secs(180)).await?);
            // Postgres opens its port a moment before it lets clients in.
            vm::accepting(client, &machine.id, Duration::from_secs(60)).await?;
            vm::sync(client, &machine.id).await?;
            let branch = Branch::new(client.clone(), &machine, meta)?;
            branch.set_meta(|meta| meta.ready = true).await?;
            anyhow::Ok(branch)
        }
        .await;
        match made {
            Ok(branch) => {
                self.open(branch, listener);
                Ok(self.url(port, &shown))
            }
            Err(error) => {
                self.undo(name, disk, network.map(|network| network.id), store.map(|store| store.id)).await;
                Err(error)
            }
        }
    }

    /// A VM that starts Postgres from a disk.
    fn cold(&self, meta: &Meta, size: Size, boot: &DiskId, net: &NetworkId) -> CreateOci {
        let shared_buffers = format!("shared_buffers={}MB", size.memory.get() / 4 / (1 << 20));
        let max_connections = format!("max_connections={}", proxy::MAX_CONNECTIONS);
        let create = self
            .client
            .machines()
            .create_oci(boot, size)
            .name(&meta.branch)
            .tag(TAG)
            .args(["postgres", "-c", &shared_buffers, "-c", &max_connections])
            .net(Net::new(NET, net).egress(Egress::Nothing));
        meta.labels().into_iter().fold(create, |create, (key, value)| create.label(key, value))
    }

    /// Deletes what a create or a fork that failed has made so far. Its VM is the one that has its disk.
    async fn undo(&self, name: &str, disk: Option<DiskId>, network: Option<NetworkId>, store: Option<StoreId>) {
        let client = &self.client;
        let named = client.machines().list().tag(TAG).label("pgfork.branch", name);
        for machine in within("listing machines", 10, named).await.unwrap_or_default() {
            if machine.shape.blocks().any(|block| Some(&block.disk) == disk.as_ref()) {
                vm::left_behind(vm::destroy(client, &machine).await);
            }
        }
        if let Some(disk) = disk {
            vm::left_behind(vm::remove_disk(client, &disk).await);
        }
        if let Some(network) = network {
            vm::left_behind(vm::remove_network(client, &network).await);
        }
        if let Some(store) = store {
            vm::left_behind(vm::remove_store(client, &store).await);
        }
    }

    async fn fork(
        self: &Arc<Self>,
        parent: &Arc<Branch>,
        names: &[String],
        at: Option<Duration>,
        idle: Option<u64>,
    ) -> Result<String> {
        let began = Instant::now();
        // In the order of the names, and before the snapshot: nothing that can fail early should come after it.
        let mut ports = Vec::new();
        for _ in names {
            ports.push(self.bind().await?);
        }
        let (source, how) = match at {
            None => {
                // A live fork must not capture the middle of a multi-statement merge.
                let _schema = parent
                    .schema
                    .try_read()
                    .map_err(|_| anyhow!("a schema change is in progress on {}", parent.name()))?;
                let (point, _) = parent.snapshot(true).await?;
                (Source::Snapshot(point), format!("snapshot {:.2} s", began.elapsed().as_secs_f64()))
            }
            Some(at) => {
                let copy = parent.copy_at(at, began).await?;
                let how = format!("{} as it was {} s ago", parent.name(), age(&copy).unwrap_or_default().as_secs());
                (Source::Copy(copy), how)
            }
        };
        let source = Arc::new(source);
        let (mut forks, limit) = (JoinSet::new(), Arc::new(Semaphore::new(FORKS_AT_ONCE)));
        for (index, (name, port)) in names.iter().cloned().zip(ports).enumerate() {
            let (daemon, parent, source, limit) = (self.clone(), parent.clone(), source.clone(), limit.clone());
            forks.spawn(async move {
                let _turn = limit.acquire().await;
                let made = daemon.fork_one(&parent, &source, &name, port, idle).await;
                (index, made.map(|(url, warning)| (url, began.elapsed().as_secs_f64(), warning)))
            });
        }
        let mut made = forks.join_all().await;
        if let Source::Snapshot(point) = &*source {
            vm::left_behind(vm::remove_point(&self.client, &point.id).await);
        }
        made.sort_by_key(|(index, _)| *index);
        let failed = made.iter().any(|(_, fork)| fork.is_err());
        let report = made.into_iter().map(|(index, fork)| match (&names[index], fork) {
            (name, Ok((url, ready, warning))) => {
                let line = format!("{name}: ready after {ready:.2} s ({how})");
                eprintln!("{line}");
                let warning = warning.map(|warning| format!("\n  warning: {warning}")).unwrap_or_default();
                format!("{url}\n  {line}{warning}")
            }
            (name, Err(error)) => format!("{name}: not made: {error:#}"),
        });
        let report = report.collect::<Vec<_>>().join("\n");
        if failed { Err(anyhow!(report)) } else { Ok(report) }
    }

    /// One fork: a VM from the source, then clean-up inside it.
    async fn fork_one(
        &self,
        parent: &Branch,
        source: &Source,
        name: &str,
        (listener, port): (TcpListener, u16),
        idle: Option<u64>,
    ) -> Result<(String, Option<String>)> {
        let (_, branch, warning) = self.clean_fork(parent, source, name, port, idle).await?;
        self.open(branch, listener);
        Ok((self.url(port, ""), warning))
    }

    pub async fn clean_fork(
        &self,
        parent: &Branch,
        source: &Source,
        name: &str,
        port: u16,
        idle: Option<u64>,
    ) -> Result<(Machine, Arc<Branch>, Option<String>)> {
        let client = &self.client;
        let inherited = parent.meta.lock().unwrap().clone();
        let meta = Meta {
            branch: name.into(),
            parent: inherited.branch,
            port,
            idle: idle.unwrap_or(inherited.idle),
            ready: false,
            secret: inherited.secret,
            history: 0,
        };
        let machine = self.start(source, &meta, parent.size, PATIENCE, None).await?;
        let made = async {
            drop(vm::connect(vm::address(&machine)?, Duration::from_secs(60)).await?);
            if let Source::Copy(_) = source {
                vm::accepting(client, &machine.id, Duration::from_secs(300)).await?;
            }
            let warning = cleanup::clean(client, &machine.id).await?;
            let branch = Branch::new(client.clone(), &machine, meta)?;
            // A rehearsal has no listener and stays unfinished for recovery after a crash.
            if port != 0 {
                let record = merge::Record::new(parent, &branch).await?;
                *branch.schema.write().await = Some(record);
                branch.set_meta(|meta| meta.ready = true).await?;
            }
            anyhow::Ok((branch, warning))
        }
        .await;
        match made {
            Ok((branch, warning)) => Ok((machine, branch, warning)),
            Err(error) => {
                vm::left_behind(vm::destroy(client, &machine).await);
                Err(error)
            }
        }
    }

    /// Starts a VM from `source`, with a network and a copy of its disk that are its own. If it fails, nothing stays.
    pub async fn start(
        &self,
        source: &Source,
        meta: &Meta,
        size: Size,
        patience: Duration,
        target: Option<&NodeName>,
    ) -> Result<Machine> {
        let (client, name) = (&self.client, &meta.branch);
        let label = format!("pgfork-{name}");
        let (mut disk, mut network) = (None, None);
        let started = async {
            let disk_then = match source {
                Source::Snapshot(point) => point.disk("boot").context("the snapshot has no boot disk")?,
                Source::Copy(copy) => &copy.id,
            };
            // Without a label of its own it would take those of the disk it is a copy of.
            let copy = client.disk(disk_then).copy().name(&label).tag(TAG).label("pgfork.branch", name);
            let (net, boot) = tokio::join!(
                within("making the network", 10, client.networks().create().name(&label).tag(TAG)),
                vm::ready_disk(client, "copying the disk", 60, copy, &mut disk)
            );
            network = net.as_ref().ok().map(|net| net.id.clone());
            let (net, boot) = (net?, boot?);
            // Closed from its first instruction: until clean-up the VM carries on with whatever its parent did.
            let start = || match source {
                Source::Snapshot(point) => {
                    let create = client
                        .machines()
                        .create_from_point(&point.id, &boot.id)
                        .name(name)
                        .tag(TAG)
                        .net(Net::new(NET, &net.id).egress(Egress::Nothing));
                    let create = match target {
                        Some(worker) => create.on(worker),
                        None => create,
                    };
                    // Every label is set: it would otherwise come up claiming to be its parent.
                    meta.labels().into_iter().fold(create, |create, (key, value)| create.label(key, value)).wait()
                }
                Source::Copy(_) => self.cold(meta, size, &boot.id, &net.id).wait(),
            };
            let machine = vm::started(name, size.memory, patience, start).await?;
            vm::check_placement(client, &machine, target).await?;
            // Only branches serve regular clients over direct TCP. A report copy needs no routable guest address.
            if meta.port != 0 {
                vm::address(&machine)?;
            }
            Ok(machine)
        }
        .await;
        if started.is_err() {
            self.undo(name, disk, network, None).await;
        }
        started
    }

    /// Deletes a branch, or a copy that moved reports run in.
    async fn delete(&self, name: &str) -> Result<()> {
        for branch in self.all() {
            let copy = branch.copies.lock().unwrap().iter().find(|copy| copy.name == name).cloned();
            if let Some(copy) = copy {
                return copy.delete(&branch).await;
            }
        }
        let branch = self.branch(name)?;
        let _schema = branch.schema.write().await;
        // Waits for a move, then for a snapshot, a sleep or a wake in progress. Its copies go first: the password's store
        // goes with the last VM.
        let _moving = branch.moving.lock().await;
        let copies = branch.copies.lock().unwrap().clone();
        for copy in copies {
            copy.delete(&branch).await?;
        }
        let _ops = branch.ops.lock().await;
        let client = &self.client;
        branch.drop_history().await?;
        match timeout(Duration::from_secs(10), client.machine(&branch.id).get()).await {
            Ok(Ok(machine)) => vm::destroy(client, &machine).await?,
            Ok(Err(virtax::Error::Missing(_))) => {}
            Ok(Err(error)) => bail!("reading the machine: {error}"),
            Err(_) => bail!("reading the machine: no answer from Virtax"),
        }
        // Only now is it forgotten: a delete that failed above can be asked for again.
        let _ = branch.gone.send(true);
        self.branches.lock().unwrap().remove(name);
        // The password's store goes with the last branch that descends from the one it was made for. A fork being made may
        // need it, though nothing says so yet: then the next start of the daemon removes it.
        let making = self.branches.lock().unwrap().values().any(Option::is_none);
        let secret = branch.meta.lock().unwrap().secret.clone();
        let heirs = client.machines().list().tag(TAG).label("pgfork.secret", &secret);
        if !making && within("listing machines", 10, heirs).await.is_ok_and(|heirs| heirs.is_empty()) {
            vm::left_behind(vm::remove_store(client, &StoreId::from(secret)).await);
        }
        Ok(())
    }

    async fn list(&self, json: bool) -> Result<String> {
        let mut rows = Vec::new();
        for branch in self.all() {
            let meta = branch.meta.lock().unwrap().clone();
            let machine = within("reading the machine", 10, self.client.machine(&branch.id).get()).await.ok();
            // Why its history has a gap, or else why it could not be forked or put to sleep now.
            let mut note = branch.note.lock().unwrap().clone();
            if note.is_none()
                && let Some(current) = &machine
            {
                note = branch.no_room(current).await.ok().flatten();
            }
            let state = match (branch.ops.try_lock(), branch.gate.try_read().map(|gate| *gate)) {
                _ if machine.as_ref().is_some_and(|machine| machine.phase == Phase::Stopped) => "stopped",
                (Err(_), _) | (_, Err(_)) => "busy",
                (_, Ok(true)) => "asleep",
                (_, Ok(false)) => "awake",
            };
            rows.push(serde_json::json!({
                "name": meta.branch,
                "parent": Some(&meta.parent).filter(|parent| !parent.is_empty()),
                "port": meta.port,
                "state": state,
                "sessions": branch.clients.load(Relaxed),
                // The worker keeps no record of a sleeping VM's layers.
                "layers": vm::layers(&branch.id).await.ok().flatten().map(|layers| layers.count),
                "age": branch.made.and_then(|made| made.elapsed().ok()).map_or(0, |age| age.as_secs()),
                "machine": branch.id.as_str(),
                "worker": machine.as_ref().and_then(vm::running_on).map(NodeName::as_str),
                "address": branch.address.ip().to_string(),
                // How far back it goes, in seconds.
                "history": branch.history().await.ok().and_then(|copies| Some(age(copies.last()?)?.as_secs())),
                // Set while Virtax cannot do what was asked: the only sign a user gets of a full pool.
                "waiting": machine.and_then(|machine| machine.waiting),
                "note": note,
            }));
            let copies = branch.copies.lock().unwrap().clone();
            for copy in copies {
                let machine = within("reading the copy", 5, self.client.machine(&copy.machine.id).get()).await.ok();
                let there = |session: &&Arc<proxy::Session>| matches!(&*session.place.borrow(), Place::Copy(id) if id == &copy.machine.id);
                rows.push(serde_json::json!({
                    "name": copy.name,
                    "parent": meta.branch,
                    "state": "copy",
                    "sessions": branch.sessions.lock().unwrap().iter().filter(there).count(),
                    "age": copy.machine.made.and_then(|made| made.elapsed().ok()).map_or(0, |age| age.as_secs()),
                    "machine": copy.machine.id.as_str(),
                    "worker": machine.as_ref().and_then(vm::running_on).map(NodeName::as_str),
                    "address": vm::address(&copy.machine).ok().map(|address| address.ip().to_string()),
                }));
            }
        }
        for (name, branch) in self.branches.lock().unwrap().iter() {
            if branch.is_none() {
                rows.push(serde_json::json!({ "name": name, "state": "not open" }));
            }
        }
        let room = vm::pool_room(&self.client, None).await?;
        if json {
            return Ok(serde_json::to_string_pretty(&serde_json::json!({ "branches": rows, "room": room }))?);
        }
        let text = |value: &serde_json::Value| match value {
            serde_json::Value::String(text) => text.clone(),
            serde_json::Value::Null => "-".to_owned(),
            other => other.to_string(),
        };
        let time = |value: &serde_json::Value| match value.as_u64() {
            None => "-".to_owned(),
            Some(secs @ 0..60) => format!("{secs}s"),
            Some(secs @ 60..3600) => format!("{}m", secs / 60),
            Some(secs @ 3600..86400) => format!("{}h", secs / 3600),
            Some(secs) => format!("{}d", secs / 86400),
        };
        let line = |cells: [String; 9]| {
            let [name, parent, port, state, sessions, layers, history, age, worker] = cells;
            format!(
                "{name:<20} {parent:<20} {port:>5}  {state:<8} {sessions:>8} {layers:>6} {history:>7} {age:>5}  {worker}"
            )
        };
        let titles = ["NAME", "PARENT", "PORT", "STATE", "SESSIONS", "LAYERS", "HISTORY", "AGE", "WORKER"];
        let mut out = vec![line(titles.map(String::from))];
        for row in &rows {
            let [name, parent, port, state, sessions, layers] =
                ["name", "parent", "port", "state", "sessions", "layers"].map(|key| text(&row[key]));
            out.push(line([
                name,
                parent,
                port,
                state,
                sessions,
                layers,
                time(&row["history"]),
                time(&row["age"]),
                text(&row["worker"]),
            ]));
            out.extend(["waiting", "note"].iter().filter_map(|key| Some(format!("  {}", row[*key].as_str()?))));
        }
        out.push(format!("Storage pool: {} of room left", vm::gib(room)));
        Ok(out.join("\n"))
    }
}
