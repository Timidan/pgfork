//! One branch: its two locks, and everything that happens under them.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{Mutex, Notify, RwLock, RwLockReadGuard, watch};
use tokio::time::{sleep, timeout};
use virtax::{Arrival, Client, Disk, DiskId, Machine, MachineId, Phase, Point, Size};

use crate::cleanup::{LIMIT, end_sessions};
use crate::merge::Record;
use crate::moving::Copy;
use crate::proxy::Session;
use crate::vm::{self, COPIED, HISTORY_OF, LAYER_LIMIT, Meta, TAG, within};

/// At Virtax's limit of 64 a snapshot is never taken, and a sleep may never end, so a branch stops well before it.
const MOST_LAYERS: usize = 50;
/// How many copies of its disk a branch keeps as its history.
const HISTORY_KEPT: usize = 60;

pub struct Branch {
    pub client: Client,
    pub id: MachineId,
    boot: DiskId,
    pub address: SocketAddr,
    pub size: Size,
    pub made: Option<SystemTime>,
    pub meta: StdMutex<Meta>,
    /// Serializes schema changes, deletion and writes to the VM's labels. Taken before moving and ops.
    pub schema: RwLock<Option<Record>>,
    /// One at a time: snapshot, sleep, wake and delete. Taken before `gate`, never while holding it shared.
    pub ops: Mutex<()>,
    /// Client writes hold it shared; a sleep or a wake holds it alone. The value says whether the VM sleeps.
    pub gate: RwLock<bool>,
    /// Counts finished wakes, so that clients queued behind one take its result.
    wakes: AtomicU64,
    /// Idle listeners need to reestablish the return path after a successful wake.
    pub woke: Notify,
    wake_error: StdMutex<Option<String>>,
    started: Instant,
    /// When a byte last moved in either direction, in ms since `started`.
    moved: AtomicU64,
    /// Writes to clients in progress.
    pub writing: AtomicUsize,
    pub clients: AtomicUsize,
    /// Open sockets to Postgres, those of clients that left included: each still holds a connection slot.
    pub sockets: AtomicUsize,
    pub socket_freed: Notify,
    /// Sockets of clients that left while the VM slept. Closing one then would send packets to a VM that has no route.
    parked: StdMutex<Vec<TcpStream>>,
    /// Sessions from before a daemon restart are still to be ended.
    pub stale: AtomicBool,
    /// Clients have sent something since the last copy for history.
    sent: AtomicBool,
    /// Clients that have sent something and had nothing back since.
    pub asking: AtomicUsize,
    /// Why the last copy for history was not made, for `pgfork list`.
    pub note: StdMutex<Option<String>>,
    /// Those that pgfork can move, because it can read what they say.
    pub sessions: StdMutex<Vec<Arc<Session>>>,
    /// Copies of its VM in which reports that ran here go on.
    pub copies: StdMutex<Vec<Arc<Copy>>>,
    /// One move at a time, and how many there have been. Taken before `ops`.
    pub moving: Arc<Mutex<u32>>,
    pub watcher: Mutex<crate::guard::Watcher>,
    /// Told when the branch is deleted, so its tasks end.
    pub gone: watch::Sender<bool>,
}

impl Branch {
    pub fn new(client: Client, machine: &Machine, meta: Meta) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            client,
            id: machine.id.clone(),
            boot: machine.shape.blocks().find(|block| block.is_boot()).context("it has no boot disk")?.disk.clone(),
            address: vm::address(machine)?,
            size: Size::new(machine.shape.cpus, machine.shape.memory),
            made: machine.made,
            meta: StdMutex::new(meta),
            schema: RwLock::new(Record::load(&machine.labels)?),
            ops: Mutex::new(()),
            gate: RwLock::new([machine.phase, machine.wanted].contains(&Phase::Hibernated)),
            wakes: AtomicU64::new(0),
            woke: Notify::new(),
            wake_error: StdMutex::new(None),
            started: Instant::now(),
            moved: AtomicU64::new(0),
            writing: AtomicUsize::new(0),
            clients: AtomicUsize::new(0),
            sockets: AtomicUsize::new(0),
            socket_freed: Notify::new(),
            parked: StdMutex::new(Vec::new()),
            stale: AtomicBool::new(false),
            sent: AtomicBool::new(false),
            asking: AtomicUsize::new(0),
            note: StdMutex::new(None),
            sessions: StdMutex::default(),
            copies: StdMutex::default(),
            moving: Arc::default(),
            watcher: Mutex::default(),
            gone: watch::channel(false).0,
        }))
    }

    pub fn name(&self) -> String {
        self.meta.lock().unwrap().branch.clone()
    }

    /// Only somebody with `vx`, or the end of Postgres itself, stops a branch's VM.
    pub fn stopped(&self) -> anyhow::Error {
        anyhow!("the VM of {} is stopped; `vx machine start {}` starts it", self.name(), self.id)
    }

    pub fn touch(&self) {
        self.moved.store(self.started.elapsed().as_millis() as u64, Relaxed);
    }

    pub fn client_sent(&self) {
        self.touch();
        self.sent.store(true, Relaxed);
    }

    /// No byte has moved for this long, and no write to a client is in progress.
    fn quiet(&self, silence: Duration) -> bool {
        let silent = (self.started.elapsed().as_millis() as u64).saturating_sub(self.moved.load(Relaxed));
        silent >= silence.as_millis() as u64 && self.writing.load(Relaxed) == 0
    }

    pub fn socket_closed(&self) {
        self.sockets.fetch_sub(1, Relaxed);
        self.socket_freed.notify_one();
    }

    /// A shared guard on an awake branch. If it sleeps, one caller wakes it and the rest take that result.
    pub async fn awake(self: &Arc<Self>) -> Result<RwLockReadGuard<'_, bool>> {
        loop {
            // Read before the look at the gate, so that everyone who waits through a wake sees it counted.
            let seen = self.wakes.load(Relaxed);
            let asleep = self.gate.read().await;
            if !*asleep {
                return Ok(asleep);
            }
            drop(asleep);
            // In a task of its own: this caller can be dropped half way, and a wake must be seen through.
            tokio::spawn(self.clone().wake(seen)).await??;
        }
    }

    async fn wake(self: Arc<Self>, seen: u64) -> Result<()> {
        let _ops = self.ops.lock().await;
        if self.wakes.load(Relaxed) != seen {
            let failed = self.wake_error.lock().unwrap().clone();
            return failed.map_or(Ok(()), |why| bail!("{why}"));
        }
        // Nobody holds the gate shared for long while the branch sleeps, so waiting for it here is short.
        let mut gate = self.gate.write().await;
        let (name, began, machine) = (self.name(), Instant::now(), self.client.machine(&self.id));
        let left = |secs| Duration::from_secs(secs).saturating_sub(began.elapsed());
        let woken = loop {
            // Its clients would lose their sessions, so they rather wait a while for another VM to free some memory.
            let patience = left(55);
            let wake = vm::with_room(&name, patience, || machine.wake().wait());
            let Err(error) = vm::arrived(&format!("waking {name}"), 60, wake).await else {
                break Ok(());
            };
            // Refused or late, it may run all the same, or still be on its way there, or only now fall asleep.
            match vm::settled(&self.client, &self.id, left(60)).await {
                Ok(now) if now.phase == now.wanted => match now.phase {
                    Phase::Running => break Ok(()),
                    Phase::Stopped => break Err(self.stopped()),
                    Phase::Hibernated if !patience.is_zero() => sleep(Duration::from_millis(100)).await,
                    _ => break Err(error),
                },
                Ok(now) => {
                    let why = now.waiting.map(|why| format!(" ({why})")).unwrap_or_default();
                    let (phase, wanted, id) = (now.phase, now.wanted, &self.id);
                    break Err(error.context(format!(
                        "{name} is {phase} and not {wanted} yet{why}. If it stays like that, `vx machine stop {id}` and \
                         then `vx machine start {id}` start Postgres again from its disk"
                    )));
                }
                Err(_) => break Err(error),
            }
        };
        match &woken {
            Err(error) => eprintln!("{error:#}"),
            Ok(()) => {
                *gate = false;
                self.touch();
                self.woke.notify_waiters();
                eprintln!("{name}: woke in {:.2} s", began.elapsed().as_secs_f64());
                for socket in std::mem::take(&mut *self.parked.lock().unwrap()) {
                    let branch = self.clone();
                    tokio::spawn(async move { branch.retire(socket).await });
                }
                self.end_stale_sessions().await;
            }
        }
        *self.wake_error.lock().unwrap() = woken.as_ref().err().map(|error| format!("{error:#}"));
        self.wakes.fetch_add(1, Relaxed);
        woken
    }

    /// No client survives a restart of the daemon, but the sessions they had still hold locks and connections.
    /// Tried once and before new clients get in, because it ends every session there is.
    pub async fn end_stale_sessions(&self) {
        if !self.stale.swap(false, Relaxed) {
            return;
        }
        // A restarted VM can be running before Postgres opens its socket.
        // Retry only the readiness probe, never the session termination script.
        if let Err(error) = vm::accepting(&self.client, &self.id, Duration::from_secs(LIMIT)).await {
            eprintln!("{}: Postgres did not become ready for session cleanup: {error:#}", self.name());
        } else if let Err(error) = vm::psql(&self.client, &self.id, &end_sessions(), LIMIT).await {
            eprintln!("{}: could not end the sessions from before the restart: {error:#}", self.name());
        }
    }

    /// Closes the socket of a client that left, once the VM is awake. Closing never wakes a VM.
    pub async fn retire(&self, mut backend: TcpStream) {
        let gate = self.gate.read().await;
        if *gate {
            return self.parked.lock().unwrap().push(backend);
        }
        let _ = backend.shutdown().await;
        // Postgres closes its end only once the backend has exited, and only then is its slot free.
        let mut rest = [0u8; 4096];
        let closed = async { while matches!(backend.read(&mut rest).await, Ok(1..)) {} };
        let _ = timeout(Duration::from_secs(5), closed).await;
        drop(backend);
        self.socket_closed();
    }

    /// Puts the branch to sleep. Ok(Some(why)) means it stays awake for an ordinary reason.
    /// A timer's attempt gives way to anything; `asked` is the user's own command, which waits its turn.
    pub async fn sleep(&self, asked: bool) -> Result<Option<String>> {
        let Ok(_still) = self.moving.try_lock() else {
            return Ok(Some("reports are being moved off it".into()));
        };
        let _ops = match asked {
            true => self.ops.lock().await,
            false => match self.ops.try_lock() {
                Ok(ops) => ops,
                Err(_) => return Ok(Some("it is busy".into())),
            },
        };
        if *self.gate.read().await {
            return Ok(None);
        }
        if let Some(why) = self.no_room(&self.machine().await?).await? {
            return Ok(Some(why));
        }
        // The user's own sleep needs only a moment of silence, and tries for 2 s to find one.
        let silence = match asked {
            true => Duration::from_millis(200),
            false => Duration::from_secs(self.meta.lock().unwrap().idle),
        };
        let began = Instant::now();
        let mut gate = loop {
            // Never wait for the gate here: a waiting writer would stop every client's next write.
            let why = match self.gate.try_write() {
                Err(_) => "clients are sending to it".into(),
                Ok(gate) => match self.at_rest(silence).await? {
                    None => break gate,
                    Some(why) => why,
                },
            };
            if !asked || began.elapsed() > Duration::from_secs(2) {
                return Ok(Some(why));
            }
            sleep(Duration::from_millis(20)).await;
        };
        let (name, began) = (self.name(), Instant::now());
        let hibernate = self.client.machine(&self.id).hibernate().wait();
        let asleep = match timeout(Duration::from_secs(30), hibernate).await {
            Ok(Ok(Arrival::Arrived(_))) => true,
            Ok(Ok(Arrival::CalledOff { why, .. })) => {
                self.touch();
                return Ok(Some(format!("Virtax called the sleep off: {why}")));
            }
            // Anything else leaves it unknown, and the gate stays shut until it is known: clients let in now could
            // write to a VM that falls asleep a moment later.
            _ => loop {
                match vm::settled(&self.client, &self.id, Duration::from_secs(30)).await {
                    Ok(now) if now.phase == now.wanted => break now.phase == Phase::Hibernated,
                    Ok(now) => eprintln!(
                        "{name}: still not asleep: {}. `vx machine stop {}` would end the wait",
                        now.waiting.unwrap_or_default(),
                        self.id
                    ),
                    Err(error) => eprintln!("{name}: {error:#}"),
                }
            },
        };
        if !asleep {
            return Ok(Some("Virtax did not put it to sleep".into()));
        }
        *gate = true;
        eprintln!("{name}: asleep after {:.2} s", began.elapsed().as_secs_f64());
        Ok(None)
    }

    /// Called with the whole gate held: says why the branch is not at rest, if it is not.
    async fn at_rest(&self, silence: Duration) -> Result<Option<String>> {
        if !self.quiet(silence) {
            return Ok(Some("clients are active".into()));
        }
        // A long query moves no bytes, so silence alone is not enough. A session that is idle only this instant may have
        // its next query waiting already.
        let busy = "select count(*) from pg_stat_activity where pid <> pg_backend_pid()
                      and backend_type in ('client backend', 'walsender')
                      and (state not like 'idle%' or state_change > clock_timestamp() - interval '0.1 s')";
        let busy = vm::psql(&self.client, &self.id, busy, 5).await?;
        if busy != "0" {
            return Ok(Some(format!("{busy} of its sessions are running a query")));
        }
        // Once more: a query may have just finished, with its answer still on the way to the client.
        Ok((!self.quiet(silence)).then(|| "clients are active".into()))
    }

    async fn machine(&self) -> Result<Machine> {
        within("reading the machine", 5, self.client.machine(&self.id).get()).await
    }

    pub async fn pool_full(&self) -> Result<Option<String>> {
        vm::pool_full(&self.client, self.size.memory, self.machine().await?.on.as_ref()).await
    }

    /// Why the branch can take no snapshot and not sleep now. At either limit Virtax gives no error, it only waits.
    pub async fn no_room(&self, machine: &Machine) -> Result<Option<String>> {
        if let Some(layers) = vm::layers(&self.id).await? {
            if layers.count >= MOST_LAYERS {
                return Ok(Some(format!(
                    "{} has {} of the {LAYER_LIMIT} memory layers that Virtax allows. Delete forks of it, the newest \
                     first. Stopping and starting its VM also clears them, but ends its sessions",
                    self.name(),
                    layers.count
                )));
            }
        } else {
            // Off the worker we can count surviving forks and report copies, even after a restart.
            // They can share layers, so never display this as the worker's actual count.
            let forks = self.client.machines().list().tag(TAG).label("pgfork.parent", self.name());
            let count = within("counting forks", 10, forks).await?.len();
            if count + 1 >= MOST_LAYERS {
                return Ok(Some(format!(
                    "{} has {count} forks or copies and no local layer count. Delete some forks first",
                    self.name()
                )));
            }
        }
        vm::pool_full(&self.client, self.size.memory, machine.on.as_ref()).await
    }

    fn history_name(&self) -> String {
        format!("pgfork-{}-history", self.name())
    }

    /// The copies of its disk that are this branch's history, the newest first.
    pub async fn history(&self) -> Result<Vec<Disk>> {
        let list = self.client.disks().list().tag(TAG).label(HISTORY_OF, self.id.as_str());
        let mut copies = within("listing its history", 10, list).await?;
        // A copy that somebody made of one of them has their labels too, but not their name.
        copies.retain(|copy| copy.name == self.history_name());
        copies.sort_by_key(age);
        Ok(copies)
    }

    pub async fn drop_history(&self) -> Result<()> {
        for copy in self.history().await? {
            vm::remove_disk(&self.client, &copy.id).await?;
        }
        Ok(())
    }

    /// Adds a copy of the disk to the history. The VM runs on: a copy holds what was on the disk at one instant, as
    /// after a power cut, and Postgres recovers from that. A snapshot would stop the VM and take a memory layer.
    async fn keep_history(&self) -> Result<()> {
        let _ops = self.ops.lock().await;
        if *self.gate.read().await || self.meta.lock().unwrap().history == 0 {
            return Ok(());
        }
        if let Some(why) = self.pool_full().await? {
            bail!("{why}");
        }
        let of = (HISTORY_OF, self.id.to_string());
        let copy = self.client.disk(&self.boot).copy().name(self.history_name()).tag(TAG).label(of.0, &of.1);
        let mut made = None;
        let kept = async {
            let copy = vm::ready_disk(&self.client, "copying the disk", 60, copy, &mut made).await?;
            // The time that Virtax gives a copy is from before it froze the disk for it: something may have been written
            // in between.
            let dated = self.client.disk(&copy.id).update().labels([of, (COPIED, millis().to_string())]);
            within("dating the copy", 10, dated).await
        }
        .await;
        if let (Err(_), Some(copy)) = (&kept, &made) {
            vm::left_behind(vm::remove_disk(&self.client, copy).await);
        }
        kept?;
        for old in self.history().await?.iter().skip(HISTORY_KEPT) {
            vm::remove_disk(&self.client, &old.id).await?;
        }
        Ok(())
    }

    /// The newest copy in the history that was at least `at` old when the user asked.
    pub async fn copy_at(&self, at: Duration, asked: Instant) -> Result<Disk> {
        if let Some(why) = vm::pool_full(&self.client, self.size.memory, None).await? {
            bail!("{why}");
        }
        let copies = self.history().await?;
        let oldest = copies.last().and_then(age);
        match (copies.into_iter().find(|copy| age(copy) >= Some(at + asked.elapsed())), oldest) {
            (Some(copy), _) => Ok(copy),
            (None, Some(oldest)) => bail!("the history of {} goes back only {} s", self.name(), oldest.as_secs()),
            (None, None) if self.meta.lock().unwrap().history > 0 => {
                bail!("no copy of {}'s disk is ready yet", self.name())
            }
            (None, None) => bail!("{0} has no history yet. Turn it on with `pgfork history {0} 1m`", self.name()),
        }
    }

    pub async fn set_meta(&self, change: impl FnOnce(&mut Meta)) -> Result<()> {
        let record = self.schema.write().await;
        let mut meta = self.meta.lock().unwrap().clone();
        change(&mut meta);
        self.save(&meta, record.as_ref()).await?;
        *self.meta.lock().unwrap() = meta;
        Ok(())
    }

    pub async fn save(&self, meta: &Meta, record: Option<&Record>) -> Result<()> {
        let mut labels: BTreeMap<String, String> = meta.labels().map(|(k, v)| (k.into(), v)).into();
        if let Some(record) = record {
            record.labels(&mut labels)?;
        }
        let update = self.client.machine(&self.id).update().labels(labels);
        within("saving the branch's labels", 10, update).await?;
        Ok(())
    }

    /// A snapshot once all of it is in the pool, and the pause duration when measured locally.
    pub async fn snapshot(&self, measure_pause: bool) -> Result<(Point, Option<Duration>)> {
        let _ops = self.ops.lock().await;
        let current = self.machine().await?;
        if let Some(why) = self.no_room(&current).await? {
            bail!("{why}");
        }
        let (name, machine) = (format!("pgfork-{}", self.name()), self.client.machine(&self.id));
        let wanted = current.wanted;
        if wanted == Phase::Stopped {
            return Err(self.stopped());
        }
        let (runs, mut made, mut paused) = (wanted == Phase::Running, None, None);
        // Virtax 0.1.22 captures a running VM atomically. Explicitly pausing to time it
        // adds two control round trips with all writers stopped until resume.
        let pause = measure_pause && runs && vm::layers(&self.id).await?.is_some();
        let taken = async {
            let mut before = None;
            if pause {
                vm::arrived("pausing the VM", 120, machine.pause().wait()).await?;
                paused = Some(Instant::now());
                before = Some(vm::layers(&self.id).await?.context("the worker has no record of the VM's memory")?);
            }
            let began = Instant::now();
            let point = loop {
                match within("taking the snapshot", 10, machine.capture().name(&name).tag(TAG)).await {
                    Ok(point) => break point,
                    // Right after a sleep the worker may not have let the disk go yet.
                    Err(_) if !runs && began.elapsed() < Duration::from_secs(5) => {
                        sleep(Duration::from_millis(100)).await
                    }
                    Err(error) => return Err(error),
                }
            };
            // Keep the id before waiting for Ready so even a failed or timed-out capture can be removed.
            made = Some(point.id.clone());
            match before {
                Some(before) => vm::taken(&self.id, &before).await?,
                None if within("reading the machine", 5, machine.get()).await?.wanted == wanted => {}
                None => bail!("the VM of {} changed state during the snapshot", self.name()),
            }
            Ok(point)
        }
        .await;
        if pause {
            // Whatever happened: its clients wait until then.
            vm::resume(&self.client, &self.id).await;
        }
        let still = paused.map(|paused: Instant| paused.elapsed());
        let kept = match taken {
            Ok(point) => vm::ready_point(&self.client, &point, 300).await.map(|point| (point, still)),
            Err(error) => Err(error),
        };
        if let (Err(_), Some(point)) = (&kept, &made) {
            vm::left_behind(vm::remove_point(&self.client, point).await);
        }
        kept
    }

    /// Puts it right if the VM fell asleep, woke or was paused without pgfork: an order can come late, and somebody with
    /// `vx` can give one.
    pub async fn check(self: &Arc<Self>) {
        let Ok(ops) = self.ops.try_lock() else { return };
        let machine = self.client.machine(&self.id);
        let Ok(now) = within("reading the machine", 5, machine.get()).await else { return };
        // With `ops` in hand, nobody else changes it.
        let asleep = self.gate.try_read().is_ok_and(|gate| *gate);
        match now.phase {
            _ if now.phase != now.wanted => {}
            Phase::Running if asleep => {
                drop(ops);
                drop(self.awake().await);
            }
            // Not for a snapshot of pgfork's own, which holds `ops`.
            Phase::Paused => match vm::arrived("resuming the VM", 30, machine.resume().wait()).await {
                Ok(_) => eprintln!("{}: its VM was paused, and runs on now", self.name()),
                Err(error) => eprintln!("{}: {error:#}", self.name()),
            },
            Phase::Hibernated if !asleep => match self.gate.try_write() {
                Ok(mut gate) if self.asking.load(Relaxed) == 0 => *gate = true,
                // A client waits: for an answer, or with the gate in hand to send or to connect. TCP sends again what
                // the VM has missed.
                _ => {
                    if let Err(error) = vm::arrived("waking the VM", 60, machine.wake().wait()).await {
                        eprintln!("{}: {error:#}", self.name());
                    }
                }
            },
            _ => {}
        }
    }

    /// Runs for the life of the branch: puts it to sleep when it is idle, and takes its history.
    pub async fn tend(self: Arc<Self>) {
        let mut gone = self.gone.subscribe();
        // None until history has its first copy: that one is made at once.
        let mut copied: Option<Instant> = None;
        loop {
            tokio::select! {
                _ = gone.changed() => return,
                _ = sleep(Duration::from_secs(1)) => {}
            }
            if self.started.elapsed().as_secs().is_multiple_of(5) {
                self.check().await;
            }
            let asleep = self.gate.try_read().map_or(true, |gate| *gate);
            let (idle, every) = {
                let meta = self.meta.lock().unwrap();
                (Duration::from_secs(meta.idle), Duration::from_secs(meta.history))
            };
            copied = copied.filter(|_| !every.is_zero());
            let due = |at: Instant| at.elapsed() >= every && self.sent.swap(false, Relaxed);
            if !asleep && !every.is_zero() && copied.is_none_or(due) {
                copied = Some(Instant::now());
                let failed = self.keep_history().await.err().map(|error| format!("no copy for history: {error:#}"));
                if let Some(why) = &failed {
                    eprintln!("{}: {why}", self.name());
                    self.sent.store(true, Relaxed);
                }
                *self.note.lock().unwrap() = failed;
            }
            if !idle.is_zero() && !asleep && self.quiet(idle) {
                match self.sleep(false).await {
                    Ok(None) => {}
                    // Not now: look again after another idle time, not every second.
                    Ok(Some(_)) => self.touch(),
                    Err(error) => {
                        eprintln!("{}: not put to sleep: {error:#}", self.name());
                        self.touch();
                    }
                }
            }
        }
    }
}

/// Milliseconds since 1970.
fn millis() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as u64
}

/// How long ago, at the least, the disk was frozen for this copy. None until that is known.
pub fn age(copy: &Disk) -> Option<Duration> {
    let copied = copy.labels.get(COPIED)?.parse().ok()?;
    Some(Duration::from_millis(millis().saturating_sub(copied)))
}
