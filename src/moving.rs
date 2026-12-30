//! `pgfork move`: takes running reports off a live database. Each goes on in a copy of the whole VM, from the point it
//! had reached, and its client stays connected.
//!
//! For a moment such a report runs twice. Two rules make sure that only one run ever counts:
//! 1. The client hears the copy only once the live run has been told to end, and has. What that one said meanwhile is nobody's
//!    answer: a function may have caught the cancel, and have gone on with something else.
//! 2. No client hears "done" for something that exists only in the copy.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use serde::Deserialize;
use socket2::SockRef;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, OwnedMutexGuard, mpsc, oneshot, watch};
use tokio::time::{timeout, timeout_at};
use tokio_stream::StreamExt;
use virtax::{Exec, Machine, MachineId, NodeName, Point, Written};

use crate::branch::Branch;
use crate::cleanup;
use crate::daemon::{Daemon, Source, random_password};
use crate::proxy::{Boundary, Held, Order, Place, Replay, Session, Verdict, WATCH};
use crate::vm::{self, Meta};

/// Compiled from far-end.c by build.rs.
const FAR_END: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/far-end"));
/// Runs it in a VM, where it removes its own file.
const RUN: [&str; 3] = ["sh", "-c", r#"f=$(mktemp /run/far-end.XXXXXX) && cat > "$f" && chmod 700 "$f" && exec "$f""#];
const FAR_END_PORT: u16 = 6000;
/// For sessions whose answers must not depend on how the user has set up the database.
const PLAIN: &str = "set client_encoding = 'UTF8'; set search_path = pg_catalog; set client_min_messages = error; \
                     set jit = off; set statement_timeout = '20s'; set idle_session_timeout = 0;\n\
                     select 'set transaction_timeout = 0' where current_setting('transaction_timeout', true) is not null \\gexec\n";
/// Before the decision, dropping the hold safely resumes production. A remote pool read can take
/// tens of seconds. Let the copy finish starting and be reclaimed off the client path in that case.
const LONGEST_HOLD: Duration = Duration::from_secs(15);
pub(crate) const REMOTE_READY: Duration = Duration::from_secs(3);
// At the mean replay rate, leave at least half the cut budget for slower reads and placement checks.
pub(crate) const REPLAY_DIVISOR: usize = (2 * LONGEST_HOLD.as_millis()).div_ceil(REMOTE_READY.as_millis()) as usize;

/// The program of far-end.c in a branch's VM. It runs before the snapshot is taken, so it runs in the copy too.
struct Helper<'a> {
    branch: &'a Branch,
    id: &'a MachineId,
    address: Option<SocketAddr>,
    token: String,
}

impl<'a> Helper<'a> {
    /// Starts it. It ends once the connection to its psql is closed.
    async fn start(branch: &'a Branch) -> Result<Self> {
        let (client, id) = (&branch.client, &branch.id);
        let token = random_password()?;
        let exec = Exec::new(RUN).user("root").env("TOKEN", &token).keep();
        let ready = async {
            let mut written = client.machine(id).exec(exec, vm::typed(FAR_END)).await?;
            let mut errors = Vec::new();
            while let Some(part) = written.next().await {
                match part? {
                    Written::Output(_) => return Ok(None),
                    Written::Errors(bytes) => errors.extend(bytes),
                    _ => {}
                }
            }
            Ok(Some(errors))
        };
        match vm::within("starting pgfork's helper in the VM", 15, ready).await? {
            None => Ok(Self { branch, id, address: Some(branch.address), token }),
            Some(errors) => bail!("pgfork's helper in the VM has ended: {}", String::from_utf8_lossy(&errors).trim()),
        }
    }

    /// A new VM can be running before its network is ready. Try short connects
    /// while the route comes up. If there is no route, use the SDK for this
    /// helper from then on. Never retry an order once any bytes have been sent.
    async fn order(&mut self, order: &str) -> Result<vm::Pipe> {
        let mut stream = if let Some(address) = self.address
            && let Ok(stream) =
                vm::connect(SocketAddr::new(address.ip(), FAR_END_PORT), Duration::from_millis(500)).await
        {
            stream.set_nodelay(true)?;
            if self.id != &self.branch.id {
                // A dead copy sends no FIN. Keepalives cover idle reads, the timeout covers unacknowledged writes.
                let socket = SockRef::from(&stream);
                socket.set_tcp_keepalive(&WATCH)?;
                socket.set_tcp_user_timeout(Some(Duration::from_secs(20)))?;
            }
            vm::Pipe::tcp(stream)
        } else {
            self.address = None;
            vm::tunnel(&self.branch.client, self.id, FAR_END_PORT).await?
        };
        stream.write.write_all(format!("{} {order}\n", self.token).as_bytes()).await?;
        Ok(stream)
    }

    async fn shell(&mut self) -> Result<Shell> {
        let psql = self.order("sql").await?;
        let mut shell = Shell { psql: Some(psql), server: String::new() };
        shell.server = shell.ask(&format!("{PLAIN}select pg_backend_pid();")).await?;
        Ok(shell)
    }
}

/// The helper's psql.
struct Shell {
    /// None once a question was given up half way: the next one would get its answer.
    psql: Option<vm::Pipe>,
    /// Its server process, the same one in the copy.
    server: String,
}

impl Shell {
    /// Runs a script and returns what it printed. After an error psql ends, so there is no second answer.
    async fn ask(&mut self, sql: &str) -> Result<String> {
        const END: &str = ":end:\n";
        let (mut psql, mut said) = (self.psql.take().context("psql has ended")?, String::new());
        let answer = async {
            psql.write.write_all(format!("{sql}\n\\echo {END}").as_bytes()).await?;
            while !said.ends_with(END) {
                if psql.read.read_line(&mut said).await? == 0 {
                    bail!("psql has ended: {}", said.trim());
                }
            }
            Ok(())
        };
        timeout(Duration::from_secs(30), answer).await.context("psql does not answer")??;
        self.psql = Some(psql);
        Ok(said.trim_end_matches(END).trim().to_owned())
    }
}

/// A copy of a branch's VM. It isn't a branch: nobody can connect to it, and it goes when its last report has ended.
pub struct Copy {
    pub name: String,
    pub machine: Machine,
    /// Told when it is to go. Whoever still needs it holds a receiver.
    pub gone: watch::Sender<bool>,
    /// A psql there, and the next transaction ID when its reports were alone in it.
    look: Mutex<Option<(Shell, String)>>,
    deleting: Mutex<()>,
}

impl Copy {
    /// Whether the session's transaction is over, and nothing at all was changed in the copy: that takes an ID.
    pub async fn unchanged(self: &Arc<Self>, pid: i32) -> bool {
        let copy = self.clone();
        // In a task of its own, because its client may leave meanwhile, and the others need the psql too.
        let asked = tokio::spawn(async move {
            let sql = format!(
                "select pg_snapshot_xmax(pg_current_snapshot()), (select count(*) from pg_locks where pid = {pid});"
            );
            match &mut *copy.look.lock().await {
                Some((shell, next)) => shell.ask(&sql).await.is_ok_and(|now| now == format!("{next}|0")),
                None => false,
            }
        });
        asked.await.unwrap_or(false)
    }

    pub async fn delete(&self, branch: &Branch) -> Result<()> {
        self.gone.send_replace(true);
        let _one = self.deleting.lock().await;
        let there = |copies: &Vec<Arc<Copy>>| copies.iter().any(|copy| copy.name == self.name);
        if there(&branch.copies.lock().unwrap()) {
            vm::destroy(&branch.client, &self.machine).await?;
            branch.copies.lock().unwrap().retain(|copy| copy.name != self.name);
        }
        Ok(())
    }
}

/// One session's place in a copy: a connection to the far end of its own there.
pub struct Berth {
    pub copy: Arc<Copy>,
    pub read: vm::Reader,
    pub write: Option<vm::Writer>,
    pub pid: i32,
    /// Its answer has come to an end.
    pub done: bool,
    /// Keeps the copy.
    pub gone: watch::Receiver<bool>,
}

impl Drop for Berth {
    /// Nobody waits for its answer any more. Its session stays there: one that ends drops its temporary tables, which
    /// takes a transaction ID, and by rule 2 the other reports would end with an error.
    fn drop(&mut self) {
        if !self.done {
            let (copy, pid) = (self.copy.clone(), self.pid);
            tokio::spawn(async move {
                if let Some((shell, _)) = &mut *copy.look.lock().await {
                    let _ = shell.ask(&format!("\\o /dev/null\nselect pg_cancel_backend({pid});\n\\o")).await;
                }
            });
        }
    }
}

/// An open transaction on production, as the first look finds it.
#[derive(Deserialize)]
struct Open {
    pid: i32,
    /// Its virtual transaction ID. Postgres uses none twice, and takes it away in the step that ends the transaction. So
    /// whoever sees the same one later sees the same transaction, still running.
    vxid: String,
    database: String,
    age: u64,
}

/// What far-end.c reads in a session's memory.
struct Memory {
    running: bool,
    level: i32,
    read_only: bool,
    sees: bool,
    connections: i32,
    dump: bool,
    /// Its idle_session_timeout.
    patience: i32,
    text: String,
}

/// What Postgres's own tables say about a session.
#[derive(Deserialize)]
struct Facts {
    pid: i32,
    vxid: Option<String>,
    reads: bool,
    one: bool,
    copy: bool,
    copy_to: Option<String>,
    names: Option<String>,
    letters: bool,
    foreign: bool,
    shared: bool,
    slot: bool,
    hidden: bool,
}

/// A report that may move.
struct Report {
    pid: i32,
    vxid: String,
    session: Arc<Session>,
    /// How many answers had ended before the look. None for a dump.
    ended: Option<usize>,
}

impl Report {
    fn dump(&self) -> bool {
        self.ended.is_none()
    }
}

/// A report whose session holds still.
struct Still {
    report: Report,
    held: Held,
    cut: Option<mpsc::Sender<Replay>>,
    decide: oneshot::Sender<Verdict>,
}

/// What became of each session: "moved", "stayed" or "pending", and the rest of it.
type Fates = BTreeMap<i32, (&'static str, String)>;

fn stays(fates: &mut Fates, pid: i32, why: impl Into<String>) {
    fates.insert(pid, ("stayed", why.into()));
}

/// The transactions that are open, the oldest first. A session that is only connecting has one too, but no database yet.
fn open_sql(pids: &[i32], older_than: u64) -> String {
    let which = match pids {
        [] => format!("a.xact_start <= clock_timestamp() - interval '{older_than} s'"),
        _ => format!("a.pid = any ('{{{}}}')", join(pids)),
    };
    format!(
        "select coalesce(json_agg(o), '[]') from (
           select a.pid, l.virtualtransaction as vxid, a.datname as database,
                  extract(epoch from clock_timestamp() - a.xact_start)::bigint as age
             from pg_stat_activity a join pg_locks l
               on l.pid = a.pid and l.locktype = 'virtualxid' and l.virtualxid = l.virtualtransaction
            where a.backend_type = 'client backend' and a.pid <> pg_backend_pid() and a.datname is not null and {which}
            order by a.xact_start) o;"
    )
}

/// Says of sessions in this database what decides whether they may move. It takes no lock on a user's table: it would
/// wait behind the very change that waits for the report. Its names are those of functions that may write or, by their
/// language, act outside the database, and of some that describe the server: in the copy they would describe the copy.
/// Where a statement calls one without its name, it is found by number, in the tree that Postgres keeps of the view, row
/// policy, default argument or domain. Those that no query can call don't count: some have the name of a column.
fn facts_sql(memories: &[(i32, &Memory)]) -> String {
    const CALLS: &str = r"':(?:funcid|opfuncid|aggfnoid|winfnoid) (\d+)', 'g'";
    // Comments nest, and one that holds another is not blank for this.
    const BLANK: &str = r"\s|--[^\n\r]*[\n\r]|/\*((?!\*/|/\*).)*\*/";
    // Like Postgres, which folds only ASCII letters where a character can have several bytes. Elsewhere it goes by the
    // locale, so there a statement with other letters stays.
    let folded = |text: &str| format!(r#"lower({text} collate "C")"#);
    let (own, name) = (
        folded("convert_from(decode(v.words, 'hex'), getdatabaseencoding())"),
        folded(r#"replace(proname, '"', '""')"#),
    );
    let said: Vec<String> = memories.iter().map(|(pid, memory)| format!("({pid}, '{}')", memory.text)).collect();
    let pids = join(&memories.iter().map(|(pid, _)| *pid).collect::<Vec<_>>());
    format!(
        r"{PLAIN}
with recursive said (pid, own) as materialized (
  select v.pid, {own} from (values {}) v (pid, words)
), calls (by, called) as (
  select oid, f[1]::oid from pg_proc, regexp_matches(proargdefaults::text, {CALLS}) f
   union all select aggfnoid, unnest(array[aggtransfn, aggfinalfn, aggcombinefn, aggserialfn, aggdeserialfn, aggmtransfn,
                                           aggminvtransfn, aggmfinalfn]::oid[]) from pg_aggregate
), may (oid) as (
  select oid from pg_proc
   where prokind <> 'p' and prorettype <> all ('{{trigger,event_trigger,language_handler,fdw_handler,index_am_handler,
                                                 table_am_handler,tsm_handler}}'::regtype[])
     and (provolatile = 'v' and not (pronamespace = 'pg_catalog'::regnamespace and proname = any (
           '{{clock_timestamp,timeofday,pg_sleep,pg_sleep_for,pg_sleep_until}}'))
      or prolang in (select oid from pg_language where lanispl and not lanpltrusted)
      or proname ~ '^pg_stat_get_'
      or proname = any ('{{pg_show_all_settings,pg_get_replication_slots,txid_current,pg_current_xact_id}}'))
   union select by from may join calls on called = oid
), names (name, word, shown) as (
  -- A name of 63 bytes may be longer in the statement.
  select name, name !~ '\W' and octet_length(proname) < 60, proname::text
    from may join pg_proc using (oid), lateral (select {name}) f (name)
   union select oprname, false, oprname from pg_operator join may on may.oid = oprcode
), inside (pid, shown) as (
  select l.pid, proname
    from pg_locks l join pg_database d on d.oid = l.database and d.datname = current_database(),
         lateral (select ev_action::text from pg_rewrite where ev_class = l.relation and ev_type = '1'
                  union all select polqual::text from pg_policy where polrelid = l.relation) t (tree),
         lateral regexp_matches(tree, {CALLS}) f join may on may.oid = f[1]::oid join pg_proc using (oid)
   where l.locktype = 'relation' and l.pid = any ('{{{pids}}}')
)
select coalesce(json_agg(f), '[]') from (
  select a.pid,
         (select l.virtualtransaction from pg_locks l
           where l.pid = a.pid and l.locktype = 'virtualxid' and l.virtualxid = l.virtualtransaction) as vxid,
         not exists (select from pg_locks l where l.pid = a.pid and not (l.granted and (
           l.locktype = 'virtualxid' or l.locktype = 'relation' and l.mode = 'AccessShareLock'))) as reads,
         own ~ '^(\(|{BLANK})*(select|with|table|values|copy)\M'
           and rtrim(own, E' \n\t;') not like '%;%' and own !~ '\minto\M' as one,
         own ~ '^({BLANK})*copy\M' as copy,
         (select c.command || ' ' || c.type from pg_stat_progress_copy c where c.pid = a.pid) as copy_to,
         (select string_agg(distinct shown, ', ') from (
            select shown from names where strpos(own, name) > 0 and (not word or own ~ ('\m' || name || '\M'))
             union all select shown from inside i where i.pid = a.pid
             union all select 'a name in Unicode escapes' where strpos(own, 'u&' || chr(34)) > 0) n) as names,
         own ~ '[^\x01-\x7f]' and pg_encoding_max_length(pg_char_to_encoding(getdatabaseencoding())) = 1 as letters,
         exists (select from pg_foreign_table) as foreign,
         exists (select from pg_ls_dir('pg_snapshots')) as shared,
         exists (select from pg_replication_slots where active_pid = a.pid) as slot,
         exists (select from may where oid in (
           select castfunc from pg_cast union all select amproc::oid from pg_amproc union all
           select oprcode::oid from pg_operator where oprname = any ('{{=,<>,<,>,<=,>=,~~,!~~,~~*,!~~*,~,!~}}') union all
           select f[1]::oid from pg_constraint, regexp_matches(conbin::text, {CALLS}) f where contypid <> 0)) as hidden
    from pg_stat_activity a join said using (pid)) f;",
        said.join(", ")
    )
}

/// Tells each run on production to end, if it is still the transaction that was looked at. A dump's session ends as a
/// whole, unless somebody shares its snapshot by now.
fn decide_sql<'a>(reports: impl Iterator<Item = &'a Report>) -> String {
    let rows: Vec<String> =
        reports.map(|report| format!("({}, '{}', {})", report.pid, report.vxid, report.dump())).collect();
    format!(
        "select d.pid, case when d.dump then pg_terminate_backend(d.pid) else pg_cancel_backend(d.pid) end
           from (values {}) d (pid, vxid, dump) join pg_stat_activity a on a.pid = d.pid
           join pg_locks l on l.pid = d.pid and l.locktype = 'virtualxid' and l.virtualxid = l.virtualtransaction
                          and l.virtualtransaction = d.vxid
          where a.backend_xid is null and not (d.dump and exists (select from pg_ls_dir('pg_snapshots')));",
        rows.join(", ")
    )
}

fn join(pids: &[i32]) -> String {
    pids.iter().map(i32::to_string).collect::<Vec<_>>().join(",")
}

/// Why a session stays where it is, if it does.
fn obstacle(memory: &Memory, facts: &Facts, single: bool) -> Option<String> {
    let dump = memory.dump;
    // Between two of its COPYs, a dump has none.
    let elsewhere = facts.copy_to.as_deref().map_or(facts.copy && !dump, |to| to != "COPY TO PIPE");
    let reads_on = memory.level == 2 && memory.read_only && memory.sees;
    let checks = [
        (!facts.reads, "it has written something, or holds or waits for a lock"),
        (memory.connections != 1, "it has a connection to somewhere else"),
        (facts.slot, "it uses a replication slot"),
        (facts.foreign, "its database has foreign tables, which a copy cannot reach"),
        (elsewhere, "it does not copy to its client, or has only just begun"),
        (dump && !reads_on, "it is a pg_dump that has not begun to read yet"),
        (dump && facts.shared, "somebody shares its view of the data, as the helpers of pg_dump -j do"),
        (!dump && !single, "it is in a transaction that may still write, or has more than one request open"),
        (!dump && memory.level == 3, "it is serializable"),
        (!dump && memory.patience > 0, "its idle_session_timeout could end it while its report is in the copy"),
        (!dump && !memory.running, "it is still being planned"),
        (!dump && !facts.one, "it is not a single SELECT or COPY ... TO STDOUT"),
        (!dump && facts.hidden, "a cast, a domain or a comparison in its database calls a function that may write"),
        (
            !dump && facts.letters,
            "it has letters outside ASCII, which pgfork cannot compare in its database's encoding",
        ),
    ];
    if let Some((_, why)) = checks.iter().find(|(stays, _)| *stays) {
        return Some((*why).into());
    }
    let names = facts.names.as_deref().filter(|_| !dump)?;
    Some(format!("it uses {names:.80}, which may write or describes this server"))
}

async fn memories(helper: &mut Helper<'_>, server: &str, pids: &[i32]) -> Result<HashMap<i32, Result<Memory, String>>> {
    let order = format!("look {server} {}", pids.iter().map(i32::to_string).collect::<Vec<_>>().join(" "));
    let (mut answer, mut seen) = (helper.order(&order).await?, String::new());
    timeout(Duration::from_secs(20), answer.read.read_to_string(&mut seen)).await.context("reading memory")??;
    let read = |line: &str| {
        let (pid, said) = line.split_once(' ')?;
        let memory = match said.strip_prefix("- ") {
            Some(why) => Err(why.to_owned()),
            None => {
                let (numbers, text) = said.split_once(" x")?;
                let numbers: Vec<i32> = numbers.split(' ').map(|n| n.parse().ok()).collect::<Option<_>>()?;
                let [running, level, read_only, sees, connections, kinds, patience] = numbers[..] else { return None };
                Ok(Memory {
                    running: running == 1,
                    level,
                    read_only: read_only == 1,
                    sees: sees == 1,
                    connections,
                    // pg_dump sets this for itself, and nobody else does: no views and no foreign tables.
                    dump: kinds == 3,
                    patience,
                    text: text.to_owned(),
                })
            }
        };
        Some((pid.parse().ok()?, memory))
    };
    // Only whole lines: the end of a statement may be what keeps it here.
    Ok(seen.split_inclusive('\n').filter_map(|line| read(line.strip_suffix('\n')?)).collect())
}

/// Finds out who may move, while everybody goes on working. First the transactions, then the memory, then a query that
/// must still see the same transactions: so all of it is about these, and stays true until they end.
async fn look(
    branch: &Branch,
    helper: &mut Helper<'_>,
    server: &str,
    open: &[Open],
    fates: &mut Fates,
) -> Result<Vec<Report>> {
    let (client, id) = (&branch.client, &branch.id);
    let known: HashMap<i32, Arc<Session>> = {
        let sessions = branch.sessions.lock().unwrap();
        let known = |session: &Arc<Session>| {
            // A dump in a copy has ended here, and its process ID may be another session's.
            let here = !matches!(*session.place.borrow(), Place::Copy(_));
            Some((session.wire.lock().unwrap().says.pid().filter(|_| here)?, session.clone()))
        };
        sessions.iter().filter_map(known).collect()
    };
    let mut databases: BTreeMap<&str, Vec<&Open>> = BTreeMap::new();
    for one in open {
        match known.contains_key(&one.pid) {
            true => databases.entry(&one.database).or_default().push(one),
            false => stays(fates, one.pid, "its connection uses end-to-end encryption or bypasses pgfork"),
        }
    }
    let pids: Vec<i32> = databases.values().flatten().map(|one| one.pid).collect();
    if pids.is_empty() {
        return Ok(Vec::new());
    }
    let memories = memories(helper, server, &pids).await?;
    let mut pending = Vec::new();
    for (database, open) in databases {
        let mut read = Vec::new();
        for one in &open {
            match memories.get(&one.pid) {
                Some(Ok(memory)) => read.push((one.pid, memory)),
                Some(Err(why)) => stays(fates, one.pid, why),
                None => stays(fates, one.pid, "its memory could not be read"),
            }
        }
        if !read.is_empty() {
            let sql = facts_sql(&read);
            pending.push((database, open, read, sql));
        }
    }
    // Check databases concurrently with a small cap so multi-database clusters do
    // not serialize one VM exec per database or spike Postgres connections.
    const FACT_CONCURRENCY: usize = 4;
    let mut checked: Vec<Option<Result<Vec<Facts>>>> = (0..pending.len()).map(|_| None).collect();
    let mut running = tokio::task::JoinSet::new();
    let mut next = 0;
    while next < pending.len() || !running.is_empty() {
        while next < pending.len() && running.len() < FACT_CONCURRENCY {
            let index = next;
            next += 1;
            let (client, id) = (client.clone(), id.clone());
            let database = pending[index].0.to_owned();
            let sql = std::mem::take(&mut pending[index].3);
            running.spawn(async move {
                let result = async {
                    let answer = vm::psql_in(&client, &id, &database, &sql, 15).await?;
                    serde_json::from_str::<Vec<Facts>>(&answer).context("reading what Postgres says")
                }
                .await;
                (index, result)
            });
        }
        if let Some(done) = running.join_next().await {
            let (index, result) = done.context("checking database facts")?;
            checked[index] = Some(result);
        }
    }
    let mut may = Vec::new();
    for ((_, open, read, _), result) in pending.into_iter().zip(checked) {
        let facts: HashMap<i32, Facts> = match result.expect("every database query finished") {
            Ok(facts) => facts.into_iter().map(|facts| (facts.pid, facts)).collect(),
            Err(error) => {
                read.iter().for_each(|(pid, _)| stays(fates, *pid, format!("it could not be checked: {error:#}")));
                continue;
            }
        };
        for (pid, memory) in read {
            let one = open.iter().find(|one| one.pid == pid).expect("it was read because it is open");
            let session = &known[&pid];
            match facts.get(&pid).filter(|facts| facts.vxid.as_ref() == Some(&one.vxid)) {
                None => stays(fates, pid, "it has just ended"),
                Some(facts) => {
                    let wire = session.wire.lock().unwrap();
                    match obstacle(memory, facts, wire.single().is_some()) {
                        Some(why) => stays(fates, pid, why),
                        None => may.push(Report {
                            pid,
                            vxid: one.vxid.clone(),
                            session: session.clone(),
                            ended: (!memory.dump).then_some(wire.says.ended),
                        }),
                    }
                }
            }
        }
    }
    Ok(may)
}

/// Reserve the sessions. Interactive dumps also need to stop client requests.
async fn hold(reports: Vec<Report>, stream: bool, fates: &mut Fates) -> Vec<Still> {
    let mut asked = Vec::new();
    let count = reports.len();
    for report in reports {
        let ((held, told), (decide, verdict)) = (oneshot::channel(), oneshot::channel());
        let (cut, wait) = stream.then(|| mpsc::channel(1)).unzip();
        report.session.order(Order { ended: report.ended, held, cut: wait.map(|rx| (count, rx)), verdict });
        asked.push((report, told, cut, decide));
    }
    let (until, mut still) = (tokio::time::Instant::now() + Duration::from_secs(1), Vec::new());
    for (report, told, cut, decide) in asked {
        match timeout_at(until, told).await {
            Ok(Ok(held)) => still.push(Still { report, held, cut, decide }),
            _ => stays(
                fates,
                report.pid,
                "it has just ended or been cancelled, or its client is still sending or reading something",
            ),
        }
    }
    still
}

/// A new copy, how long the live VM stood still for it, and the branch's turn. The copy goes with the last receiver.
type Made = (Arc<Copy>, watch::Receiver<bool>, Option<Duration>, OwnedMutexGuard<u32>);

/// Makes the copy, in a task of its own: a snapshot must be seen through, or the live VM stays paused.
async fn make(
    daemon: Arc<Daemon>,
    branch: Arc<Branch>,
    name: String,
    ahead: Point,
    (source, target): (NodeName, NodeName),
    turn: OwnedMutexGuard<u32>,
    made: oneshot::Sender<Result<Made>>,
) {
    let mut points = vec![ahead.id];
    let copy = async {
        let (point, paused) = branch.snapshot(source == target).await?;
        points.push(point.id.clone());
        if made.is_closed() {
            bail!("nobody waits for the copy any more");
        }
        let of = branch.meta.lock().unwrap().clone();
        // Not "ready", so that the next start of the daemon removes it.
        let meta = Meta {
            branch: name.clone(),
            parent: of.branch,
            port: 0,
            idle: 0,
            ready: false,
            secret: of.secret,
            history: 0,
        };
        // No patience: clients wait for this.
        let machine = daemon.start(&Source::Snapshot(point), &meta, branch.size, Duration::ZERO, Some(&target)).await?;
        let copy = Arc::new(Copy {
            name,
            machine,
            gone: watch::Sender::new(false),
            look: Mutex::default(),
            deleting: Mutex::default(),
        });
        let needed = copy.gone.subscribe();
        branch.copies.lock().unwrap().push(copy.clone());
        let keeper = copy.clone();
        tokio::spawn(async move {
            keeper.gone.closed().await;
            vm::left_behind(keeper.delete(&branch).await);
        });
        anyhow::Ok((copy, needed, paused, turn))
    }
    .await;
    // If nobody waits for it any more, this was its last receiver.
    let _ = made.send(copy);
    for point in points {
        vm::left_behind(vm::remove_point(&daemon.client, &point).await);
    }
}

/// Makes the reports in the copy ready to go on, and checks that they are still the same. Each that is gets a place and
/// a checked boundary between the two streams.
async fn prepare(
    copy: &Arc<Copy>,
    helper: &Helper<'_>,
    server: &str,
    still: &[Still],
    held: Instant,
) -> Result<HashMap<i32, (Berth, Boundary)>> {
    // A client that has cancelled may have begun something new before the snapshot. That ends in the copy with the rest.
    let still: Vec<&Still> = still.iter().filter(|still| *still.report.session.place.borrow() == Place::Held).collect();
    // A daemon outside the cluster may have an unrelated route to the
    // same private IP. Only take the shortcut for a locally held copy.
    let address = if matches!(vm::layers(&copy.machine.id).await, Ok(Some(_))) {
        vm::address(&copy.machine).ok().filter(|a| a.ip() != helper.branch.address.ip())
    } else {
        None
    };
    let mut far = Helper { branch: helper.branch, id: &copy.machine.id, address, token: helper.token.clone() };
    let mut joined = Vec::new();
    for still in &still {
        // The far end's packets must look newer than any that the copy has seen from here.
        let stamp = still.held.stamp.wrapping_add(held.elapsed().as_millis() as u32 + 8000);
        joined.push(far.order(&format!("join {} {stamp} {server}", still.report.pid)).await?);
    }
    let pids = join(&still.iter().map(|still| still.report.pid).collect::<Vec<_>>());
    // The snapshot includes the initialized psql and its backend. Reattach to
    // their pipes without another setup and PID round trip during the hold.
    let mut shell = Shell { psql: Some(far.order("sql").await?), server: server.to_owned() };
    if far.address.is_some() {
        eprintln!("{}: all copy connections use direct TCP", copy.name);
    } else {
        eprintln!("{}: using the Virtax tunnel for the copy", copy.name);
    }

    // Two statements. The first takes the next transaction ID and sees that the reports have none. The second sees them
    // still running, so whatever ID they take later is a new one.
    let clean = format!(
        "select a.pid, pg_snapshot_xmax(pg_current_snapshot()) from pg_stat_activity a
          where a.pid = any ('{{{pids}}}') and a.backend_xid is null
            and not exists (select from pg_locks l where l.pid = a.pid and not (l.granted and (
              l.locktype = 'virtualxid' or l.locktype = 'relation' and l.mode = 'AccessShareLock')));"
    );
    let running = format!(
        "select pid, virtualtransaction from pg_locks
          where locktype = 'virtualxid' and virtualxid = virtualtransaction and pid = any ('{{{pids}}}');"
    );
    // One round trip. psql still executes these as separate statements, in order.
    let checks = shell.ask(&format!("{}\n{clean}\n\\echo :running:\n{running}", cleanup::alone(&pids))).await?;
    let (clean, running) = checks.split_once(":running:").context("the copy did not finish its checks")?;
    let rows = |answer: &str| -> HashMap<i32, String> {
        let row =
            |line: &str| line.split_once('|').and_then(|(pid, value)| Some((pid.parse().ok()?, value.to_owned())));
        answer.lines().filter_map(row).collect()
    };
    let (clean, running) = (rows(clean), rows(running));
    let next = clean.values().next().cloned().unwrap_or_default();
    *copy.look.lock().await = Some((shell, next));
    let mut ready = HashMap::new();
    for (still, mut stream) in still.iter().zip(joined) {
        let (pid, mut said) = (still.report.pid, Vec::new());
        while said.last() != Some(&b'\n') {
            said.push(timeout(Duration::from_secs(5), stream.read.read_u8()).await??);
        }
        // Before the checks, because without a place in `ready` its run in the copy is cancelled.
        let berth = Berth {
            copy: copy.clone(),
            read: stream.read,
            write: Some(stream.write),
            pid,
            done: false,
            gone: copy.gone.subscribe(),
        };
        let said = String::from_utf8_lossy(&said);
        let Some(boundary) = still.held.boundary(&said) else {
            eprintln!("{}: pid {pid} has no matching byte boundary: {}", copy.name, said.trim());
            continue;
        };
        if clean.contains_key(&pid) && running.get(&pid) == Some(&still.report.vxid) {
            ready.insert(pid, (berth, boundary));
        }
    }
    if *copy.gone.borrow() {
        bail!("{} was deleted before it was ready", copy.name);
    }
    Ok(ready)
}

/// Fetch the base before the hold so only the dirty delta needs the pool during startup.
async fn stage(branch: &Branch, ahead: &Point, target: &NodeName, until: Option<Instant>, stream: bool) -> Result<()> {
    let point = branch.client.point(ahead);
    let mut accepted = false;
    let fetch = async {
        let mut state = match point.pin().on(target).await {
            // A pin needs space for the whole disk. A regular start can still work.
            Err(virtax::Error::Exhausted(virtax::Exhausted::NoRoomToPin { .. })) => return Ok(()),
            result => result?,
        };
        accepted = true;
        loop {
            let pinned = state.pinned.context("the snapshot lost its pin")?;
            if pinned.on.contains(target) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            state = point.get().await?;
        }
    };
    let limit = Instant::now() + Duration::from_secs(15);
    let deadline = until.map_or(limit, |end| end.min(limit));
    match timeout_at(deadline.into(), fetch).await {
        // A pin is an optimization. If Virtax accepted it but the progress reply
        // stalled, a streaming move can still try ordinary startup. The caller
        // checks the migration deadline before holding any report.
        Err(_) if stream && accepted => Ok(()),
        result => result.context("the destination did not finish fetching the snapshot")?,
    }
}

pub async fn run(
    daemon: &Arc<Daemon>,
    branch: &Arc<Branch>,
    pids: &[i32],
    older_than: u64,
    mut guard: Option<crate::guard::Selection<'_>>,
) -> Result<String> {
    let (name, client) = (branch.name(), &daemon.client);
    // The idle timer has it while it asks whether the database is at rest.
    let Ok(mut turn) = timeout(Duration::from_secs(5), branch.moving.clone().lock_owned()).await else {
        bail!("reports are being moved off {name} already, or it is falling asleep");
    };
    if *branch.gate.read().await {
        bail!("{name} is asleep, so no report runs on it");
    }
    let mut helper = Helper::start(branch).await?;
    let mut shell = helper.shell().await?;
    let open = shell.ask(&open_sql(pids, older_than)).await?;
    let mut open: Vec<Open> = serde_json::from_str(&open).context("reading the open transactions")?;
    let until = guard.as_ref().and_then(|g| g.deadline);
    if let Some(g) = &guard {
        open.retain(|one| g.expected.iter().any(|b| b.pid == one.pid && b.vxid == one.vxid));
    }
    let mut fates = Fates::new();
    if guard.is_none() {
        for pid in pids.iter().filter(|pid| open.iter().all(|one| one.pid != **pid)) {
            stays(&mut fates, *pid, "no such session has a transaction open");
        }
    } else if open.is_empty() {
        // Every transaction from the lock sample ended. Do not move a later query on the same PID.
        return Ok(String::new());
    }
    let reports = look(branch, &mut helper, &shell.server, &open, &mut fates).await?;
    // Cache only refusals of specific transactions, never storage errors or another PID's fate.
    if let Some(refused) = guard.as_mut().and_then(|g| g.refused.as_deref_mut()) {
        refused.extend(open.iter().filter(|o| fates.contains_key(&o.pid)).map(|o| (o.pid, o.vxid.clone())));
    }
    let mut pauses = Vec::new();
    if !reports.is_empty() {
        if guard.is_some() {
            if until.is_some() && !fates.is_empty() {
                return report(&name, &open, pids, older_than, &pauses, &fates);
            }
            if until.is_some_and(|deadline| Instant::now() >= deadline) {
                bail!("migration deadline expired before the snapshot");
            }
            if !branch.copies.lock().unwrap().is_empty() {
                bail!("a report copy is already running on {name}");
            }
        }
        let workers = vm::copy_workers(client, &branch.id, branch.size.memory).await.context("nothing was moved")?;
        let (source, target) = &workers;
        // Saves most of the memory while everybody goes on, so that the one that counts has little left to save.
        // Across workers let Virtax freeze and thaw the VM within each capture.
        let (ahead, paused) = branch.snapshot(source == target).await?;
        pauses.push(paused);
        // Keep the original report running while the destination fetches the base.
        // Waiting until copy startup to fetch it can consume the entire readiness budget.
        let stream = source != target && !reports.iter().any(Report::dump);
        let staged = if source == target { Ok(()) } else { stage(branch, &ahead, target, until, stream).await };
        let held = Instant::now();
        let expired = until.is_some_and(|deadline| held >= deadline);
        let still = if staged.is_ok() && !expired { hold(reports, stream, &mut fates).await } else { Vec::new() };
        // Remember only failures before the handoff. A pending cancellation or
        // broken stream must never turn into permission to retry DDL.
        let mut missed: Vec<_> = if until.is_some() {
            open.iter().filter(|o| !still.iter().any(|s| s.report.pid == o.pid)).map(|o| o.pid).collect()
        } else {
            Vec::new()
        };
        if still.is_empty() {
            vm::left_behind(vm::remove_point(client, &ahead.id).await);
            if expired {
                bail!("migration deadline expired during the snapshot");
            }
        } else {
            *turn += 1;
            let copy = format!("{name}.{}", *turn);
            let (tell, made) = oneshot::channel();
            tokio::spawn(make(daemon.clone(), branch.clone(), copy, ahead, workers.clone(), turn, tell));
            pauses.push(
                hand_over(still, made, (&helper, shell), (source, target), held, until, (&mut fates, &mut missed))
                    .await?,
            );
        }
        // A short report can finish while another is moving. Check its original
        // transaction after releasing the holds, outside the client pause.
        if !missed.is_empty() {
            let now: Vec<Open> = serde_json::from_str(&vm::psql(client, &branch.id, &open_sql(&missed, 0), 5).await?)?;
            open.retain(|o| !missed.contains(&o.pid) || now.iter().any(|n| n.pid == o.pid && n.vxid == o.vxid));
            if open.is_empty() {
                return Ok(String::new());
            }
        }
        staged.context("nothing was moved, and all reports run on where they were")?;
    }
    let present: Vec<_> = open.iter().map(|one| one.pid).collect();
    let named = if guard.is_some() { &present[..] } else { pids };
    report(&name, &open, named, older_than, &pauses, &fates)
}

/// From the held sessions to their verdicts. If anything goes wrong before production is told, they stay there. Returns
/// how long production stood still.
async fn hand_over(
    mut still: Vec<Still>,
    made: oneshot::Receiver<Result<Made>>,
    (helper, mut production): (&Helper<'_>, Shell),
    (source, target): (&NodeName, &NodeName),
    held: Instant,
    until: Option<Instant>,
    (fates, missed): (&mut Fates, &mut Vec<i32>),
) -> Result<Option<Duration>> {
    let streaming = still.iter().all(|s| s.cut.is_some());
    let prepare_copy = async {
        let (copy, needed, paused, turn) = made.await??;
        let ready = prepare(&copy, helper, &production.server, &still, held).await?;
        anyhow::Ok((copy, needed, ready, paused, turn))
    };
    let budget = if source == target { LONGEST_HOLD } else { REMOTE_READY };
    let limit = |end: Instant| tokio::time::Instant::from_std(until.map_or(end, |stop| stop.min(end)));
    // A live source can continue throughout transfer and startup. The guard's
    // absolute deadline still applies, including while rows are flowing.
    let mut deadline = limit(held + budget);
    let preparing = if streaming { limit(held + LONGEST_HOLD) } else { deadline };
    let (copy, _needed, mut ready, paused, turn) = match timeout_at(preparing, prepare_copy).await {
        Ok(result) if tokio::time::Instant::now() < preparing => result,
        _ if until.is_some_and(|end| Instant::now() >= end) => {
            Err(anyhow!("migration deadline expired before handoff"))
        }
        _ if streaming => Err(anyhow!("the copy did not finish starting while streaming")),
        _ => Err(anyhow!("the copy was not ready after {} s", budget.as_secs())),
    }
    .context("nothing was moved, and all reports run on where they were")?;

    // A slow startup leaves a longer prefix to verify. Give live replay its own
    // bound only while the client keeps making progress. Down::follow drops the
    // channel on cancellation or three seconds without a completed flush.
    // A batch must cut together, without waiting for one member to replay.
    if let [s] = still.as_mut_slice()
        && let Some(cut) = &s.cut
        && let Some((berth, boundary)) = ready.get_mut(&s.report.pid)
    {
        let replay = async {
            let (tx, rx) = oneshot::channel();
            cut.send(Replay::Prefix(tx)).await.map_err(|_| anyhow!("report ended before replay"))?;
            let prefix = rx.await?;
            let write = berth.write.as_mut().context("copy closed")?;
            s.held.catch_up(boundary, &mut berth.read, write, &prefix, Some(cut)).await
        };
        let end = limit(Instant::now() + LONGEST_HOLD);
        tokio::select! {
            biased;
            _ = cut.closed() => { ready.remove(&s.report.pid); }
            _ = tokio::time::sleep_until(end) => bail!("nothing was moved, live replay did not finish in time"),
            result = replay => result.context("nothing was moved, the streams could not be verified")?,
        }
    }
    if streaming {
        deadline = limit(Instant::now() + budget);
    }
    let cut_deadline = deadline;
    let mut tails = Vec::new();
    let cut_all = async {
        for s in &mut still {
            let Some(cut) = s.cut.take() else { continue };
            if !ready.contains_key(&s.report.pid) {
                continue;
            }
            let (tx, rx) = oneshot::channel();
            if cut.send(Replay::Cut(tx)).await.is_ok()
                && let Ok((last, tail)) = rx.await
            {
                // Include any time already spent waiting for replay credit.
                deadline = deadline.min(limit(last + budget));
                tails.push((s, tail));
            } else {
                ready.remove(&s.report.pid);
            }
        }
    };
    timeout_at(cut_deadline, cut_all).await.context("nothing was moved, the report did not reach the cut")?;
    let ready = async {
        for (s, tail) in tails {
            let (berth, boundary) = ready.get_mut(&s.report.pid).unwrap();
            let write = berth.write.as_mut().context("copy closed")?;
            s.held.catch_up(boundary, &mut berth.read, write, &tail, None).await?;
        }
        // Placement may have changed during the two captures. Check it before cancelling anything.
        let branch = helper.branch;
        let main = branch.client.machine(&branch.id);
        let other = branch.client.machine(&copy.machine.id);
        let (main, now) = tokio::try_join!(
            vm::within("checking the source", 5, main.get()),
            vm::within("checking the copy", 5, other.get()),
        )?;
        if vm::running_on(&main) != Some(source) || vm::running_on(&now) != Some(target) {
            bail!("worker placement changed during the move");
        }
        anyhow::Ok((ready, paused, turn))
    };
    let ready = timeout_at(deadline, ready).await;
    // A ready future can win timeout_at even on its first poll after a scheduling delay.
    let ready = match ready {
        Ok(result) if tokio::time::Instant::now() < deadline => result,
        _ if until.is_some_and(|end| end <= Instant::now()) => {
            Err(anyhow!("migration deadline expired before handoff"))
        }
        _ => Err(anyhow!("the copy was not ready after {} s", budget.as_secs())),
    };
    let (mut ready, paused, _turn) = ready.context("nothing was moved, and all reports run on where they were")?;
    let mut go = Vec::new();
    for still in still {
        match ready.remove(&still.report.pid) {
            // From here on its client can't take it back by a cancel.
            Some(at) if still.report.session.release(Place::Decided(at.0.copy.machine.id.clone())) => {
                go.push((still, at))
            }
            _ => {
                if streaming && until.is_some() {
                    missed.push(still.report.pid);
                }
                stays(fates, still.report.pid, "it ended, changed or was cancelled before its copy was ready");
            }
        }
    }
    if go.is_empty() {
        return Ok(paused);
    }
    // Rule 1. From here on there is no way back: production's run may have ended already.
    let told = match production.ask(&decide_sql(go.iter().map(|(still, _)| &still.report))).await {
        Ok(told) => told,
        Err(error) => {
            go.into_iter().for_each(|(still, _)| drop(still.decide.send(Verdict::Close)));
            bail!("nobody knows which reports have ended on production, so their connections were closed: {error:#}");
        }
    };
    let ended: HashSet<i32> = told.lines().filter_map(|line| line.strip_suffix("|t")?.parse().ok()).collect();
    let mut outcomes = Vec::new();
    for (Still { report, decide, .. }, (berth, boundary)) in go {
        let pid = report.pid;
        if ended.contains(&pid) {
            let (moved, came) = oneshot::channel();
            let _ = decide.send(Verdict::Go { berth, boundary, moved });
            outcomes.push((pid, came));
        } else {
            stays(fates, pid, "it has just ended, or begun to write or to share its view of the data");
        }
    }
    // Never grant a second full hold. Once cancellation has been sent we may only report pending,
    // never resume a possibly cancelled production run.
    let until = deadline + Duration::from_secs(1);
    for (pid, came) in outcomes {
        match timeout_at(until, came).await {
            Ok(Ok(waited)) => {
                fates.insert(pid, ("moved", format!("-> {target}, its client waited {:.1} s", waited.as_secs_f64())));
            }
            Ok(Err(_)) => stays(fates, pid, "its connection broke"),
            Err(_) => {
                let why = "it was told to end, and nobody knows yet whether it has. If so, it moves";
                fates.insert(pid, ("pending", why.into()));
            }
        }
    }
    Ok(paused)
}

fn report(
    name: &str,
    open: &[Open],
    named: &[i32],
    older_than: u64,
    pauses: &[Option<Duration>],
    fates: &Fates,
) -> Result<String> {
    if fates.is_empty() {
        return Ok(format!("no report has been running on {name} for {older_than} s or more"));
    }
    let time = |age: u64| match age {
        0..120 => format!("{age} s"),
        120..7200 => format!("{} min", age / 60),
        _ => format!("{} h", age / 3600),
    };
    let mut lines = Vec::new();
    for (pid, (fate, rest)) in fates {
        let one = open.iter().find(|one| one.pid == *pid);
        let running = one.map_or_else(String::new, |one| format!("running {:>7}  ", time(one.age)));
        // This also goes to the daemon log and watch events. SQL can contain private values.
        lines.push(format!("{fate:<7} pid {pid:<7}  {running}{rest}"));
    }
    if !pauses.is_empty() {
        let seconds: Vec<_> = pauses.iter().flatten().map(|pause| format!("{:.2} s", pause.as_secs_f64())).collect();
        if seconds.len() == pauses.len() {
            lines.push(format!("{name} stood still for {}", seconds.join(" and then ")));
        } else {
            lines.push(format!("{name} snapshot pauses were not measured"));
        }
    }
    let text = lines.join("\n");
    eprintln!("{text}");
    match named.iter().any(|pid| fates.get(pid).is_none_or(|(fate, _)| *fate != "moved")) {
        true => bail!("{text}"),
        false => Ok(text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_answer_to_a_question_that_was_given_up_is_nobody_elses() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let there = tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let mut psql = listener.accept().await.unwrap().0;
        let mut shell = Shell { psql: Some(vm::Pipe::tcp(there)), server: String::new() };
        assert!(timeout(Duration::from_millis(50), shell.ask("select 'nothing was changed'")).await.is_err());
        psql.write_all(b"nothing was changed\n:end:\n").await.unwrap();
        assert!(shell.ask("select 'was something changed?'").await.is_err());
    }
}
