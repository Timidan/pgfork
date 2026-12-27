//! Automatic moves are tied to a specific PostgreSQL transaction, never just a reusable PID.
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use tokio::time::sleep;

use crate::branch::Branch;
use crate::daemon::Daemon;
use crate::{moving, vm};

#[derive(Deserialize)]
pub struct Blocker {
    pub pid: i32,
    pub vxid: String,
    skip: bool,
}

// Pass the statement as data, never as psql input. Only a lock timeout rolls back to the
// subtransaction and collects holders. The lock queue is clear before we even start a move.
fn attempt(ddl: &str, lock: u64, remaining: u64) -> String {
    use std::fmt::Write;
    let mut hex = String::new();
    for byte in ddl.bytes() {
        write!(&mut hex, "{byte:02x}").unwrap();
    }
    format!(
        r#"
begin;
set local pgfork.blocked = '';
set local lock_timeout = {lock};
set local statement_timeout = {remaining};
do $migrate$
declare
    ddl text := convert_from(decode('{hex}','hex'), 'UTF8');
    parts text[];
begin
    parts := regexp_match(ddl, '^alter\s+table\s+(?:if\s+exists\s+)?(?:only\s+)?((?:"(?:[^"]|"")+"|[a-z_][a-z0-9_$]*)(?:\s*\.\s*(?:"(?:[^"]|"")+"|[a-z_][a-z0-9_$]*))?)\s+(.+)$', 'i');
    if parts is null then
        raise exception 'expected ALTER TABLE and a table name';
    end if;
    begin
        execute ddl;
    exception when sqlstate '55P03' then
        -- Only these changes are known to conflict with ordinary readers. A timeout
        -- on a weaker lock (e.g. VALIDATE CONSTRAINT) does not implicate them.
        if parts[2] !~* '^(?:rename|add\s+column|drop\s+column|alter\s+column\s+\S+\s+(?:set\s+not\s+null|drop\s+not\s+null|type))\M' then
            raise;
        end if;
        perform set_config('pgfork.blocked', parts[1], true);
    end;
end
$migrate$;
select case when current_setting('pgfork.blocked') = '' then 'committed'
else (select coalesce(json_agg(b),'[]')::text from (
    select l.pid, l.virtualtransaction as vxid,
           bool_or(l.mode <> 'AccessShareLock') and a.state <> 'idle in transaction' as skip
    from pg_locks l join pg_stat_activity a using (pid)
    where l.granted and l.locktype = 'relation' and l.database = (select oid from pg_database where datname = current_database())
      and l.relation = to_regclass(current_setting('pgfork.blocked', true))
      and a.backend_type = 'client backend' and l.pid <> pg_backend_pid()
    group by l.pid, l.virtualtransaction, a.state
) b) end;
commit;
"#
    )
}

pub async fn migrate(daemon: &Arc<Daemon>, branch: &Arc<Branch>, ddl: &str, lock: u64, limit: u64) -> Result<String> {
    let ddl = ddl.trim().strip_suffix(';').unwrap_or(ddl.trim());
    if ddl.is_empty() || ddl.contains(';') || ddl.contains('\0') {
        bail!("supply one ALTER TABLE statement");
    }
    if lock == 0 || limit == 0 || limit > i32::MAX as u64 {
        bail!("expected positive timeouts up to {} ms", i32::MAX);
    }
    let until = Instant::now() + Duration::from_millis(limit);
    let mut actions = String::new();
    let mut last = Vec::new();
    let mut wait = lock;
    loop {
        let answer = {
            let _awake = branch.awake().await?;
            let remaining = until.saturating_duration_since(Instant::now()).as_millis() as u64;
            if remaining == 0 {
                bail!("{actions}migration timed out after {limit} ms, last blocking pids {last:?}");
            }
            let sql = attempt(ddl, wait.min(remaining), remaining);
            vm::psql(&branch.client, &branch.id, &sql, remaining.div_ceil(1000) + 1).await?
        };
        if answer == "committed" {
            return Ok(format!("{actions}committed on {}", branch.name()));
        }
        let blocked: Vec<Blocker> = serde_json::from_str(&answer).context("reading migration blockers")?;
        last = blocked.iter().map(|b| b.pid).collect();
        let reports: Vec<_> = blocked.into_iter().filter(|b| !b.skip).collect();
        if reports.is_empty() {
            // A transient writer (or a transaction which has just ended). Leave gaps in the queue.
            sleep(Duration::from_millis(100).min(until.saturating_duration_since(Instant::now()))).await;
        } else {
            let moved = evacuate(daemon, branch, &reports, Some(until), None).await?;
            if moved.is_empty() {
                continue;
            }
            actions.push_str(&moved);
            actions.push('\n');
            wait = 200;
        }
    }
}

pub struct Selection<'a> {
    pub expected: &'a [Blocker],
    pub deadline: Option<Instant>,
    pub refused: Option<&'a mut HashSet<(i32, String)>>,
}

async fn evacuate(
    daemon: &Arc<Daemon>,
    branch: &Arc<Branch>,
    reports: &[Blocker],
    deadline: Option<Instant>,
    refused: Option<&mut HashSet<(i32, String)>>,
) -> Result<String> {
    let pids: Vec<_> = reports.iter().map(|b| b.pid).collect();
    moving::run(daemon, branch, &pids, 0, Some(Selection { expected: reports, deadline, refused })).await
}

#[derive(Default)]
pub struct Watcher {
    refused: HashSet<(i32, String)>,
    last: Option<Instant>,
}

pub async fn poll(daemon: &Arc<Daemon>, branch: &Arc<Branch>, lock_wait: u64, dead: u64, age: u64) -> Result<String> {
    let Ok(mut watcher) = branch.watcher.try_lock() else { return Ok(String::new()) };
    if watcher.last.is_some_and(|at| at.elapsed() < Duration::from_secs(5)) || !branch.copies.lock().unwrap().is_empty()
    {
        return Ok(String::new());
    }
    let sql = format!(
        r"
with sessions as materialized (
    select pid, backend_xmin, xact_start, backend_type
    from pg_stat_activity where datname = current_database() and pid <> pg_backend_pid()
), waiting as (
    select unnest(pg_blocking_pids(pid)) as pid from pg_locks
     where not granted and waitstart <= clock_timestamp() - interval '{lock_wait} ms'
), oldest as (
    select max(age(backend_xmin)) as age from sessions
)
select coalesce(json_agg(b),'[]') from (
    select s.pid, l.virtualtransaction as vxid,
      not (s.pid in (select pid from waiting) or (
          s.backend_xmin is not null and age(s.backend_xmin) = (select age from oldest)
          and s.xact_start <= clock_timestamp() - interval '{age} ms'
          and exists (select from pg_stat_user_tables where n_dead_tup >= {dead})
      )) as skip
    from sessions s join pg_locks l using (pid)
    where l.locktype = 'virtualxid' and l.virtualxid = l.virtualtransaction
      and s.backend_type = 'client backend'
) b;"
    );
    let mut reports: Vec<Blocker> = {
        let gate = branch.gate.read().await;
        if *gate {
            return Ok(String::new());
        }
        serde_json::from_str(&vm::psql(&branch.client, &branch.id, &sql, 5).await?)?
    };
    watcher.refused.retain(|(pid, vxid)| reports.iter().any(|b| b.pid == *pid && b.vxid == *vxid));
    reports.retain(|b| !b.skip && !watcher.refused.contains(&(b.pid, b.vxid.clone())));
    if reports.is_empty() {
        return Ok(String::new());
    }
    let (action, detail) = match evacuate(daemon, branch, &reports, None, Some(&mut watcher.refused)).await {
        Ok(message) if message.is_empty() => return Ok(String::new()),
        Ok(message) => ("moved", message),
        Err(error) => ("refused", format!("{error:#}")),
    };
    watcher.last = Some(Instant::now());
    Ok(serde_json::json!({"branch":branch.name(),"action":action,"detail":detail}).to_string())
}
