//! What runs inside a fork before anyone may connect: it must stop being the parent.

use anyhow::{Result, bail};
use virtax::{Client, MachineId};

use crate::vm::psql;

/// Ends every other session. A fork wakes up holding copies of its parent's sessions, replication senders included.
pub const END_SESSIONS: &str = "
do $$
begin
  for i in 1..500 loop
    perform pg_stat_clear_snapshot();
    perform pg_terminate_backend(pid) from pg_stat_activity
      where pid <> pg_backend_pid() and backend_type in ('client backend', 'walsender');
    if not found then return; end if;
    perform pg_sleep(0.01);
  end loop;
  raise exception 'sessions were still there after 5 seconds';
end $$;
";

/// Settings that would make a fork wait for its parent's standby or write into its parent's WAL archive, each with a
/// value that does nothing. The psql variable selects those that are not at that value yet, now or after the next
/// reload: of several lines for one setting, Postgres takes the last.
const SETTINGS: &str = r"
\set attached 'from (values (''synchronous_standby_names'', ''''), (''synchronized_standby_slots'', ''''), (''archive_library'', ''''), (''archive_command'', ''/bin/true'')) as setting(name, harmless) where (current_setting(name) <> harmless and (name not like ''archive%'' or current_setting(''archive_mode'') <> ''off'')) or harmless <> (select setting from pg_file_settings file where lower(file.name) = setting.name order by seqno desc limit 1)'
";

/// Each ALTER SYSTEM is a statement of its own, because it refuses to run inside a transaction. pg_reload_conf() only
/// sends a signal, so the script then watches until this session sees the new values.
const DETACH: &str = r"
select format('alter system set %I = %L', name, harmless) :attached \gexec
\o /dev/null
select pg_reload_conf() where exists (select 1 :attached);
select 1 where exists (select 1 :attached) \watch i=0.01 c=500 m=1
\o
";

/// One row that says whether the fork is its own database now.
const CHECK: &str = r"
select (select count(*) from pg_stat_activity
          where pid <> pg_backend_pid() and backend_type in ('client backend', 'walsender')),
       (select count(*) from pg_replication_slots where slot_name <> 'pg_conflict_detection'),
       (select count(*) from pg_subscription),
       (select count(*) from pg_subscription where subenabled or subslotname is not null),
       pg_is_in_recovery(),
       not exists (select 1 :attached),
       (select count(*) from pg_prepared_xacts);
";

/// Writes a psql script that detaches every subscription, each in its own database.
const SUBSCRIPTIONS: &str = r"
select format(E'\\connect %I\nalter subscription %I disable;\nalter subscription %I set (slot_name = none);',
              d.datname, s.subname, s.subname)
  from pg_subscription s join pg_database d on d.oid = s.subdbid;
";

/// The same for replication slots, which would keep WAL for readers that never come. Postgres 19 owns
/// pg_conflict_detection and refuses to drop it.
const SLOTS: &str = r"
select format(E'\\connect %I\nselect pg_drop_replication_slot(%L);', coalesce(database, 'postgres'), slot_name)
  from pg_replication_slots where slot_name <> 'pg_conflict_detection';
";

/// Cleans a fork up and checks the result. Returns a warning to show the user, if there is one.
/// A database with no replication, the usual case, takes one call.
pub async fn clean(client: &Client, id: &MachineId) -> Result<Option<String>> {
    let mut found = psql(client, id, &format!("{END_SESSIONS}{SETTINGS}{DETACH}{CHECK}"), 15).await?;
    if !found.starts_with("0|0|0|") {
        // In this order: a subscription to another database of the same server keeps its slot in use.
        for list in [SUBSCRIPTIONS, SLOTS] {
            let script = psql(client, id, list, 5).await?;
            // These commits can wait for the parent's standby until the checkpointer has reloaded too.
            let script = format!("\\o /dev/null\n{script}\n\\connect postgres\n{END_SESSIONS}");
            psql(client, id, &script, 15).await?;
        }
        found = psql(client, id, &format!("{SETTINGS}{CHECK}"), 5).await?;
    }
    let parts: Vec<&str> = found.split('|').collect();
    let [sessions, slots, _, subscriptions, recovering, detached, prepared] = parts[..] else {
        bail!("the fork's check answered {found:?}");
    };
    if (sessions, slots, subscriptions, recovering, detached) != ("0", "0", "0", "f", "t") {
        bail!(
            "the fork still looks like its parent: {sessions} sessions, {slots} replication slots, \
             {subscriptions} attached subscriptions, in recovery: {recovering}, replication settings cleared: {detached}"
        );
    }
    Ok((prepared != "0").then(|| format!("{prepared} prepared transactions came along and still hold their locks")))
}
