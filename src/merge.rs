//! A fork carries its own ordered ALTER TABLE statements and the parent's confirmed progress.

use std::collections::BTreeMap;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::branch::Branch;
use crate::daemon::{Daemon, Source};
use crate::{guard, vm};

const PREFIX: &str = "pgfork.merge.";
const LOCK: u64 = 50;
const LIMIT: u64 = 60_000;

#[derive(Serialize, Deserialize)]
pub struct Record {
    parent: String,
    schema: String,
    ddl: Vec<String>,
    applied: usize,
    pending: bool,
}

async fn fingerprint(branch: &Arc<Branch>) -> Result<String> {
    let _awake = branch.awake().await?;
    vm::fingerprint(&branch.client, &branch.id).await
}

impl Record {
    pub async fn new(parent: &Branch, branch: &Arc<Branch>) -> Result<Self> {
        Ok(Self {
            parent: parent.id.to_string(),
            schema: fingerprint(branch).await?,
            ddl: Vec::new(),
            applied: 0,
            pending: false,
        })
    }

    pub fn load(labels: &BTreeMap<String, String>) -> Result<Option<Self>> {
        let mut data = String::new();
        for (i, (key, part)) in labels.iter().filter(|(k, _)| k.starts_with(PREFIX)).enumerate() {
            if key != &format!("{PREFIX}{i:02}") {
                bail!("the migration record is incomplete");
            }
            data.push_str(part);
        }
        if data.is_empty() {
            return Ok(None);
        }
        let record: Self = serde_json::from_str(&data).context("reading the migration record")?;
        if record.applied > record.ddl.len() {
            bail!("invalid merge progress");
        }
        Ok(Some(record))
    }

    pub fn labels(&self, labels: &mut BTreeMap<String, String>) -> Result<()> {
        let data = serde_json::to_string(self)?;
        let mut rest = data.as_str();
        // Virtax allows 64 labels of 255 bytes each, seven already used. Never split a UTF-8 character.
        let mut i = 0;
        while !rest.is_empty() {
            if labels.len() == 64 {
                bail!("the migration record won't fit in the VM's 64 labels");
            }
            let (part, tail) = rest.split_at(rest.floor_char_boundary(255));
            labels.insert(format!("{PREFIX}{i:02}"), part.into());
            rest = tail;
            i += 1;
        }
        Ok(())
    }

    async fn save(&self, branch: &Branch) -> Result<()> {
        let meta = branch.meta.lock().unwrap().clone();
        branch.save(&meta, Some(self)).await
    }

    async fn check(&self, branch: &Arc<Branch>) -> Result<()> {
        if self.pending {
            bail!("the outcome of statement {} is unknown, refusing to replay it", self.applied + 1);
        }
        if fingerprint(branch).await? != self.schema {
            bail!("the schema of {} was changed outside pgfork", branch.name());
        }
        Ok(())
    }
}

pub async fn migrate(
    daemon: &Arc<Daemon>,
    branch: &Arc<Branch>,
    record: &mut Option<Record>,
    ddl: &str,
    lock: u64,
    limit: u64,
) -> Result<String> {
    let Some(record) = record else {
        return guard::migrate(daemon, branch, ddl, lock, limit).await;
    };
    // A failure in the rehearsal VM says nothing about a commit on the
    // live parent. Only failures after this block can leave a merge pending.
    let expected = async {
        record.check(branch).await?;
        // Leave space for the progress counter and UTF-8 boundaries before changing the database.
        if serde_json::to_vec(record)?.len() + serde_json::to_vec(ddl)?.len() + 1 > 14_000 {
            bail!("the migration record would exceed 14,000 bytes in Virtax labels");
        }
        // SQL clients don't take the daemon's schema lock. Derive the expected schema
        // independently, so a concurrent ALTER cannot become part of our history.
        let expected = rehearse(daemon, branch, async |trial| {
            record.check(&trial).await?;
            guard::migrate(daemon, &trial, ddl, lock, limit).await?;
            fingerprint(&trial).await
        })
        .await?;
        record.check(branch).await?;
        anyhow::Ok(expected)
    }
    .await
    .map_err(|error| anyhow::anyhow!("before applying the migration: {error:#}"))?;
    let answer = guard::migrate(daemon, branch, ddl, lock, limit).await?;
    let actual =
        fingerprint(branch).await.context(vm::Unconfirmed("committed but could not fingerprint the schema"))?;
    if actual != expected {
        bail!(vm::Unconfirmed("committed but the schema changed outside pgfork, migration not recorded"));
    }
    if expected == record.schema {
        return Ok(format!("{answer}, no schema change to merge"));
    }
    record.schema = expected;
    record.ddl.push(ddl.into());
    record.save(branch).await.context(vm::Unconfirmed("committed but could not save the migration record"))?;
    Ok(answer)
}

async fn rehearse<T>(
    daemon: &Arc<Daemon>,
    parent: &Arc<Branch>,
    run: impl AsyncFnOnce(Arc<Branch>) -> Result<T>,
) -> Result<T> {
    let name = format!("{}.merge", parent.name());
    // No pause measurement is reported for rehearsals. Virtax can capture
    // the running VM without a separate pause and resume on the parent.
    let (point, _) = parent.snapshot(false).await?;
    let id = point.id.clone();
    let fork = daemon.clean_fork(parent, &Source::Snapshot(point), &name, 0, None).await;
    let removed = vm::remove_point(&daemon.client, &id).await;
    let (machine, trial, _) = fork?;
    let result = async {
        removed?;
        run(trial).await
    }
    .await;
    let deleted = vm::destroy(&daemon.client, &machine).await.context("deleting the rehearsal fork");
    if let (Err(failure), Err(cleanup)) = (&result, &deleted) {
        bail!("{failure:#}. {cleanup:#}");
    }
    deleted.and(result)
}

pub async fn run(daemon: &Arc<Daemon>, branch: &Arc<Branch>) -> Result<String> {
    let name = branch.name();
    let mut child = branch.schema.write().await;
    let parent_name = branch.meta.lock().unwrap().parent.clone();
    if parent_name.is_empty() {
        bail!("{name} has no parent");
    }
    let record = child.as_mut().with_context(|| format!("{name} has no schema record from its fork"))?;
    let parent = daemon
        .branch(&parent_name)
        .ok()
        .filter(|p| p.id.as_str() == record.parent)
        .with_context(|| format!("the parent of {name} ({parent_name}) is missing"))?;
    let mut target =
        parent.schema.try_write().with_context(|| format!("a schema change is in progress on {parent_name}"))?;
    record.check(branch).await?;
    let total = record.ddl.len();
    if total == 0 {
        bail!("{name} has no recorded changes");
    }
    if record.applied == total {
        bail!("{name} is already merged into {parent_name}");
    }
    rehearse(daemon, &parent, async |trial| {
        for (i, ddl) in record.ddl.iter().enumerate().skip(record.applied) {
            guard::migrate(daemon, &trial, ddl, LOCK, LIMIT)
                .await
                .with_context(|| format!("rehearsal failed on statement {}: {ddl}", i + 1))?;
        }
        Ok(())
    })
    .await?;
    record.check(branch).await?;
    let mut report = String::new();
    while record.applied < total {
        let i = record.applied;
        let ddl = &record.ddl[i];
        // A crash after this write and before the next leaves no permission to retry.
        record.pending = true;
        if let Err(error) = record.save(branch).await {
            record.pending = false;
            return Err(error.context(format!("stopped before statement {} of {total}", i + 1)));
        }
        match migrate(daemon, &parent, &mut target, ddl, LOCK, LIMIT).await {
            Ok(answer) => {
                report.push_str(&format!("statement {}/{}: {ddl}\n{answer}\n", i + 1, total));
                record.applied += 1;
            }
            Err(error) => {
                if error.is::<vm::Unconfirmed>() || error.is::<serde_json::Error>() {
                    bail!("first {i} of {total} applied, outcome of statement {} ({ddl}) unknown: {error:#}", i + 1);
                }
                record.pending = false;
                record.save(branch).await?;
                bail!(
                    "first {i} of {total} applied, {} not applied. Statement {} ({ddl}): {error:#}",
                    total - i,
                    i + 1
                );
            }
        }
        record.pending = false;
        record
            .save(branch)
            .await
            .with_context(|| format!("first {} of {total} applied but could not save merge progress", i + 1))?;
    }
    Ok(format!("{report}merged {name} into {parent_name}"))
}
