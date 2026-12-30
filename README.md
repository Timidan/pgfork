# pgfork

**Rename a PostgreSQL column while a client is still exporting it under its old name.**

```bash
pgfork migrate main 'ALTER TABLE orders RENAME COLUMN old_total TO total_cents'
```

A long `COPY` holds a read lock on `orders`. The rename needs an exclusive lock. Once it queues, even new writes can get stuck behind it.

`pgfork migrate` applies the rename on the original database. A temporary [Virtax](https://github.com/boxd-sh/virtax) copy finishes the client’s running export on the old schema. The client stays connected through a brief pause. The next query on that connection runs on the original database and sees the new schema.

[Watch a migration and a merge, with the real terminal, 2:13](https://youtu.be/TewStDN_Nlk)

Here’s what [the migration test](proofs/migrate.py) printed on PostgreSQL 19 and one Virtax worker, in [this public run](https://github.com/Timidan/pgfork/actions/runs/52465541382).

```text
committed on proof-migrate
worker-0 renamed old_total to total_cents, worker-0 still streaming at row 3693 of 20000
PASS migrate 20000 byte-exact rows, next INSERT on original pid 99, DDL 1.492 s, 101 writes during DDL, max write gap 0.087 s, max report gap 0.715 s
```

## What’s new

All the pgfork code in this repository was written during the Virtax Holiday Hackathon, starting on 22 December 2026. It runs the official PostgreSQL 16–19 images on stock Virtax 0.1.26.

pgfork moves **one statement in the middle of execution**. A Virtax snapshot includes the executor, its temporary files, the database snapshot it’s reading and even the bytes queued in its socket. pgfork uses that state to continue the report without rerunning the SQL. The client and its driver stay as they are.

The same binary makes warm database branches, hibernates them with open connections and restores earlier versions from disk history.

## Run the rename

Use an x86-64 Linux server with KVM, kernel 6.17 or newer, Rust 1.100, a C compiler with static linking support (`build-essential` on Ubuntu) and Python 3. One worker is enough. Leave room for both a database VM and a temporary copy, 1 GiB each by default, in addition to Virtax and the host.

1. Follow the [one-server Virtax setup](https://docs.virtax.dev/setup/install/one-server). Set `version = "0.1.26"` under `[release]` in `cluster.toml` before installation.
2. On the worker, set `VIRTAX_API` and `VIRTAX_API_KEY` as in the setup guide. The installer writes the key to `.virtax-state/api-key` next to `cluster.toml`. Keep it private. Run one pgfork daemon per cluster where it can reach the VMs’ private PostgreSQL ports.
3. Build and start the daemon.

```bash
git clone https://github.com/Timidan/pgfork
cd pgfork
cargo install --locked --path .
export PATH="$HOME/.cargo/bin:$PATH"
pgfork serve
```

Use an isolated test cluster with no existing `proof-*` branches. Open a second terminal in the checkout as the same user.

```bash
export PATH="$HOME/.cargo/bin:$PATH"
python3 proofs/migrate.py --postgres 19 --rename-only --long-report
```

The script creates and removes a test branch, downloading the PostgreSQL image on the first run. It starts an ordered `COPY`, updates the table from another connection and calls `pgfork migrate` after the first 1,024 rows. It checks four things.

- A separate connection can read the new column and gets SQLSTATE `42703` for the old one while the copy is still streaming.
- The source backend is idle, the copy has one active report and the writer makes progress during the command.
- All 20,000 rows and the end of the stream match the expected bytes.
- The same client inserts `42` using the new name. Its backend PID matches the one before the move, and a second connection reads the row on the source.

On PostgreSQL 19, [a second proof](proofs/changes.py) tests `DROP COLUMN`, `ADD COLUMN`, `ALTER COLUMN … TYPE bigint` and `SET NOT NULL` during a running export.

The default export runs for about 10 seconds. `--long-report` spreads the same rows over 30 seconds so there’s time to transfer a snapshot. If the export finishes on the source first, the rename can still commit, but the proof fails because it requires an active copy. Omit `--rename-only` to compare waiting, cancelling and rerunning, moving by hand, and migrating automatically.

On a two-worker cluster, `--worker` places the original and `--target` checks the destination pgfork chose. Use two distinct names from `vx node list`. The proof checks the active copy on the second worker, then checks the source VM and worker again after the client’s next insert. To repeat the four-way comparison on PostgreSQL 19 and the rename on the other three versions, run the following.

```bash
python3 proofs/migrate.py --postgres 19 --long-report \
  --worker worker-1 --target worker-2 || exit 1
for version in 16 17 18; do
  python3 proofs/migrate.py --postgres "$version" --rename-only --long-report \
    --worker worker-1 --target worker-2 || exit 1
done
```

To cache a base image before a two-worker run, use `vx disk from-image docker.io/library/postgres:19 --name pg19-cache`. Find that disk’s ID in `vx disk list`, then run `vx disk wait ID` and `vx disk pin ID`. Wait for both worker names under `pinned.on` in `vx disk list --json`. Use the matching image tag for each major version. The cache uses local storage on each worker. Remove the test cache with `vx disk remove ID` when finished.

## Measurements

The writer waits 10 ms between updates, and the export deliberately pauses after every 100 rows. The write gap is the longest interval between two acknowledged updates. These timings measure lock contention during a rename.

### Four ways to rename the column

PostgreSQL 19 on one worker with a 10-second export, each method once, in [one public run](https://github.com/Timidan/pgfork/actions/runs/52465541382) on GitHub’s 4-core runner.

| Method | Time to rename | Longest write gap | Kept the original export |
|---|---:|---:|---|
| Wait for the export | 9.481 s | 9.488 s | Yes |
| Cancel and rerun | 0.002 s | 0.013 s | No, discarded 1,199 rows |
| Queue the rename, then run `pgfork move` | 2.013 s | 2.045 s | Yes |
| `pgfork migrate` | 1.492 s | 0.087 s | Yes |

`pgfork migrate` leaves the lock queue open for writes while it prepares the copy. The writer completed 101 updates during the command. Across nine public runs on GitHub’s runners, the longest write gap with `pgfork migrate` on PostgreSQL 19 was between 0.074 s and 0.243 s.

### PostgreSQL 16–19

The same run repeated `pgfork migrate` on each version. All 20,000 rows matched every time, and the next insert always ran on the original backend.

| PostgreSQL | Rows already read when the rename was verified | Time to rename | Updates during command | Longest write gap |
|---|---:|---:|---:|---:|
| 16.16 | 4,717 | 2.064 s | 160 | 0.158 s |
| 17.12 | 4,717 | 2.185 s | 170 | 0.162 s |
| 18.7 | 4,717 | 2.338 s | 181 | 0.187 s |
| 19.0 | 3,693 | 1.492 s | 101 | 0.087 s |

### Across two workers

On two Boxd machines with 16 vCPUs and 32 GiB of memory each, a 30-second export started on worker 1 and finished on worker 2. The export already pauses for 0.9 s between batches when nothing moves. These timings are from [the December 29 build](https://github.com/Timidan/pgfork/tree/b4789f6) on Virtax 0.1.25, one run per method. They measure the rename’s effect on a writer updating every 10 ms. The separate [saturated write test](proofs/cross_worker.py) measures throughput and p99 under a CPU-intensive report.

On PostgreSQL 19 the client had received 2,669 of 20,000 rows when another connection verified the new column. The original backend was idle. Worker 2 was still streaming the old column.

| Method | Time to rename | Longest write gap | Original export |
|---|---:|---:|---|
| Wait | 28.423 s | 28.426 s | Finished on worker 1 |
| Cancel and rerun | 0.005 s | 0.014 s | Discarded 1,199 rows |
| Queue the rename, then run `pgfork move` | 3.484 s | 3.520 s | Finished on worker 2 |
| `pgfork migrate` | 2.957 s | 0.055 s | Finished on worker 2 |

Here’s the `migrate` result on each version. All 20,000 rows matched on each run, and the next insert used the original PostgreSQL backend.

| PostgreSQL | Time to rename | Updates during command | Longest write gap | Longest pause for the export |
|---|---:|---:|---:|---:|
| 16.16 | 7.052 s | 572 | 0.074 s | 0.979 s |
| 17.12 | 11.423 s | 948 | 0.102 s | 0.956 s |
| 18.7 | 5.286 s | 427 | 0.078 s | 0.956 s |
| 19.0 | 2.957 s | 223 | 0.055 s | 0.940 s |

<details>
<summary>Two-worker test output for PostgreSQL 19, 16, 17 and 18</summary>

```text
PostgreSQL 19.0 (Debian 19.0-2.pgdg13+1) on worker-1
PASS wait 20000 byte-exact rows, next INSERT on original pid 76, DDL 28.423 s, 0 writes during DDL, max write gap 28.426 s, max report gap 0.901 s
cancel discarded 1199 rows, rerunning on total_cents
PASS cancel 20000 byte-exact rows, next INSERT on original pid 81, DDL 0.005 s, 1 writes during DDL, max write gap 0.014 s, max report gap 0.902 s
moved   pid 86       running     2 s  -> worker-2, its client waited 0.1 s
proof-migrate snapshot pauses were not measured
worker-1 renamed old_total to total_cents, worker-2 still streaming at row 3181 of 20000
PASS move 20000 byte-exact rows, next INSERT on original pid 86, DDL 3.484 s, 1 writes during DDL, max write gap 3.520 s, max report gap 0.947 s
moved   pid 100      running     2 s  -> worker-2, its client waited 0.1 s
proof-migrate snapshot pauses were not measured
committed on proof-migrate
worker-1 renamed old_total to total_cents, worker-2 still streaming at row 2669 of 20000
PASS migrate 20000 byte-exact rows, next INSERT on original pid 100, DDL 2.957 s, 223 writes during DDL, max write gap 0.055 s, max report gap 0.940 s

PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1) on worker-1
moved   pid 67       running     2 s  -> worker-2, its client waited 0.1 s
proof-migrate snapshot pauses were not measured
committed on proof-migrate
worker-1 renamed old_total to total_cents, worker-2 still streaming at row 5229 of 20000
PASS migrate 20000 byte-exact rows, next INSERT on original pid 67, DDL 7.052 s, 572 writes during DDL, max write gap 0.074 s, max report gap 0.979 s

PostgreSQL 17.12 (Debian 17.12-1.pgdg13+1) on worker-1
moved   pid 67       running     2 s  -> worker-2, its client waited 0.1 s
proof-migrate snapshot pauses were not measured
committed on proof-migrate
worker-1 renamed old_total to total_cents, worker-2 still streaming at row 8158 of 20000
PASS migrate 20000 byte-exact rows, next INSERT on original pid 67, DDL 11.423 s, 948 writes during DDL, max write gap 0.102 s, max report gap 0.956 s

PostgreSQL 18.7 (Debian 18.7-1.pgdg13+5) on worker-1
moved   pid 78       running     2 s  -> worker-2, its client waited 0.1 s
proof-migrate snapshot pauses were not measured
committed on proof-migrate
worker-1 renamed old_total to total_cents, worker-2 still streaming at row 4205 of 20000
PASS migrate 20000 byte-exact rows, next INSERT on original pid 78, DDL 5.286 s, 427 writes during DDL, max write gap 0.078 s, max report gap 0.956 s
```

</details>

## How a move works

1. [`migrate`](src/guard.rs) tries one `ALTER TABLE` in the `postgres` database. If the initial 50 ms lock wait expires, it rolls back that attempt, freeing the queue. For supported changes such as a column rename, it checks the table’s lock holders and matches each PID to a PostgreSQL virtual transaction ID. A different transaction on the same PID stays put.
2. [pgfork](src/moving.rs) starts a small [helper](far-end.c) inside the VM. The helper uses its own queries to locate the active query text and execution state in this PostgreSQL build. Virtax takes a first snapshot while the report keeps streaming. On a multi-worker cluster pgfork chooses another eligible worker with enough free memory and fetches the snapshot there before anything else happens. On a single worker both VMs run side by side.
3. A second snapshot captures the changes since the first. A new VM starts from it on a private network with egress disabled. Its helper reconstructs the peer of the copied PostgreSQL socket, and pgfork checks the request and response byte positions.
   - On one worker the [proxy](src/proxy.rs) holds the report’s output from just before this snapshot until the switch.
   - Across workers the client keeps receiving rows from the original. The copy runs ahead in its own VM, and pgfork compares its answer byte for byte with everything the original has sent since the snapshot. Only the last stretch is held. A `pg_dump` is held as on one worker.
4. Once the copy is ready, pgfork asks the original backend to cancel the report. The proxy waits for that run to end. It forwards any bytes still due from before the snapshot, skips what the client already has and continues from the first missing byte. The rename can now acquire its lock and commit while the export continues.
5. Before confirming success, pgfork checks that the copy’s transaction ID counter has not advanced and the report holds no locks. The next statement uses the original connection to PostgreSQL. pgfork deletes the temporary VM once its last report finishes.

### Which reports can move?

- The [protocol parser](src/wire.rs) tracks requests and responses. One eligible `SELECT` or `COPY … TO STDOUT` outside an explicit transaction can move. A serial `pg_dump` is a special case. Its whole read-only session finishes in the copy.
- Writers, sessions waiting for locks, parallel dumps with a shared snapshot and databases with foreign tables stay on the source. pgfork also screens for functions that may write or depend on the live server. It relies on accurate function volatility declarations. `pgfork move` reports why it declined a session.

### If a connection breaks

If the copy takes too long, the report stays on the source. On one worker that limit is 15 seconds after holding output. Across workers the copy has 15 seconds to start while the client keeps receiving rows. A report that moves alone gets another 15 to catch up. Once the output is held, the limit is 3 seconds. A very fast export is paused earlier, for at most 3 seconds, because pgfork keeps at most 64 MiB of rows for the comparison. Across workers, if the two answers differ in a single byte, nothing moves. That can happen to a parallel query without `ORDER BY`, whose rows may arrive in another order. If a report finishes during staging, `migrate` checks the original transaction again. A finished reader can leave the lock queue while another reader moves.

When the proxy can reach a local copy directly, the report can outlive a lost Virtax control connection. If the [copy itself dies](proofs/cut.py) or the report stream breaks after cancellation, the client loses its connection. pgfork never silently reruns the query.

## Choose when to move

```bash
pgfork create main --postgres 19
pgfork list --json
```

`create` prints a connection URL with a random password. Connect your SQL client to that URL. Branches listen on loopback, starting at port 5432. Use the commands below to control the branch.

| Command | Effect |
|---|---|
| `pgfork move main` | Move eligible reports running for at least five seconds. Supply backend PIDs to select specific sessions. |
| `pgfork migrate main 'ALTER TABLE orders RENAME COLUMN old_total TO total_cents'` | Run the change on an existing table, moving eligible blockers as needed. The default retry deadline is 60 seconds. |
| `pgfork watch main` | Watch in the foreground for lock waits of at least one second or an old snapshot holding back vacuum. |
| `pgfork list` | Show branches, sessions, temporary report copies and remaining pool capacity. |

`migrate` and `watch` can move several reports together. While a report copy is still running on a branch, neither command starts another copy for that branch.

By default, `watch` considers vacuum relief when a table has at least 10,000 estimated dead tuples and the oldest snapshot belongs to a transaction at least 30 seconds old. In the [vacuum test](proofs/vacuum.py) with lower thresholds, PostgreSQL 19 reclaimed all 5,000 deleted rows while the moved report still saw 5,000. Its next query saw zero on the same backend.

### Merge a branch’s schema changes

```bash
pgfork fork main pr-1
pgfork migrate pr-1 'ALTER TABLE orders RENAME COLUMN old_total TO total_cents'
pgfork migrate pr-1 'ALTER TABLE orders ADD COLUMN currency text'
pgfork merge pr-1
```

`pr-1` is a separate database with the parent’s data to test against. `fork` prints its URL without a password. Connect with the parent’s. [`merge`](src/merge.rs) sends only its schema changes back. Rows stay on their own branches.

- pgfork first tries the recorded statements on a fresh fork of the parent. If one fails there, the parent stays unchanged.
- It then deletes that fork and runs each statement on the parent through `migrate`, so eligible reports finish on a copy.
- On a branch, `migrate` first runs the statement on an isolated copy to predict the resulting schema. Allow room for one extra VM during this check. A statement that leaves the schema unchanged, including a rewrite of row values alone, adds nothing to the merge history. A schema-changing statement replays in full, so run conditional changes separately.
- Use `migrate` for every schema change on a branch. If the live schema differs from the prediction after commit, the change stays on the branch and pgfork refuses to record or merge it. Inspect the branch before retrying.
- Each statement commits separately. If one times out, run `merge` again to try and apply the remaining ones. If the outcome of a statement is unknown, for example after a crash, pgfork refuses to run it again.
- The history is stored in the VM’s labels, up to 14,000 bytes of SQL and metadata. Keep secrets out of the SQL.

The [merge test](proofs/merge.py) renames a column and adds another on a branch, then merges both while a client exports the old column from the parent. It runs its own daemon, so stop `pgfork serve` first.

### TLS

`pgfork serve --tls-cert chain.pem --tls-key key.pem` requires TLS 1.3 for client logins. Use a certificate covering the address in the generated URL and set `PGSSLROOTCERT` to the issuing CA. TLS ends at pgfork, so keep its plaintext connection to PostgreSQL on a trusted private network. With the listener flags omitted, native PostgreSQL TLS sessions pass through and stay on their original backend.

### Warm branches, sleep and history

```bash
pgfork fork main pr-1 pr-2
pgfork sleep pr-1
pgfork wake pr-1
pgfork history main 1m
```

- `fork` starts both branches from one memory and disk snapshot. Each has its own writable disk, its parent’s warm cache, roles and passwords. [Cleanup](src/cleanup.rs) ends copied sessions and disables replication and WAL archiving before opening the port.
- After five minutes of inactivity a branch can hibernate with sessions open. The proxy holds both ends of each connection. The next query wakes the VM with temp tables, prepared statements and open transactions intact. Restarting the daemon ends client connections.
- `history` retains the last 60 disk copies. Once a copy is at least two minutes old, `pgfork fork main before --at 2m` starts a branch from it. PostgreSQL replays WAL on startup, so a historical branch starts cold.
- Use `pgfork delete` with the names of branches you want to remove. Deleting a branch also removes its disk and history.

## More checks

The [GitHub Actions workflow](.github/workflows/prove.yml) is configured for pushes to `main` and manual runs. It sets up one Virtax worker on a fresh Ubuntu runner, then checks PostgreSQL 16–19 migrations, merges, report moves, TLS 1.3, vacuum, sleep and fork cleanup. A normal run requests 30 randomized report moves. To run the release checks, select **Run workflow** and enable **stress**. That runs ten independent batches of 100 reports and kills the test daemon 20 times during moves. The two-worker check runs separately.

Run the [proofs](proofs/) one at a time on a disposable cluster. Use the default plaintext listener for the commands below. The full set needs Python 3, `psql` 18 or newer for the pipeline cases, `pgbench`, `vx` and the same Virtax environment as the daemon.

```bash
python3 proofs/vacuum.py --long-report
python3 proofs/move.py 30
python3 proofs/once.py
python3 proofs/cut.py copy_killed
python3 proofs/stay.py 100
python3 proofs/sessions.py
python3 proofs/detach.py
```

[`move.py`](proofs/move.py) counts reports moved at random points across six workloads, including a slow reader, a parallel query and a dump. [`once.py`](proofs/once.py) checks cancellation races and hidden writes.

[`cut.py copy_killed`](proofs/cut.py) stops a disposable report VM and verifies that all three clients learn of the failure and the source still accepts writes. [`stay.py`](proofs/stay.py) checks which sessions must stay on the source and why. For a cross-worker run, `stay.py 100 --long-report` gives the eligible reports 30 seconds and keeps the timing checks on the other sessions unchanged.

To check the TLS listener separately, set `PGFORK_TLS_URL` to a test branch’s URL and `PGSSLROOTCERT` to its CA, then run `python3 proofs/tls_move.py --branch main` for a branch named `main`. Add `--long-report` for a 30-second report across workers.

[Apache-2.0](LICENSE)
