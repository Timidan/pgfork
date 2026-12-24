# pgfork

Instant branches of a running Postgres, memory included. One Rust binary on top of [Virtax](https://github.com/boxd-sh/virtax) microVMs.

```console
$ pgfork fork main pr-1 pr-2 pr-3
postgres://postgres@127.0.0.1:5433/postgres
  pr-1: ready after 0.95 s (snapshot 0.12 s)
postgres://postgres@127.0.0.1:5434/postgres
  pr-2: ready after 1.00 s (snapshot 0.12 s)
postgres://postgres@127.0.0.1:5435/postgres
  pr-3: ready after 1.04 s (snapshot 0.12 s)

$ pgfork list
NAME                 PARENT                PORT  STATE    SESSIONS LAYERS HISTORY   AGE
main                 -                     5432  awake           1      3       -    6m
pr-1                 main                  5433  awake           1      3       -    6m
pr-2                 main                  5434  asleep          1      -       -    6m
pr-3                 main                  5435  asleep          0      -       -    6m
Storage pool: 27.4 GiB of room left
```

This is a database's second fork, and the list six minutes later. `pr-2` is asleep, and its client is still connected.

- **Branches start warm.** A branch is a copy of the whole VM. Postgres is already running in it, with its parent's cache in memory. One snapshot serves any number of branches, so they all start from the same instant.
- **Idle branches sleep while their clients stay connected.** After five minutes of silence a branch gives its memory back. The next query on an open session wakes it, and its temp tables, prepared statements and open transaction are still there.
- **Branches can start in the past.** With history on, `pgfork fork main before --at 2m` gives you the database from before somebody's `DROP TABLE`.

[Video, 2:44](https://youtu.be/Et6bYZYbgsY)

## What is new

Everything in this repository was made during the hackathon. The first line of code is from 22 December 2026.

Branching Postgres isn't new, and neither is putting it to sleep. This is, as far as I could find: **sessions that outlive the sleep**. [Neon](https://neon.com/docs/introduction/compute-lifecycle) closes inactive connections when it suspends a database, and temp tables and prepared statements go with them. [Aurora Serverless v2](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-serverless-v2-auto-pause.html) and [PandaStack](https://docs.pandastack.ai/docs/sandboxes/scale-to-zero/) stay awake for as long as one client is connected. A pgfork branch sleeps under open sessions, even in the middle of a transaction.

## Run it

You need an x86-64 Linux server with [Virtax](https://docs.virtax.dev/setup/one-server) 0.1.17 on it (set `version` under `[release]` in `cluster.toml`), Rust 1.100 or newer, and a C compiler. pgfork runs on that server, because it reads the worker's record of memory layers and connects to the VMs directly. 8 GB of memory is enough to try it: Virtax and the system take about half of that.

`virtax-install` leaves the API key next to `cluster.toml`, on the computer you ran it on. Copy it to the server:

```bash
scp .virtax-state/api-key ubuntu@203.0.113.10:virtax-api-key
```

Then, on the server:

```bash
git clone https://github.com/Timidan/pgfork && cd pgfork
cargo install --path .

export VIRTAX_API=203.0.113.10                    # `at` in cluster.toml
export VIRTAX_API_KEY="$(cat ~/virtax-api-key)"
pgfork serve
```

In another terminal on the server:

```bash
pgfork create main                     # prints a connection string with a random password
pgfork fork main pr-1 pr-2             # two branches from one snapshot
pgfork list

pgfork sleep pr-1                      # or leave it alone for five minutes
pgfork wake pr-1                       # or send it a query

pgfork history main 1m                 # copy the disk every minute while clients use it
pgfork fork main before --at 2m        # a branch from at least two minutes ago

pgfork delete pr-1 pr-2 before main    # VMs, disks, networks, history and the password
```

`pgfork help create` lists the sizes and the idle time you can set.

- The first `create` also downloads the Postgres image. Virtax keeps the image for as long as a branch uses it.
- Branches listen on `127.0.0.1`, from port 5432 up. The stock Postgres image has no TLS certificate, so reach them from another computer through an SSH tunnel.
- A branch has its parent's data, roles and passwords.
- A branch can't open connections to the internet, to the server or to other branches. `vx machine egress` changes that for one VM.
- The one-server install makes a 64 GiB storage pool and keeps half of it in reserve. For more than a few GB of data, set a larger `size` in `cluster.toml` before you install Virtax.
- Restarting `pgfork serve` ends client sessions. The databases keep running. After a reboot of the server, Virtax starts them again, and `pgfork serve` opens the same ports.

## How it works

```
psql ──> pgfork, one port per branch ──> Postgres in the branch's own VM
           │
           └──> Virtax: snapshot, copy, start, exec, hibernate, wake
```

`pgfork serve` is the daemon, and the other commands talk to it over a Unix socket. It has no database of its own: names, parents and ports are labels on the VMs. The VMs run the stock `postgres:19` image with nothing added.

### Forking a running database

A branch needs its parent's memory and disk from the same instant, and then it has to stop being its parent.

1. pgfork pauses the parent, asks Virtax for a snapshot, and lets the parent run on as soon as its memory and disk are frozen. While it is paused it changes neither, so both are from the same instant, whichever is frozen first.
2. It waits until the snapshot is in the storage pool. Only what changed since the last one has to be written, so the first fork of a database takes a few seconds longer than the next ones.
3. For each branch it copies the snapshot's disk, makes a private network and starts a VM from the snapshot. All of it is copy-on-write.
4. The new VM carries on with whatever its parent was doing: client sessions, replication, WAL archiving. So it starts with no way out of its network and with its port closed. pgfork ends the copied sessions, disables the subscriptions, drops the replication slots, clears the standby and archive settings, and checks the result. For a database without replication that takes one `psql` call inside the VM, through Virtax's `exec`. Then the port opens.
5. It deletes the snapshot. Once the branches are gone too, Virtax can merge the parent's memory layers again.

Virtax answers before it has taken the snapshot. pgfork sees that it is taken in the worker's record of the parent's memory: the layer that the VM writes to gets a new name when both are frozen. If pgfork is killed while a parent is paused, the next `pgfork serve` first lets it run on.

### Going back in time

With history on, pgfork copies the branch's disk while Postgres runs, and keeps the last 60 copies. The VM doesn't stop for that. A copy holds what was on the disk at one instant, as after a power cut, and Postgres knows how to recover from that. `fork --at` starts a VM from the copy, waits until Postgres has replayed its log, and runs the same clean-up as any fork. The replay is most of the wait, and it begins at the last checkpoint that was complete: 8 to 14 seconds in the test below, 89 when 750 MB had been loaded six minutes before the copy.

A branch from the past starts with a cold cache. Snapshots would keep it warm, but each one adds a memory layer that stays for as long as the snapshot does, and Virtax allows 64.

### Sleeping under open sessions

pgfork passes bytes through without reading them, so TLS, passwords and cancel requests need no code. When no byte has moved for five minutes and Postgres says that no query is running, it hibernates the VM and keeps both halves of every connection open.

While a VM sleeps, the server has no route to it, and anything sent there would be lost. So pgfork sends nothing at all. A client's next bytes stay in the socket until the VM is awake. A client that says goodbye and closes in the meantime doesn't wake it: its connection to Postgres is closed after the next wake. Many clients that send at once share one wake, and if the server has no memory for the VM at that moment, they wait up to a minute for some to come free.

### Layers and the storage pool

Every snapshot and every sleep adds a memory layer to a VM, with the pages that changed since the last one. Virtax merges them when there are more than eight and no other VM uses them. It allows 64. It reports neither of these limits as an error:

- **At 64 layers**, a snapshot stays unfinished and is retried. A sleep never finishes, and the VM can't be woken either. Only a stop ends that.
- **When the pool is down to its reserve**, disk writes wait, and Postgres hangs in the middle of a commit.

pgfork reads both numbers before every fork, sleep and copy, and refuses with the reason while there is still room to spare. `pgfork list` shows them.

Until they are merged, a VM's layers stay in the server's memory. A 1 GiB parent with `pgbench` at full speed took about 330 MB more for each fork, and gave most of it back at the next merge. Leave room for that on a server where busy databases are forked often.

A disk has layers too, and Virtax keeps each one for as long as any disk uses it. Every sleep, snapshot and copy starts a new one, which takes about 128 MiB of the pool even if little is written to it. That is why a branch sleeps after five minutes and not after one, and why history is off until you turn it on.

## Measured

On 23 December 2026, with Virtax 0.1.17, in a virtual machine on a home server that runs other guests too. It has 4 cores of an Intel i5-8500 and 8 GB of memory, and Virtax's VMs run nested in it. The parent was a 1 GiB VM with an 821 MB database.

| | Median | Worst | Runs |
|---|---|---|---|
| From `pgfork fork` to the branch's first answer | 0.95 s | 7.02 s | 24 |
| The same, with `pgbench` at full speed on the parent | 3.46 s | 8.40 s | 24 |
| The parent's longest pause during a fork | 0.10 s | 1.02 s | 24 |
| The same, with `pgbench` at full speed | 0.34 s | 1.81 s | 24 |
| Ten branches of one snapshot, until all have answered | 5.73 s | 6.04 s | 3 |

- In all 48 branches, a query found all 8,384 blocks of a 65 MB table in memory and read none from disk.
- Ten branches of 1 GiB each took about 0.5 GB of the server's memory together.
- 40 branches of a parent under constant writes had every row that was acknowledged before the fork, with no gap. After a forced restart, their disks held the same rows.
- A branch slept for an hour with two sessions and a transaction open. The next answer took 0.36 s.
- A branch from 30 seconds before a `DROP TABLE` still had the table. In three runs it was ready after 8.21, 8.47 and 14.15 s.
- The daemon was killed 12 times in the middle of a fork or a sleep. No row was lost, and nothing was left behind on the server.

The scripts in [`proofs/`](proofs) made these numbers. They need Python 3, `pgbench` and `vx` on the server, and the same two variables as `pgfork serve`. They make and delete their own databases, all named `proof-…`. Keep a database of your own while they run, or Virtax downloads the Postgres image again for each of them.

```bash
export PGFORK=~/.cargo/bin/pgfork
proofs/fork.py       # how long a fork takes and what it costs the parent
proofs/exact.py      # memory and disk from the same instant, 20 forks under load
proofs/detach.py     # a fork of a database with replication and WAL archiving is free of both
proofs/sessions.py   # what survives a sleep of a minute; with 3600, of an hour
proofs/history.py    # a dropped table, back from 30 seconds earlier
proofs/crash.py      # the daemon is killed in the middle of its work; stop `pgfork serve` first
```

## The code

| File | What it does |
|---|---|
| [`src/daemon.rs`](src/daemon.rs) | Start-up recovery, and the commands |
| [`src/branch.rs`](src/branch.rs) | One branch: snapshots, sleep, wake, history, and the locks around them |
| [`src/proxy.rs`](src/proxy.rs) | One port per branch |
| [`src/cleanup.rs`](src/cleanup.rs) | What a fork must forget |
| [`src/vm.rs`](src/vm.rs) | Every call to Virtax, with a time limit and a checked result |
| [`proofs/`](proofs) | The tests behind the numbers above, against a real server |

Apache-2.0.
