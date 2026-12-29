#!/usr/bin/env python3
"""Merge on PostgreSQL 19. Stop pgfork serve first, this proof starts and restarts its own daemon."""

import subprocess, threading, time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager

from migrate import DDL, ROWS, stream, write
from pg import PGFORK, Pg, begin, branches, end, pgfork, urls

MAIN, PR = "proof-main", "proof-pr-1"
ADD = "ALTER TABLE orders ADD COLUMN currency text DEFAULT 'USD'"


def check(ok, why):
    if not ok:
        raise SystemExit(f"FAIL {why}")


@contextmanager
def serve():
    daemon = subprocess.Popen([PGFORK, "serve"], stdout=subprocess.DEVNULL)
    try:
        for _ in range(200):
            check(daemon.poll() is None, "could not start the test daemon")
            try:
                branches()
                break
            except RuntimeError:
                time.sleep(0.1)
        else:
            raise SystemExit("FAIL daemon did not start")
        yield
    finally:
        daemon.terminate()
        daemon.wait()


def fork(url):
    print(f"$ pgfork fork {MAIN} {PR}")
    pgfork("fork", MAIN, PR)
    rows = branches()
    return Pg(url.replace(f":{rows[MAIN]['port']}/", f":{rows[PR]['port']}/"))


def change(ddl):
    print(f'$ pgfork migrate {PR} "{ddl}"')
    pgfork("migrate", PR, ddl)


def refuse(*words):
    try:
        pgfork(*words)
    except RuntimeError as error:
        return str(error).split("\n", 1)[-1]
    raise SystemExit(f"FAIL expected {words[0]} to refuse")


def export(url):
    live, client, writer = Pg(url), Pg(url), Pg(url)
    pid = client.value("SELECT pg_backend_pid()")
    times, started, stop = [], threading.Event(), threading.Event()
    live.query("ALTER TABLE orders ADD COLUMN source_only int DEFAULT 9")
    print(f"COPY id, old_total from {MAIN} on PID {pid}")

    def merging():
        return pgfork("merge", PR), time.monotonic()

    def progress(future):
        while not future.done():
            ticks = live.value("SELECT ticks FROM orders WHERE id=0")
            print(f"COPY {len(times):,} / {ROWS:,} rows verified, UPDATE {ticks} commits")
            time.sleep(0.25)
        return future.result()

    with ThreadPoolExecutor(3) as pool:
        writes = pool.submit(write, writer, stop)
        report = pool.submit(stream, client, "old_total", times, started)
        try:
            check(started.wait(12), "COPY did not stream")
            print(f"$ pgfork merge {PR}")
            began = time.monotonic()
            answer, committed = progress(pool.submit(merging))
            print(answer.strip())
            check(live.query("SELECT total_cents, currency, source_only FROM orders WHERE id=1") == [["17", "USD", "9"]],
                  "wrong schema or main's own change was lost")
            try:
                live.query("SELECT old_total FROM orders LIMIT 0")
            except RuntimeError as error:
                check(str(error).startswith("42703 "), str(error))
            else:
                raise SystemExit("FAIL old_total still exists")
            check(live.value("SELECT count(*) FROM orders WHERE id=-1") == "0", "branch row copied to main")
            check(live.value(f"SELECT state FROM pg_stat_activity WHERE pid={pid}") == "idle", "original still busy")
            rows = branches()
            copies = [b for b in rows.values() if b.get("parent") == MAIN and b["state"] == "copy"]
            check(len(copies) == 1 and copies[0]["sessions"] == 1 and copies[0]["machine"] != rows[MAIN]["machine"]
                  and len(times) < ROWS, "no active report copy")
            print(f"Main has total_cents = 17, currency = USD. Copy still active at row {len(times):,}.")
            check(progress(report) == ROWS, "COPY ended early")
            check(client.query("SELECT pg_backend_pid(), total_cents, currency FROM orders WHERE id=1") ==
                  [[pid, "17", "USD"]], "next query did not see both changes on original backend")
        finally:
            stop.set()
        acks = writes.result()
    during = sum(began < t < committed for t in acks)
    check(during and acks[-1] > committed and live.value("SELECT ticks FROM orders WHERE id=0") == str(len(acks)),
          "writer stalled or lost updates")
    print(f"PASS merge after restart, {ROWS} byte-exact rows, next query on PID {pid}, branch row absent")
    print(f"PASS {during} writes during merge, all {len(acks)} updates present")


def refusals(url):
    live = Pg(url)
    check(live.value("SELECT count(*) FROM pg_attribute WHERE attrelid='shipments'::regclass AND attname='zone'") == "0",
          "a no-op on the branch changed a table created only on main")
    print("PASS conditional no-op skipped across restart and merge")
    live.query("CREATE TABLE items (n int); INSERT INTO items VALUES (7), (11)")
    rename = "ALTER TABLE items RENAME COLUMN n TO price"
    pgfork("delete", PR)
    fork(url)
    change("ALTER TABLE items ADD COLUMN note text")
    change(rename)
    live.query("ALTER TABLE items RENAME COLUMN n TO amount")
    contents = "SELECT row_to_json(i) FROM items i ORDER BY amount"
    before = live.query(contents)
    error = refuse("merge", PR)
    check("rehearsal failed on statement 2" in error and rename in error and 'column "n"' in error
          and "does not exist" in error and live.query(contents) == before, error)
    print("PASS conflict on statement 2, main schema and rows unchanged")
    pgfork("delete", PR)
    branch = fork(url)
    change("ALTER TABLE items ADD COLUMN note text")
    # Hold up the real ALTER after its schema check. Commit unrelated DDL
    # just as we release it. The isolated rehearsal can't see that change.
    branch.query("BEGIN; LOCK TABLE items IN ROW EXCLUSIVE MODE")
    with ThreadPoolExecutor(1) as pool:
        changing = pool.submit(refuse, "migrate", PR, "ALTER TABLE items ADD COLUMN tax int", "--lock-timeout", "10s")
        deadline = time.monotonic() + 90
        while branch.value("SELECT count(*) FROM pg_locks WHERE relation='items'::regclass AND NOT granted") == "0":
            if changing.done():
                raise SystemExit(f"FAIL migration ended before the branch lock: {changing.result()}")
            check(time.monotonic() < deadline, "migration did not wait for the branch lock")
            time.sleep(0.05)
        branch.query("ALTER TABLE orders ADD COLUMN external_change int; COMMIT")
        check("committed but the schema changed outside pgfork" in changing.result(), "concurrent DDL absorbed")
    check(branch.query("SELECT tax FROM items") == [[None], [None]], "tracked ALTER did not commit")
    for words in [("migrate", PR, "ALTER TABLE items ADD COLUMN fee int"), ("merge", PR)]:
        check("changed outside pgfork" in refuse(*words), "untracked change not detected")
    check(live.query(contents) == before, "untracked change reached main")
    print("PASS untracked schema refused at migrate and merge, main unchanged")


def partial(url):
    pgfork("delete", PR)
    fork(url)
    change("ALTER TABLE items ADD COLUMN note text")
    change("ALTER TABLE orders ADD COLUMN fee int")
    blocker, live = Pg(url, timeout=120), Pg(url)
    blocker.query("BEGIN")
    blocker._send(b"Q", b"COPY orders FROM STDIN\0")
    check(blocker.message()[0] == b"G", "COPY FROM did not take its write lock")
    began = time.monotonic()
    with ThreadPoolExecutor(1) as pool:
        merging = pool.submit(refuse, "merge", PR)
        while live.value("SELECT count(*) FROM pg_attribute WHERE attrelid='items'::regclass AND attname='note'") == "0":
            check(not merging.done(), "merge stopped before statement 1")
            time.sleep(0.1)
        check("schema change is in progress" in refuse("fork", MAIN, "proof-half"), "fork saw a partial merge")
        error = merging.result()
    elapsed = time.monotonic() - began
    check(elapsed >= 60 and "first 1 of 2 applied, 1 not applied" in error and "Statement 2" in error
          and ("timed out" in error or "timeout" in error), error)
    check(live.query("SELECT note FROM items") == [[None], [None]] and
          live.value("SELECT count(*) FROM pg_attribute WHERE attrelid='orders'::regclass AND attname='fee'") == "0",
          "wrong partial result on main")
    blocker._send(b"c", b"")
    blocker._ready()
    blocker.query("ROLLBACK")
    answer = pgfork("merge", PR)
    check("statement 2/2" in answer and "statement 1/2" not in answer and
          live.value("SELECT count(fee) FROM orders") == "0", "did not resume at statement 2")
    check("already merged" in refuse("merge", PR), "repeated merge was not refused")
    print(f"PASS partial merge timed out after {elapsed:.1f} s, resumed at statement 2 exactly once")
    print("PASS fork refused between merge statements")


if __name__ == "__main__":
    check(subprocess.run([PGFORK, "list"], capture_output=True).returncode, "stop pgfork serve first")
    with serve():
        begin()
        try:
            url = urls(pgfork("create", MAIN, "--postgres", 19, "--idle", 0))[0]
            main = Pg(url)
            version = main.value("SHOW server_version")
            check(version.startswith("19."), f"unexpected PostgreSQL {version}")
            print(f"PostgreSQL {version} on {branches()[MAIN]['worker']}")
            main.query(f"""CREATE TABLE orders (id int PRIMARY KEY, old_total int, ticks int DEFAULT 0);
                           INSERT INTO orders SELECT i, i * 17 FROM generate_series(0, {ROWS}) i""")
            branch = fork(url)
            change(DDL)
            change(ADD)
            change("ALTER TABLE IF EXISTS shipments ADD COLUMN zone text")
            main.query("CREATE TABLE shipments (id int)")
            check(branch.value("INSERT INTO orders(id, total_cents) VALUES(-1,42) RETURNING currency") == "USD",
                  "branch did not receive both changes")
            print("Inserted order -1 on the branch only. Restarting the daemon.")
        except BaseException:
            end()
            raise
    with serve():
        try:
            export(url)
            refusals(url)
            partial(url)
        finally:
            end()
