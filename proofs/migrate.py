#!/usr/bin/env python3
"""Rename a column under a streaming report. Compare waiting, cancelling and rerunning, moving, and migrating."""

import argparse, threading, time
from concurrent.futures import ThreadPoolExecutor

from pg import Pg, begin, branches, end, pgfork, urls

NAME, ROWS, PAUSE = "proof-migrate", 20000, 0.05
DDL = "ALTER TABLE orders RENAME COLUMN old_total TO total_cents"


def stream(client, column, times, started):
    # Pace the ordered result, not the reader. A sort before the first row must not consume the entire delay.
    sql = f"""COPY (SELECT id, {column} FROM (
                SELECT id, {column}, CASE WHEN id % 100 = 0 THEN pg_sleep({PAUSE}) END
                FROM orders WHERE id > 0 ORDER BY id OFFSET 0) paced) TO STDOUT"""
    client._send(b"Q", sql.encode() + b"\0")
    if client.message()[0] != b"H":
        raise SystemExit("FAIL COPY did not start")
    for i in range(1, ROWS + 1):
        kind, data = client.message()
        if kind == b"E" and b"C57014" in data.split(b"\0") and client.message() == (b"Z", b"I"):
            return i - 1
        if (kind, data) != (b"d", f"{i}\t{i * 17}\n".encode()):
            raise SystemExit(f"FAIL wrong COPY bytes at row {i}")
        times.append(time.monotonic())
        if i == 1024:
            started.set()
    for expected in [(b"c", b""), (b"C", f"COPY {ROWS}\0".encode()), (b"Z", b"I")]:
        if client.message() != expected:
            raise SystemExit("FAIL unexpected COPY ending")
    return ROWS


def write(client, stop):
    times = []
    while True:
        last = stop.is_set()
        client.query("UPDATE orders SET ticks = ticks + 1 WHERE id = 0")
        times.append(time.monotonic())
        if last:
            return times
        stop.wait(0.01)


def rename(client, way):
    if way == "migrate":
        print(pgfork("migrate", NAME, DDL).strip(), flush=True)
    else:
        client.query(DDL)
    return time.monotonic()


def trial(url, way, source, target):
    live, client, ddl, writer = Pg(url), Pg(url), Pg(url), Pg(url)
    live.query(f"""DROP TABLE IF EXISTS orders;
                   CREATE TABLE orders (id int PRIMARY KEY, old_total int, ticks int DEFAULT 0);
                   INSERT INTO orders SELECT i, i * 17 FROM generate_series(0, {ROWS}) i""")
    pid = client.value("SELECT pg_backend_pid()")
    times, started, stop = [], threading.Event(), threading.Event()
    with ThreadPoolExecutor(3) as pool:
        writes = pool.submit(write, writer, stop)
        report = pool.submit(stream, client, "old_total", times, started)
        try:
            if not started.wait(12):
                report.result()
                raise SystemExit("FAIL report did not stream")
            began = time.monotonic()
            change = pool.submit(rename, ddl, way)
            if way != "migrate":
                while live.value(f"""SELECT EXISTS (SELECT FROM pg_locks WHERE relation = 'orders'::regclass
                        AND mode = 'AccessExclusiveLock' AND NOT granted AND {pid} = ANY(pg_blocking_pids(pid)))""") != "t":
                    if time.monotonic() - began > 3:
                        raise SystemExit("FAIL rename did not queue behind the report")
                    time.sleep(0.01)
                if way == "cancel":
                    live.query(f"SELECT pg_cancel_backend({pid})")
                if way == "move":
                    print(pgfork("move", NAME, pid).strip(), flush=True)
            committed = change.result()
            if live.value("SELECT total_cents FROM orders WHERE id = 1") != "17":
                raise SystemExit("FAIL new column value changed")
            try:
                live.query("SELECT old_total FROM orders LIMIT 0")
            except RuntimeError as error:
                if not str(error).startswith("42703 "):
                    raise
            else:
                raise SystemExit("FAIL old column still exists")
            if way in ("move", "migrate"):
                rows = branches()
                copies = [b for b in rows.values() if b.get("parent") == NAME and b["state"] == "copy" and b["sessions"]]
                if (len(copies) != 1 or copies[0]["sessions"] != 1 or not copies[0]["worker"]
                        or (target and (copies[0]["worker"] != target or copies[0]["worker"] == source["worker"]))
                        or copies[0]["machine"] == source["machine"]
                        or rows[NAME]["machine"] != source["machine"] or rows[NAME]["worker"] != source["worker"]
                        or live.query(f"SELECT state FROM pg_stat_activity WHERE pid = {pid}") != [["idle"]]
                        or len(times) == ROWS):
                    raise SystemExit(f"FAIL expected one active report on the copy after rename, found {copies}")
                print(f"{source['worker']} renamed old_total to total_cents, {copies[0]['worker']} still streaming "
                      f"at row {len(times)} of {ROWS}", flush=True)
            count = report.result()
            if way == "cancel" and count < ROWS:
                print(f"cancel discarded {count} rows, rerunning on total_cents")
                count = stream(client, "total_cents", times, started)
            elif way == "cancel":
                raise SystemExit("FAIL expected cancellation")
            if count != ROWS:
                raise SystemExit("FAIL report ended early")
            inserted = client.query("INSERT INTO orders(id, total_cents) VALUES (-1, 42) RETURNING pg_backend_pid()")
            if inserted != [[pid]] or live.query("SELECT total_cents FROM orders WHERE id = -1") != [["42"]]:
                raise SystemExit("FAIL next INSERT did not reach the original backend and database")
            if way in ("move", "migrate"):
                after = branches()
                if after[NAME]["machine"] != source["machine"] or after[NAME]["worker"] != source["worker"]:
                    raise SystemExit(f"FAIL source branch moved from {source['worker']} ({source['machine']})")
        finally:
            stop.set()
        acks = writes.result()
    during = sum(began < t < committed for t in acks)
    if live.value("SELECT ticks FROM orders WHERE id = 0") != str(len(acks)) or (way == "migrate" and not during):
        raise SystemExit("FAIL writer lost updates or did not advance during migration")
    gap = max(b - a for a, b in zip(acks, acks[1:]))
    pause = max(b - a for a, b in zip(times, times[1:]))
    print(f"PASS {way} {ROWS} byte-exact rows, next INSERT on original pid {pid}, DDL {committed - began:.3f} s, "
          f"{during} writes during DDL, max write gap {gap:.3f} s, max report gap {pause:.3f} s", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres", type=int, choices=range(16, 20), default=19)
    parser.add_argument("--worker", type=str.strip)
    parser.add_argument("--target", type=str.strip)
    parser.add_argument("--rename-only", action="store_true")
    parser.add_argument("--long-report", action="store_true",
                        help="pace the same 20,000 rows over 30 seconds instead of 10 for slow snapshot transfers")
    args = parser.parse_args()
    if args.worker == "" or args.target == "":
        parser.error("--worker and --target must not be empty")
    if args.worker and args.target and args.worker == args.target:
        parser.error("--worker and --target must be distinct")
    if args.long_report:
        PAUSE = 0.15
    begin()
    try:
        place = ["--worker", args.worker] if args.worker else []
        url = urls(pgfork("create", NAME, "--postgres", args.postgres, "--idle", 0, *place))[0]
        source = branches()[NAME]
        version = Pg(url).value("SHOW server_version")
        if (not version.startswith(f"{args.postgres}.") or not source.get("worker")
                or (args.worker and args.worker != source["worker"])
                or (args.target and args.target == source["worker"])):
            raise SystemExit(f"FAIL unexpected PostgreSQL {version} on {source.get('worker')}")
        print(f"PostgreSQL {version} on {source['worker']}", flush=True)
        for way in (["migrate"] if args.rename_only else ["wait", "cancel", "move", "migrate"]):
            trial(url, way, source, args.target)
    finally:
        end()
