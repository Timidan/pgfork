#!/usr/bin/env python3
"""Show that watch releases an old snapshot while its client still reads the old rows."""

import argparse, json, re, select, subprocess, time

from pg import PGFORK, Pg, begin, branches, end, pgfork, urls

NAME, ROWS = "proof-vacuum", 5000


def vacuum(client):
    client._send(b"Q", b"VACUUM VERBOSE orders\0")
    messages = []
    while True:
        kind, body = client.message()
        if kind in (b"N", b"E"):
            messages.extend(s[1:].decode() for s in body.split(b"\0") if s.startswith(b"M"))
        if kind == b"Z":
            break
    for message in messages:
        match = re.search(r"tuples: (\d+) removed, \d+ remain, (\d+) are dead but not yet removable", message)
        if match:
            print(match.group(), flush=True)
            return tuple(map(int, match.groups()))
    raise SystemExit(f"FAIL no vacuum counts in {messages}")


def trial(args):
    place = ["--worker", args.worker] if args.worker else []
    url = urls(pgfork("create", NAME, "--postgres", args.postgres, "--idle", 0, *place))[0]
    live, report = Pg(url), Pg(url)
    print("PostgreSQL", live.value("SHOW server_version"), flush=True)
    live.query(f"""CREATE TABLE orders(id int) WITH (autovacuum_enabled=false);
                   INSERT INTO orders SELECT generate_series(1,{ROWS})""")
    pid = report.value("SELECT pg_backend_pid()")
    duration = 30 if args.long_report else 15
    report._send(b"Q", f"SELECT count(*), pg_sleep({duration}) FROM orders\0".encode())
    start = time.monotonic()
    while live.value(f"SELECT backend_xmin IS NOT NULL FROM pg_stat_activity WHERE pid = {pid}") != "t":
        if time.monotonic() - start > 4:
            raise SystemExit("FAIL report never acquired a snapshot")
    live.query("DELETE FROM orders")
    if vacuum(live) != (0, ROWS):
        raise SystemExit("FAIL expected all deleted rows to remain pinned")
    proc = subprocess.Popen([PGFORK, "watch", NAME, "--dead-tuples", str(ROWS), "--xmin-age", "1s"],
                            stdout=subprocess.PIPE, text=True)
    try:
        if not select.select([proc.stdout], [], [], duration - 3)[0]:
            raise SystemExit("FAIL watch did not act while the report was running")
        event = json.loads(proc.stdout.readline())
        print(event, flush=True)
        if event["action"] != "moved" or not re.search(rf"^moved\s+pid {pid}\b", event["detail"], re.M):
            raise SystemExit("FAIL watch did not move the report")
        copies = [b for b in branches().values() if b.get("parent") == NAME and b["state"] == "copy" and b["sessions"]]
        if len(copies) != 1 or (args.target and copies[0]["worker"] != args.target):
            raise SystemExit(f"FAIL no active report on expected copy: {copies}")
        if vacuum(live) != (ROWS, 0):
            raise SystemExit("FAIL deleted rows were not reclaimed")
    finally:
        proc.terminate()
        proc.wait(timeout=5)
    if report._ready() != [[str(ROWS), ""]] or report.query("SELECT pg_backend_pid(),count(*) FROM orders") != [[pid, "0"]]:
        raise SystemExit("FAIL expected old snapshot followed by current rows on the original session")
    print(f"PASS vacuum reclaimed {ROWS} rows and the original session saw both snapshots")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres", type=int, choices=range(16, 20), default=19)
    parser.add_argument("--worker")
    parser.add_argument("--target")
    parser.add_argument("--long-report", action="store_true", help="use a 30-second report for slow snapshot transfers")
    args = parser.parse_args()
    begin()
    try:
        trial(args)
    finally:
        end()
