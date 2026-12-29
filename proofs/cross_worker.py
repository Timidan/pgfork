#!/usr/bin/env python3
"""Move one CPU-bound COPY and measure the load it leaves behind.

Use distinct Virtax worker names. Verify physical host separation independently.
On shared hardware, --no-benchmark checks placement and correctness only.
"""

import argparse, math, re, subprocess, tempfile, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from pg import Pg, begin, branches, end, fill, libpq, pgfork, urls

NAME, WINDOW = "proof-cross", 8


def report(session, count):
    """Every row needs a fresh scan, but its exact bytes follow from a single subtraction."""
    sql = f"""COPY (SELECT i, (SELECT sum(k) FROM generate_series(1,4000) k WHERE k <> 1 + i % 4000)
                    FROM generate_series(1,{count}) i) TO STDOUT"""
    session._send(b"Q", sql.encode() + b"\0")
    if session.message()[0] != b"H":
        raise SystemExit("FAIL COPY did not start")
    for i in range(1, count + 1):
        if session.message() != (b"d", f"{i}\t{4000 * 4001 // 2 - 1 - i % 4000}\n".encode()):
            raise SystemExit(f"FAIL wrong COPY bytes at row {i}")
        yield i
    for expected in [(b"c", b""), (b"C", f"COPY {count}\0".encode()), (b"Z", b"I")]:
        if session.message() != expected:
            raise SystemExit("FAIL unexpected COPY ending")


def placement(source, machine=None, target=None):
    rows = branches()
    main = rows[NAME]
    if main.get("worker") != source or (machine and main["machine"] != machine):
        raise SystemExit(f"FAIL expected {machine or NAME} on {source}, found {main['machine']} on {main.get('worker')}")
    if not target:
        return main["machine"]
    copies = [b for b in rows.values() if b.get("parent") == NAME and b["state"] == "copy"]
    if (len(copies) != 1 or copies[0].get("worker") != target or
            copies[0]["sessions"] != 1 or copies[0]["machine"] == machine):
        raise SystemExit(f"FAIL expected one active copy on {target}, found {copies}")
    return copies[0]["machine"]


def measure(folder, starts):
    """Score completions and separately show stalls that cross a window boundary."""
    samples = [[], [], []]
    longest = [0, 0, 0]
    for log in Path(folder).glob("pgbench_log.*"):
        with log.open() as lines:
            for line in lines:
                _, _, latency, _, seconds, micros = line.split()
                if not latency.isdigit():
                    raise SystemExit(f"FAIL pgbench transaction: {line.strip()}")
                when = int(seconds) + int(micros) / 1e6
                elapsed = int(latency)
                for i, start in enumerate(starts):
                    if start <= when < start + WINDOW:
                        samples[i].append(elapsed)
                    if start <= when and when - elapsed / 1e6 < start + WINDOW:
                        longest[i] = max(longest[i], elapsed)
    results = []
    for phase, values, peak in zip(["before", "during", "after"], samples, longest):
        if len(values) < 100:
            raise SystemExit(f"FAIL too few transactions {phase} ({len(values)})")
        values.sort()
        tps, p99 = len(values) / WINDOW, values[math.ceil(len(values) * .99) - 1] / 1000
        print(f"{phase:6} {len(values)} transactions in {WINDOW} s, {tps:.1f} TPS, p99 {p99:.3f} ms, "
              f"longest overlapping write {peak / 1000:.3f} ms")
        results.append((tps, p99))
    before, during, after = results
    missed = []
    for phase, (tps, p99) in (("before", before), ("after", after)):
        if tps <= during[0]:
            missed.append(f"{phase} TPS")
        if p99 >= during[1]:
            missed.append(f"{phase} p99")
    if missed:
        raise SystemExit("FAIL did not beat the on-source COPY window: " + ", ".join(missed))


def trial(source, target, benchmark, postgres):
    url = urls(pgfork("create", NAME, "--worker", source, "--postgres", postgres,
                      "--cpus", 2, "--memory", "1G", "--idle", 0))[0]
    machine = placement(source)
    if benchmark:
        fill(url, 1)
    live, session = Pg(url), Pg(url)
    version = live.value("SHOW server_version")
    if not version.startswith(f"{postgres}."):
        raise SystemExit(f"FAIL unexpected PostgreSQL {version}")
    print(f"PostgreSQL {version}", flush=True)
    live.query("CREATE TABLE logged (pid integer)")
    pid = session.value("SELECT pg_backend_pid()")
    # Allow for COPY startup, then size the report to run for about 50 seconds alone.
    for row in report(session, 6000):
        if row == 1000:
            began = time.monotonic()
    count = round(5000 * 50 / (time.monotonic() - began))
    print(f"{source} ({machine}), report pid {pid}, {count} rows", flush=True)
    with tempfile.TemporaryDirectory() as folder:
        load = None
        try:
            if benchmark:
                database, env = libpq(url)
                load = subprocess.Popen(["pgbench", "-N", "-n", "-c", "8", "-j", "2", "-l", "-T", "60", database],
                                        env=env, cwd=folder, stdout=subprocess.DEVNULL)
                time.sleep(3)
                if live.value("SELECT count(*) FROM pg_stat_activity WHERE application_name='pgbench'") != "8":
                    raise SystemExit("FAIL expected eight pgbench clients")
                before = time.time()
                time.sleep(WINDOW)
            rows = report(session, count)
            next(rows)
            during = time.time()
            for row in rows:
                if time.time() >= during + WINDOW:
                    break
            else:
                raise SystemExit("FAIL report ended before the move")
            state = f"SELECT state FROM pg_stat_activity WHERE pid={pid}"
            if live.query(state) != [["active"]]:
                raise SystemExit(f"FAIL report {pid} was not running on {source}")
            # Keep reading the same socket during the transfer. Anchor the write
            # window to the CLI return, even when the next row arrives later.
            def move():
                return pgfork("move", NAME, pid), time.time()

            with ThreadPoolExecutor(max_workers=1) as pool:
                initial, last, gap = row, time.monotonic(), 0
                pending = pool.submit(move)
                for row in rows:
                    now = time.monotonic()
                    gap = max(gap, now - last)
                    last = now
                    if pending.done():
                        break
                said, after = pending.result()
            print(f"reader advanced from row {initial} to {row}, longest gap {gap:.3f} s", flush=True)
            print(said.strip(), flush=True)
            if not re.search(rf"^moved\s+pid {pid}\b", said, re.M):
                raise SystemExit(f"FAIL no evidence that pid {pid} moved")
            copy = placement(source, machine, target)
            if live.query(state) != [["idle"]]:
                raise SystemExit(f"FAIL original backend {pid} did not become idle on {source}")
            print(f"{target} ({copy}), moved after reading {row} rows", flush=True)
            for _ in rows:
                if time.time() >= after + WINDOW:
                    break
            else:
                raise SystemExit("FAIL report ended inside the recovery window")
            if placement(source, machine, target) != copy:
                raise SystemExit("FAIL copy changed during recovery")
            if load and load.poll() is not None:
                raise SystemExit("FAIL pgbench ended before recovery was measured")
            for _ in rows:
                pass
            inserted = session.query("INSERT INTO logged VALUES (pg_backend_pid()) RETURNING pid")
            if inserted != [[pid]] or live.query("SELECT pid FROM logged") != [[pid]]:
                raise SystemExit("FAIL next INSERT did not reach the original backend and database")
            placement(source, machine)
            print(f"{count} byte-exact rows, next INSERT on {source} by original pid {pid}", flush=True)
            if load:
                if load.wait(timeout=60):
                    raise SystemExit("FAIL pgbench exited unsuccessfully")
                measure(folder, [before, during, after])
            else:
                print("SKIP pgbench TPS and p99")
            print("PASS placement and session continuity" + (", TPS and p99 recovered" if load else ""))
        finally:
            if load and load.poll() is None:
                load.kill()
                load.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=str.strip)
    parser.add_argument("target", type=str.strip)
    parser.add_argument("--postgres", type=int, choices=range(16, 20), default=19)
    parser.add_argument("--no-benchmark", action="store_true")
    args = parser.parse_args()
    if not args.source or not args.target or args.source == args.target:
        parser.error("supply two distinct worker names")
    begin()
    try:
        trial(args.source, args.target, not args.no_benchmark, args.postgres)
    finally:
        end()
