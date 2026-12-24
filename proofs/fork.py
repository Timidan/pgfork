#!/usr/bin/env python3
"""How fast is a branch of a warm database, and what does its parent notice?

usage: fork.py [RUNS] [PGBENCH_SCALE] [MEMORY]      (8, 50 and 1G unless given)

One session writes a row to the parent every 2 ms, all the time. The longest gap between two acknowledged rows is what
a client of the parent would feel. The first runs have nothing else beside it, the others have pgbench at full speed.
In between, it makes ten branches of one snapshot.
"""

import statistics, sys, time

from pg import Pg, Writer, available_mb, begin, end, fill, hardware, pgbench, pgfork, urls

RUNS, SCALE, MEMORY = sys.argv[1:] + ["8", "50", "1G"][len(sys.argv) - 1 :]


def measure(parent, rest):
    """Forks it again and again, `rest` seconds apart. Says how many branches had to read some of the warm table."""
    usable, gaps, cold = [], [], 0
    for run in range(1, int(RUNS) + 1):
        time.sleep(rest)
        main.query("SELECT pg_prewarm('warm')")
        calm = time.monotonic()
        time.sleep(3)
        free, began = available_mb(), time.monotonic()
        printed = pgfork("fork", "proof-fork", "proof-fork-1")
        branch = Pg(urls(printed, password)[0])
        branch.query("SELECT count(*) FROM pgbench_branches")
        usable.append(time.monotonic() - began)
        time.sleep(1)
        gaps.append(writer.longest_gap(began, time.monotonic()))
        plan = [row[0] for row in branch.query("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT sum(id) FROM warm")]
        scan = next(line for at, line in enumerate(plan) if "Buffers" in line and "Scan on warm" in plan[at - 1])
        cold += "read=" in scan
        said = next(line.strip() for line in printed.splitlines() if "ready after" in line)
        print(
            f"  {run:2}: usable after {usable[-1]:.2f} s, parent's longest gap {gaps[-1]:.2f} s "
            f"(before the fork {writer.longest_gap(calm, began):.2f} s), warm table: {scan.strip()} | {said} | "
            f"{free} MB free before",
            flush=True,
        )
        pgfork("delete", "proof-fork-1")
    print(f"{parent}: usable branch after {statistics.median(usable):.2f} s, at worst {max(usable):.2f} s; "
          f"parent's longest gap {statistics.median(gaps):.2f} s, at worst {max(gaps):.2f} s", flush=True)
    return cold


print(hardware())
begin()
made = pgfork("create", "proof-fork", "--memory", MEMORY, "--idle", 0)
url = urls(made)[0]
password = url.split(":")[2].split("@")[0]
try:
    main = Pg(url, timeout=600)
    fill(url, SCALE)
    main.query("CREATE TABLE warm AS SELECT g AS id, md5(g::text) AS a FROM generate_series(1, 1000000) g")
    main.query("CREATE EXTENSION pg_prewarm")
    main.query("VACUUM ANALYZE")
    main.query("CHECKPOINT")
    size = main.value("SELECT pg_size_pretty(pg_database_size(current_database()))")
    print(f"parent: {MEMORY} VM, {size} database")
    writer = Writer(url, pause=0.002)
    writer.start()

    cold = measure("without pgbench", rest=5)
    time.sleep(8)  # as long as before each of the other forks
    names = [f"proof-ten-{n}" for n in range(1, 11)]
    before, began = available_mb(), time.monotonic()
    printed = pgfork("fork", "proof-fork", *names)
    for one in urls(printed, password):
        Pg(one).query("SELECT count(*) FROM pgbench_branches")
    took = time.monotonic() - began
    print(f"ten branches of one snapshot: all answered after {took:.2f} s; {before - available_mb()} MB more memory in use")
    time.sleep(60)
    print(f"  a minute later: {before - available_mb()} MB", flush=True)
    pgfork("delete", *names)

    load = pgbench(url)
    measure("with pgbench at full speed", rest=12)  # here the parent itself may lose blocks of the table before a fork
    load.terminate()
    load.wait()
    writer.running = False
    writer.join()
    print("FAIL" if cold else "PASS", "every branch of the quiet parent had its warm cache: no block of the table was read")
finally:
    end()
sys.exit(bool(cold))
