#!/usr/bin/env python3
"""Can a branch go back to before a mistake, and what does the parent notice of its history?

usage: history.py [MINUTES]      (3 unless given; more than 10 also shows that the oldest copies are deleted)

One client writes 1, 2, 3 and so on, each in its own transaction, with pgbench at 100 transactions a second beside it.
The disk is copied every 10 s meanwhile. Then the table is dropped, and a branch from 30 s earlier must still have it,
with no number missing and nothing damaged.
"""

import sys, time

from pg import Pg, Writer, begin, branches, damage, end, fill, hardware, pgbench, pgfork, urls

MINUTES = int((sys.argv + ["3"])[1])
NAME = "proof-history"
print(hardware())
begin()
url = urls(pgfork("create", NAME, "--memory", "1G", "--idle", 0))[0]
password = url.split(":")[2].split("@")[0]
try:
    fill(url, 10)
    load = pgbench(url, "-c", "4", "-R", "100")
    writer = Writer(url, pause=0.002)
    writer.start()
    time.sleep(5)
    began = time.monotonic()
    time.sleep(30)
    without = writer.longest_gap(began, time.monotonic())
    pgfork("history", NAME, "10s")
    began, most = time.monotonic(), 0
    while time.monotonic() - began < MINUTES * 60:
        time.sleep(10)
        layers = branches()[NAME]["layers"]
        most = max(most, layers) if layers is not None and most is not None else None
    gap = writer.longest_gap(began, time.monotonic())
    oldest = branches()[NAME]["history"]
    layers = f"at most {most} memory layers observed" if most is not None else "memory layer count unavailable"
    print(f"{MINUTES} minutes of history: it goes back {oldest} s, {layers}")
    print(f"the parent's longest gap between two writes: {gap:.2f} s with history, {without:.2f} s in 30 s without")
    writer.running = False
    writer.join()
    load.terminate()
    main = Pg(url)
    dropped = float(main.value("SELECT extract(epoch FROM clock_timestamp())"))
    main.query("DROP TABLE numbers")
    printed = pgfork("fork", NAME, "proof-before", "--at", "30s")
    said = next(line.strip() for line in printed.splitlines() if "ready after" in line)
    before = Pg(urls(printed, password)[0])
    rows, first, last = map(int, before.query(Writer.ROWS)[0])
    age = dropped - float(before.value("SELECT extract(epoch FROM max(t)) FROM numbers"))
    problems = damage(before)
    if not (first == 1 and rows == last and 25 <= age <= 50 and oldest <= 620):
        problems.append("numbers are missing, or the branch is from another time")
    print("PASS" if not problems else "FAIL", f"dropped the table, and the branch still has it: 1 to {last} without a "
          f"gap, the last one written {age:.0f} s before the drop; {said}", *problems)
finally:
    end()
sys.exit(bool(problems))
