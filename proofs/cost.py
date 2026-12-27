#!/usr/bin/env python3
"""What does it cost to move a report, and what does it save those who wait behind it?

usage: cost.py [MOVES]      (3 unless given)

An app writes to a table while a long report reads it. Then somebody changes the table: the change waits for the report,
and all writes wait for the change. The ways out, one after the other: wait; cancel the report and start it again on a
branch; move it.
"""

import json, re, sys, threading, time

from pg import MADE, Pg, available_mb, begin, branches, end, hardware, pgfork, urls
from reports import NAME, ROWS, Changer, database, move

MOVES = int((sys.argv + ["3"])[1])
REPORT = """SELECT count(*), sum(v), sum(k) FROM generate_series(1, {}) g, t,
            LATERAL (SELECT sum(x) AS k FROM generate_series(1, 900) x WHERE x <> id + 0 * g) s"""


class Prober(threading.Thread):
    """Asks for nothing, again and again: the longest gap is how long others wait."""

    def __init__(self):
        super().__init__(daemon=True)
        self.session, self.times, self.running = Pg(url), [], True

    def run(self):
        while self.running:
            self.session.query("SELECT 1")
            self.times.append(time.monotonic())
            time.sleep(0.002)


def gap(times, since, until):
    """The longest time in this span in which nothing was done."""
    times = [since, *(t for t in times if since < t < until), until]
    return max(b - a for a, b in zip(times, times[1:]))


def rate(times, since, until):
    return sum(since < t < until for t in times) / max(until - since, 0.001)


def room():
    return json.loads(pgfork("list", "--json"))["room"] / 2**20


def scene(way, number):
    """One report, one change behind it, and one way out after 6 s."""
    changer, prober, report, answer = Changer(url), Prober(), Pg(url, 300), []
    pid = report.value("SELECT pg_backend_pid()")
    changer.start()
    prober.start()
    time.sleep(2)
    room_before, memory_before, began = room(), available_mb(), time.monotonic()
    runner = threading.Thread(target=lambda: answer.append(attempt(report)))
    runner.start()
    time.sleep(4)
    change = threading.Thread(target=Pg(url, 300).query, args=(f"ALTER TABLE t ADD COLUMN new_{number} int",))
    change.start()
    time.sleep(2)
    if live.value(f"""SELECT EXISTS (SELECT FROM pg_locks WHERE relation = 't'::regclass
                       AND mode = 'AccessExclusiveLock' AND NOT granted AND {pid} = ANY(pg_blocking_pids(pid)))""") != "t":
        failed.append(f"{way}: the DDL was not waiting for report {pid}")
    asked, said, room_with, memory_with = time.monotonic(), "", 0, 0
    if way == "branch":
        live.query(f"SELECT pg_cancel_backend({pid})")
        there = Pg(urls(pgfork("fork", NAME, NAME + "-again"), password)[0], 300)
        runner.join()
        answer[:] = [attempt(there)]
    if way == "move":
        moved, said = move(pid)
        time.sleep(2)
        room_with, memory_with = room(), available_mb()
    runner.join()
    done = time.monotonic()
    change.join()
    if live.value(f"SELECT count(*) FROM pg_attribute WHERE attrelid = 't'::regclass AND attname = 'new_{number}'") != "1":
        failed.append(f"{way}: the DDL did not add new_{number}")
    time.sleep(2)
    changer.running = prober.running = False
    changer.join()
    prober.join()
    if way == "branch":
        pgfork("delete", NAME + "-again")
    if way == "move" and (not moved or not re.search(rf"^moved\s+pid {pid}\b", said, re.M)):
        failed.append(f"report {pid} did not move: {said.strip()}")
        return
    free = next(t for t in changer.times if t > asked)
    if answer != [[str(ROWS * LENGTH), "0", total]]:
        failed.append(f"{way}: a wrong answer: {answer}")
    print(f"{way:7} writes went on {free - asked:5.1f} s later; the report was done after {done - began:5.1f} s; "
          f"writes a second: {rate(changer.times, began - 2, began):.0f} before it, {rate(changer.times, began, began + 4):.0f} "
          f"next to it, {rate(changer.times, free, max(done, free + 1)):.0f} after that", flush=True)
    if way == "move":
        waited, stills = re.search(r"waited ([\d.]+) s", said), re.findall(r"([\d.]+) s", said.splitlines()[-1])
        pause = f"the database stood still for {' and '.join(stills)} s" if stills else "snapshot pauses unmeasured"
        print(f"        its client waited {waited and waited[1]} s, {pause}, "
              f"the longest gap of a prober was {gap(prober.times, asked, asked + 5):.2f} s ({gap(prober.times, began - 2, began):.2f} s "
              f"before), pool space used increased by {room_before - room_with:.0f} MiB, "
              f"available memory on the test host changed by {memory_with - memory_before:+.0f} MiB", flush=True)


def attempt(session):
    try:
        return session.query(REPORT.format(LENGTH))[0]
    except RuntimeError as error:
        return str(error)


failed = []
print(hardware())
begin()
try:
    MADE.add(NAME + "-again")
    url = database()
    password, live = url.split(":")[2].split("@")[0], Pg(url)
    began = time.monotonic()
    live.query(REPORT.format(4))
    LENGTH = round(4 * 20 / (time.monotonic() - began))
    began = time.monotonic()
    total = live.query(REPORT.format(LENGTH))[0][2]
    print(f"the report takes {time.monotonic() - began:.1f} s alone; 4 s after its start a change of its table waits for it, "
          f"and 2 s later:")
    for number, way in enumerate(["wait", "branch", *["move"] * MOVES]):
        scene(way, number)
    for problem in failed:
        print("FAIL", problem)
finally:
    end()
sys.exit(bool(failed))
