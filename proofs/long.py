#!/usr/bin/env python3
"""Do reports that go on for a long time in the copy end as they should?

usage: long.py [MINUTES...]      (11 and 40 unless given)

For each number three reports move into one copy: one sends its first row at the very end, one sends rows all the time, and
one is a pg_dump with a slow client. Two rows change every few milliseconds. Each answer must be complete and show one single
moment of the data, and the same session's next write must be on the live database as soon as its report has ended.
"""

import os, subprocess, sys, threading, time

from pg import Pg, begin, branches, end, hardware
from reports import NAME, Changer, Psql, database, faults, move, pg_dump

# Every scan of t needs the result of its own sleep. Without that, Postgres may sleep once for every row that it joins.
CALM = """SELECT g, id, v FROM generate_series(1, {}) g, LATERAL (SELECT pg_sleep(2 + 0 * g) AS slept) s,
          LATERAL (SELECT id, v FROM t WHERE slept IS NOT NULL OFFSET 0) t"""
SQL = {"silent": f"SELECT g, count(*), sum(v), md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM ({CALM}) w GROUP BY g;",
       "streaming": f"COPY ({CALM}) TO STDOUT;"}
SIZE = 60000 * 390  # about what pg_dump writes


def check(passed, *words):
    print("PASS" if passed else "FAIL", f"{(time.monotonic() - began) / 60:5.1f} min", *words, flush=True)
    failed.append(words) if not passed else None


def in_psql(kind, minutes):
    """Starts a report. Returns what reads it to its end and then writes a row."""
    who, times = f"{kind} for {minutes:g} minutes", round(minutes * 30)
    session = Psql(url, who)
    session.begin(SQL[kind].format(times))

    def rest():
        lines = [session.process.stdout.readline()[:-1]]
        first = time.monotonic() - began
        lines += session.rest()
        wrong = faults("silent" if kind == "silent" else "computing", times, lines)
        logged = session.ask("INSERT INTO log SELECT who, 1 FROM mine RETURNING who;")
        check(not wrong and logged == [who], f"{who}: {len(lines)} rows, the first after {first:.1f} s, and its next write is on "
              f"the live database", wrong if wrong or logged == [who] else logged)
    return rest


def dumping(minutes):
    dump = subprocess.Popen([f"{home}/pg_dump", "--exclude-table=log", url], stdout=subprocess.PIPE,
                            env={**os.environ, "LD_LIBRARY_PATH": home})

    def rest():
        size, tail = 0, b""
        while data := dump.stdout.read1(16384):
            size, tail = size + len(data), (tail + data)[-300:]
            time.sleep(len(data) * minutes * 60 / SIZE)
        check(dump.wait() == 0 and b"database dump complete" in tail, f"pg_dump for {minutes:g} minutes: {size} bytes")
    return rest


failed = []
print(hardware())
begin()
try:
    url = database()
    changer = Changer(url)
    changer.start()
    home = pg_dump()
    began = time.monotonic()
    rests = [rest for minutes in map(float, sys.argv[1:] or (11, 40))
             for rest in (in_psql("silent", minutes), in_psql("streaming", minutes), dumping(minutes))]
    readers = [threading.Thread(target=rest) for rest in rests]
    for reader in readers:
        reader.start()
    time.sleep(3)
    said = move("--older-than", 0)[1]
    check(said.count("moved ") == len(rests), said)
    for reader in readers:
        reader.join()
    changer.running = False
    changer.join()
    gap = max(b - a for a, b in zip(changer.times, changer.times[1:]))
    written = Pg(url).value("SELECT count(*) FROM log")
    check(written == str(len(rests) * 2 // 3), f"{written} writes, each once, next to {len(changer.times)} changes by others, "
          f"with no gap of more than {gap:.2f} s")
    time.sleep(3)
    left = sorted(name for name in branches() if name.startswith(NAME + "."))
    check(not left, "the copy is gone", *left)
finally:
    end()
sys.exit(bool(failed))
