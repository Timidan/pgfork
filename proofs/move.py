#!/usr/bin/env python3
"""Do reports that are moved off a live database at random moments give the right answer?

usage: move.py [REPORTS]      (100 unless given)

Five real clients run reports one after the other, four psql and one pg_dump, while two rows change every few
milliseconds. `pgfork move` runs again and again until so many reports have moved, and some of each kind. Each answer must
show one single moment of the data, and the same session's next write must be on the live database.
"""

import collections, hashlib, random, re, subprocess, sys, threading, time

from pg import Pg, begin, end, hardware, libpq
from reports import NAME, REPORTS, ROWS, Changer, Psql, database, move, pg_dump

WANTED, KINDS = int((sys.argv + ["100"])[1]), {*REPORTS, "pg_dump"}
answers, problems, told, over = collections.Counter(), [], [], threading.Event()
reports = {}  # Backend PID -> (kind, report number), known to the clients without printing SQL.


def client(who):
    """One session for all its reports, so that it moves and comes home many times."""
    session = Psql(url, who)
    while not over.is_set():
        kind = random.choice(list(REPORTS))
        reports[str(session.pid)] = (kind, session.told)
        problem = session.report(kind)
        answers[kind] += 1
        if problem:
            problems.append(f"{kind}: {problem[:300]}")
    told.append((who, session.told))


def dumps():
    """Dumps the database again and again, and compares each with an undisturbed dump of the same moment."""
    home = pg_dump()

    def dump(label, *more):
        # The log grows while nobody writes to the other tables.
        target, env = libpq(url, LD_LIBRARY_PATH=home, PGAPPNAME=label)
        words = [f"{home}/pg_dump", "--restrict-key=x", "--exclude-table=log", *more, target]
        return subprocess.Popen(words, stdout=subprocess.PIPE, env=env)

    def read(process, rate=None):
        digest, size = hashlib.sha256(), 0
        while data := process.stdout.read(65536):
            digest.update(data)
            size += len(data)
            if rate:
                time.sleep(len(data) / rate)
        return process.wait(), digest.hexdigest(), size

    while not over.is_set():
        other = Pg(url)
        with changer.quiet:
            # An earlier dump can still hold this lock. Only our own dump fixes the comparison snapshot.
            label = f"pgfork_dump_{answers['pg_dump']}"
            moved = dump(label)
            while not (pid := other.value(f"""SELECT min(a.pid) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
                                              WHERE application_name = '{label}' AND l.granted AND relation = 't'::regclass""")):
                if moved.poll() is not None:
                    raise RuntimeError("pg_dump ended before locking the test table")
                time.sleep(0.01)
            reports[pid] = ("pg_dump", answers["pg_dump"])
            other.query("BEGIN ISOLATION LEVEL REPEATABLE READ")
            other.query("SELECT FROM t LIMIT 1")
        got = read(moved, 3e6)
        # Only now, because a dump doesn't move while anybody shares a view of the data.
        want = read(dump("pgfork_reference", "--snapshot", other.value("SELECT pg_export_snapshot()")))
        other.sock.close()
        answers["pg_dump"] += 1
        if got != want or got[0] or got[2] < 20_000_000:
            problems.append(f"pg_dump pid {pid}: ended with {got[0]}, {got[2]} bytes; the undisturbed one: {want[0]}, {want[2]} bytes")


def guarded(work, *words):
    def run():
        try:
            work(*words)
        except Exception as error:
            problems.append(f"{work.__name__} {words}: {error!r}")
    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


print(hardware())
begin()
failed = 0
try:
    url = database()
    changer = Changer(url)
    changer.start()
    plan = "\n".join(Psql(url, "nobody").ask("EXPLAIN (ANALYZE) " + REPORTS["parallel"][2]))
    if not re.search("Workers Launched: [1-9]", plan):
        problems.append(f"the parallel report is not parallel: {plan}")
    clients = [guarded(client, f"client {n}") for n in range(4)] + [guarded(dumps)]
    moved, stayed, gave_up, waits, stills, moves = collections.Counter(), collections.Counter(), [], [], [], 0
    began = time.monotonic()
    while (sum(moved.values()) < WANTED or KINDS - set(moved)) and moves < WANTED and any(one.is_alive() for one in clients):
        time.sleep(random.uniform(0, 3))
        before = reports.copy()
        content, said = move("--older-than", 0)
        moves += 1
        for line in said.splitlines():
            if found := re.match(r"moved +pid (\d+) +running +\d+ \w+ +-> .* its client waited (\S+) s", line):
                waits.append(float(found[2]))
                # A session can finish and start another report while move is returning.
                report = before.get(found[1])
                if report is None or reports.get(found[1]) != report:
                    print(f"     pid {found[1]} changed reports during move, not counted")
                    continue
                moved[report[0]] += 1
            elif found := re.match(r"stayed  pid \d+ +running +\d+ \w+  (.*)", line):
                stayed[found[1]] += 1
            elif " stood still for " in line:
                stills += map(float, re.findall(r"([\d.]+) s", line))
        if not content:
            gave_up.append(said.strip())
        if moves % 10 == 0:
            print(f"     {sum(moved.values())} reports moved in {moves} moves, {time.monotonic() - began:.0f} s", flush=True)
    over.set()
    for one in clients:
        one.join(120)
        if one.is_alive():
            problems.append("a client still waits for its answer")
    changer.running = False
    changer.join()

    session = Pg(url)
    log = session.query("SELECT who, count(*), count(DISTINCT n), max(n) FROM log GROUP BY who")
    writes, changes = sum(n for _, n in told), len(changer.times)
    if {(who, *map(int, counts)) for who, *counts in log} != {(who, n, n, n) for who, n in told}:
        problems.append(f"the clients were told {told}, and the live database has {log}")
    if (live := session.query("SELECT sum(v), sum(n), count(*) FROM t")[0]) != ["0", str(2 * changes), str(ROWS)]:
        problems.append(f"after {changes} changes the live table has {live}")
    if never := KINDS - set(moved):
        problems.append(f"none of these has moved: {never}")
    if sum(moved.values()) < WANTED:
        problems.append(f"fewer than {WANTED} reports moved")
    listed = lambda counter: ", ".join(f"{what} {count}" for what, count in counter.most_common())
    waits.sort()
    stills.sort()
    print("PASS" if not problems else "FAIL",
          f"{sum(moved.values())} reports moved in {moves} moves: {listed(moved)}")
    print(f"     {sum(answers.values())} answers checked: {listed(answers)}")
    print(f"     {writes} next writes and {changes} changes by others, each once on the live database")
    if waits:
        print(f"     clients waited {waits[len(waits) // 2]:.1f} s in the middle case, {waits[-1]:.1f} s at most")
        if stills:
            print(f"     measured pauses were {stills[len(stills) // 2]:.2f} s in the middle case, {stills[-1]:.2f} s at most")
    print(f"     stayed: {listed(stayed)}")
    for said in gave_up:
        print("     gave up:", said)
    for problem in problems:
        print("FAIL", problem)
    failed = len(problems)
finally:
    end()
sys.exit(bool(failed))
