#!/usr/bin/env python3
"""What if a user presses Ctrl-C, or something breaks, while a report is being moved or has moved?

usage: cut.py [SCENE...]      (ctrl_c 20 times, and then each of the others, unless given)
"""

import json, os, random, struct, subprocess, sys, threading, time

from pg import MADE, PGFORK, Pg, begin, branches, end, hardware, pgfork, run
from reports import NAME, Psql, Terminal, database, move

LONG = "SELECT g, pg_sleep(1) FROM generate_series(1, {}) g;"


def check(passed, *words):
    print("PASS" if passed else "FAIL", *words, flush=True)
    failed.append(words) if not passed else None


def within(seconds, true):
    """Waits until something is true. Returns whether that was in time."""
    until = time.monotonic() + seconds
    while not (yes := true()) and time.monotonic() < until:
        time.sleep(0.1)
    return yes


def copies():
    return [branch for name, branch in branches().items() if name.startswith(NAME + ".")]


def programs(name):
    """The names of all programs in a branch's VM."""
    # One can end while they are read.
    look = "cat /proc/[0-9]*/comm 2> /dev/null; true"
    said = run("vx", "machine", "exec", "--no-terminal", branches()[name]["machine"], "--", "sh", "-c", look).split()
    assert "postgres" in said, said
    return said


def background(work, *words):
    """Runs it meanwhile. The answer is there after `join`."""
    thread = threading.Thread(target=lambda: setattr(thread, "answer", work(*words)))
    thread.start()
    return thread


def ctrl_c(times=20):
    """At a random moment before, during or after the move, while every connection that a branch allows is taken."""
    sessions = [Terminal(url, "cut", PGSSLMODE=mode) for mode in ("prefer", "disable")]
    crowd = [Pg(url) for _ in range(95 - 1 - len(sessions))]
    wrong, moved, slowest = [], 0, 0
    for n in range(times):
        psql = sessions[n % 2]
        psql.begin(LONG.format(30))
        time.sleep(0.3)
        mover = background(move, psql.pid)
        time.sleep(random.uniform(0, 3))
        psql.ctrl_c()
        pressed = time.monotonic()
        lines = psql.rest()
        slowest = max(slowest, time.monotonic() - pressed)
        logged = psql.ask(f"INSERT INTO log SELECT who, {n} FROM mine RETURNING n;")
        mover.join()
        moved += mover.answer[0]
        if lines[-1:] != ["ERROR:  canceling statement due to user request"] or logged != [str(n)]:
            wrong.append(f"{lines}, and then {logged}; {mover.answer[1]}")
    there = live.value("SELECT count(DISTINCT n) FROM log WHERE who = 'cut'")
    check(not wrong and there == str(times), f"{times} times Ctrl-C ended the report, {moved} times after it had moved, and the "
          f"next write was on the live database. The slowest took {slowest:.1f} s", *wrong)
    for one in crowd:
        one.sock.close()
    # The next client has to wait until Postgres has let go of them.
    there = "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend'"
    assert within(30, lambda: int(live.value(there)) < 10)


def copy_killed():
    """Three reports are in a copy whose VM is stopped by force."""
    psqls = [Psql(url, f"killed {n}") for n in range(3)]
    for psql in psqls:
        psql.begin(LONG.format(40))
    time.sleep(0.5)
    said = move("--older-than", 0)[1]
    run("vx", "machine", "stop", copies()[0]["machine"], "--force", "--wait")
    ends = []
    for psql in psqls:
        try:
            ends.append(f"an answer: {psql.rest()}")
        except ConnectionError as error:
            ends.append(str(error))
    gone = within(30, lambda: not copies())
    live.query("INSERT INTO log VALUES ('after', 1)")
    check(said.count("moved ") == 3 and all("connection to server was lost" in end for end in ends) and gone,
          "the copy was killed: its three clients were told so, and the live database runs on", *([] if gone else ends))


def client_killed(times=6):
    """Its client is gone at a random moment during or after the move."""
    left = []
    for n in range(times):
        psql = Psql(url, "gone")
        psql.begin(LONG.format(60))
        time.sleep(0.5)
        mover = background(move, psql.pid)
        time.sleep(random.uniform(0, 2.5))
        psql.process.kill()
        mover.join()
        gone = f"SELECT count(*) FROM pg_stat_activity WHERE pid = {psql.pid}"
        if not within(90, lambda: not copies() and live.value(gone) == "0"):
            left.append(f"{copies()}, sessions: {live.value(gone)}")
    check(not left, f"{times} clients were killed, and neither a copy nor a session was left", *left)


def deleted():
    """Somebody deletes the copy."""
    psql = Psql(url, "deleted")
    psql.begin(LONG.format(40))
    time.sleep(0.5)
    move(psql.pid)
    pgfork("delete", copies()[0]["name"])
    try:
        end = f"an answer: {psql.rest()}"
    except ConnectionError as error:
        end = str(error)
    check("connection to server was lost" in end and not copies(), "`pgfork delete` on a copy ends its report", end)


def sleep_and_fork():
    """The live database is put to sleep and forked, during a move and after it."""
    psql, fork = Psql(url, "sleeper"), NAME + "-fork"
    psql.begin(LONG.format(20))
    time.sleep(0.5)
    mover = background(move, psql.pid)
    time.sleep(0.6)
    forker = background(lambda: pgfork("fork", NAME, fork))
    refused = subprocess.run([PGFORK, "sleep", NAME], capture_output=True, text=True).stderr
    mover.join()
    forker.join()
    asleep = pgfork("sleep", NAME)
    state = branches()[NAME]["state"]
    answer, home = psql.rest(), psql.ask("SELECT pg_backend_pid();")
    check(mover.answer[0] and "being moved" in refused and state == "asleep" and len(answer) == 20 and home == [str(psql.pid)],
          "it would not sleep during the move, slept while the copy worked, and woke for the client's next statement",
          refused.strip(), asleep.strip())
    helpers = lambda name: [program for program in programs(name) if program.startswith(("far-end", "psql"))]
    check(within(40, lambda: not helpers(fork) + helpers(NAME)), "nothing of the move is left running in a fork that was made "
          "meanwhile, nor in the live VM", *helpers(fork), *helpers(NAME))
    pgfork("delete", fork)


def notified():
    """The session of a report listens, and is told something before, during and after the move."""
    session = Pg(url)
    session.query("LISTEN news")
    pid = session.value("SELECT pg_backend_pid()")
    session._send(b"Q", LONG.format(8).encode() + b"\0")
    time.sleep(0.5)
    live.query("NOTIFY news, 'before'")
    mover = background(move, pid)
    time.sleep(0.5)
    live.query("NOTIFY news, 'during'")
    mover.join()
    live.query("NOTIFY news, 'in the copy'")
    rows, heard, ended = 0, [], False
    while not ended or len(heard) < 4:
        kind, body = session.message(20)
        rows += kind == b"D"
        if kind == b"A":
            heard.append((ended, body[4:].split(b"\0")[1].decode()))
        if kind == b"Z":
            ended = True
            live.query("NOTIFY news, 'at home'")
    more = session.query("SELECT 1")
    check(mover.answer[0] and rows == 8 and [what for _, what in heard] == ["before", "during", "in the copy", "at home"]
          and more == [["1"]], "a session that listens was told everything once and in order", *heard)


def no_standby():
    """The report writes in secret, and the live database waits for a standby that is not there."""
    live.query("""CREATE FUNCTION writes() RETURNS int LANGUAGE sql AS 'INSERT INTO log VALUES (''secret'', 1) RETURNING 1'""")
    live.query("""CREATE FUNCTION hides(wait float) RETURNS int LANGUAGE plpgsql STABLE
                  AS $$ BEGIN PERFORM pg_sleep(wait); RETURN writes(); END $$""")
    psql = Psql(url, "secret")
    psql.begin("SELECT hides(6);")
    time.sleep(0.3)
    live.query("ALTER SYSTEM SET synchronous_standby_names = 'nobody'")
    live.query("SELECT pg_reload_conf()")
    moved, _ = move(psql.pid)
    began = time.monotonic()
    try:
        end = f"an answer: {psql.rest()}"
    except ConnectionError as error:
        end = str(error)
    took = time.monotonic() - began
    live.query("ALTER SYSTEM RESET synchronous_standby_names")
    live.query("SELECT pg_reload_conf()")
    secret = live.value("SELECT count(*) FROM log WHERE who = 'secret'")
    check(moved and "something was changed in the copy" in end and secret == "0" and took < 15,
          f"a hidden write was refused after {took:.0f} s, without a wait for the missing standby", end)


SCENES = [ctrl_c, copy_killed, client_killed, deleted, sleep_and_fork, notified, no_standby]
failed = []
print(hardware())
begin()
try:
    url = database()
    live = Pg(url)
    MADE.add(NAME + "-fork")
    for scene in SCENES:
        if scene.__name__ in sys.argv[1:] or not sys.argv[1:]:
            scene()
finally:
    end()
sys.exit(bool(failed))
