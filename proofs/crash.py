#!/usr/bin/env python3
"""What is left behind when the daemon is killed in the middle of its work?

usage: crash.py [KILLS [WORK...]]      (12 kills unless given, in turn during a fork, a sleep and a move)

It starts and kills its own daemon, so stop `pgfork serve` first. The next daemon must find every row, on the same
address, and leave nothing of the unfinished work on the server. A report that was being moved may not seem complete.
"""

import json, random, subprocess, sys, time

from pg import MADE, PGFORK, Pg, begin, branches, end, hardware, pgfork, run, urls

KILLS = int((sys.argv + ["12"])[1])
# What is asked of pgfork, and until when it is killed.
WORK = {
    "fork": (["fork", "proof-crash", "proof-a", "proof-b"], 0.8),
    "sleep": (["sleep", "proof-crash"], 0.25),
    "move": (["move", "proof-crash", "--older-than", "0"], 2.5),
}


def serve():
    daemon = subprocess.Popen([PGFORK, "serve"], stderr=subprocess.DEVNULL)
    while True:
        try:
            branches()
            return daemon
        except RuntimeError:
            if daemon.poll() is not None:
                sys.exit("the daemon doesn't start; is another one running?")
            time.sleep(0.05)


def tagged():
    """Everything on the server that pgfork made."""
    found = set()
    for kind in ("machine", "disk", "network", "point"):
        things = json.loads(run("vx", kind, "list", "--json"))[f"{kind}s"]
        found |= {thing["id"] for thing in things if "pgfork" in thing["tags"]}
    return found


def reporting():
    """A session in the middle of a report."""
    session = Pg(url)
    session._send(b"Q", b"SELECT g, pg_sleep(1) FROM generate_series(1, 30) g\0")
    time.sleep(0.3)
    return session


def told(session):
    """What a report's client has heard by the time its connection closes."""
    kinds = ""
    try:
        while True:
            kinds += session.message()[0].decode()
    except ConnectionError:
        return kinds


def helpers():
    """What a move has started in the VM and is still running."""
    machine = branches()["proof-crash"]["machine"]
    said = run("vx", "machine", "exec", "--no-terminal", machine, "--", "sh", "-c", "cat /proc/[0-9]*/comm")
    return [program for program in said.split() if program.startswith(("far-end", "psql"))]


print(hardware())
daemon = serve()
failed = 0
try:
    begin()
except SystemExit:
    daemon.terminate()
    raise
MADE.update(["proof-a", "proof-b"])
try:
    url = urls(pgfork("create", "proof-crash", "--memory", "512M", "--idle", 0))[0]
    Pg(url).query("CREATE TABLE kills (n int)")
    before = tagged()
    names = sys.argv[2:] or list(WORK)
    for kill in range(1, KILLS + 1):
        work, longest = WORK[names[kill % len(names)]]
        report = reporting() if work[0] == "move" else None
        wait = random.uniform(0, longest)
        command = subprocess.Popen([PGFORK, *work], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(wait)
        daemon.kill()
        daemon.wait()
        command.wait()
        began = time.monotonic()
        daemon = serve()
        took = time.monotonic() - began
        session = Pg(url)
        session.query(f"INSERT INTO kills VALUES ({kill})")
        problems = []
        if (rows := session.value("SELECT count(*) FROM kills")) != str(kill):
            problems.append(f"{rows} rows in place of {kill}")
        if finished := {"proof-a", "proof-b"} & branches().keys():
            pgfork("delete", *finished)
        if left := tagged() - before:
            problems.append(f"left behind: {left}")
        if report:
            if "C" in (heard := told(report)):
                problems.append(f"the report seemed complete: {heard}")
            until = time.monotonic() + 65
            while (left := helpers()) and time.monotonic() < until:
                time.sleep(1)
            if left:
                problems.append(f"still running in the VM: {left}")
        print("PASS" if not problems else "FAIL", f"kill {kill}, {wait:.2f} s into a {work[0]}: "
              f"a new daemon was ready after {took:.1f} s", *problems, flush=True)
        failed += bool(problems)
    print("PASS" if not failed else "FAIL", f"{KILLS} kills: no row was lost and nothing was left behind")
finally:
    end()
    daemon.terminate()
sys.exit(bool(failed))
