#!/usr/bin/env python3
"""What is left behind when the daemon is killed in the middle of its work?

usage: crash.py [KILLS]      (12 unless given)

It starts and kills its own daemon, so stop `pgfork serve` first. Every second kill hits a fork, the others a sleep.
The next daemon must find every row, on the same address, and leave nothing of the unfinished work on the server.
"""

import json, random, subprocess, sys, time

from pg import MADE, PGFORK, Pg, begin, branches, end, hardware, pgfork, run, urls

KILLS = int((sys.argv + ["12"])[1])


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
    for kill in range(1, KILLS + 1):
        work = ["fork", "proof-crash", "proof-a", "proof-b"] if kill % 2 else ["sleep", "proof-crash"]
        wait = random.uniform(0, 0.8 if kill % 2 else 0.25)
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
        print("PASS" if not problems else "FAIL", f"kill {kill}, {wait:.2f} s into a {work[0]}: "
              f"a new daemon was ready after {took:.1f} s", *problems, flush=True)
        failed += bool(problems)
    print("PASS" if not failed else "FAIL", f"{KILLS} kills: no row was lost and nothing was left behind")
finally:
    end()
    daemon.terminate()
sys.exit(bool(failed))
