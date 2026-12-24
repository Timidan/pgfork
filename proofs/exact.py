#!/usr/bin/env python3
"""Is a branch an exact copy of its parent at one instant, in memory and on disk?

usage: exact.py [RUNS]      (20 unless given)

One client writes 1, 2, 3 and so on to the parent, each in its own transaction, and notes every acknowledged number.
pgbench keeps the parent's disk busy meanwhile. Each run makes two branches with one command and checks both, first
from memory and then after a forced restart, when only the disk is left. The last run forks the parent in its sleep.
"""

import os, sys, time

from pg import Pg, Writer, begin, branches, damage, end, fill, hardware, pgbench, pgfork, run, urls

RUNS = int((sys.argv + ["20"])[1])
PARENT = "proof-exact"


def reaches(session, host, port):
    """Whether a program inside the branch can open a connection. The image has no curl, but bash can do it.

    With `exec` bash forks no child. An orphan that `timeout` kills would end as a child of Postgres, which is process 1
    in the VM and takes that for a crash."""
    try:
        session.query(f"""COPY (SELECT 1) TO PROGRAM 'timeout 5 bash -c "exec 3<>/dev/tcp/{host}/{port}"'""")
        return True
    except RuntimeError:
        return False


def after_restart(url):
    """The branch's first session after a restart. Postgres refuses sessions while it recovers."""
    deadline = time.monotonic() + 60
    while True:
        try:
            return Pg(url)
        except (OSError, RuntimeError):
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)


def examine(names, printed, acknowledged, sent):
    """What is wrong with these branches of one instant, and the last number they hold."""
    links, problems = urls(printed, password), []
    sessions = [Pg(link) for link in links]
    in_memory = [session.query(Writer.ROWS)[0] for session in sessions]
    rows, first, last = map(int, in_memory[0])
    if any(other != in_memory[0] for other in in_memory):
        problems.append(f"the branches differ: {in_memory}")
    if not (rows == last and first == 1 and acknowledged <= last <= sent):
        problems.append(f"{rows} rows from {first} to {last}, but {acknowledged} were acknowledged and {sent} sent")
    if len({session.value("SELECT gen_random_uuid()") for session in sessions}) != len(sessions):
        problems.append("two branches made the same random UUID")
    machines = branches()
    for name in names:
        run("vx", "machine", "stop", machines[name]["machine"], "--force", "--wait")
        run("vx", "machine", "start", machines[name]["machine"], "--wait")
    for name, link in zip(names, links):
        session = after_restart(link)
        if (on_disk := session.query(Writer.ROWS)[0]) != in_memory[0]:
            problems.append(f"{name} has {on_disk} on disk and had {in_memory[0]} in memory")
        problems += [f"{name}: {what}" for what in damage(session)]
    return problems, last


def cut_off(names, link):
    """What a branch can reach that it shouldn't."""
    machines, session = branches(), Pg(link)
    server = os.environ["VIRTAX_API"].split("://")[-1].split(":")[0]
    targets = {"the internet": ("1.1.1.1", 443), "the server": (server, 7400),
               "another branch": (machines[names[1]]["address"], 5432)}
    problems = [f"reached {name} from inside" for name, target in targets.items() if reaches(session, *target)]
    run("vx", "machine", "egress", machines[names[0]]["machine"], "eth0", "--all")
    if not reaches(session, "1.1.1.1", 443):
        problems.append("the internet can't be reached with egress open either, so the check proves nothing")
    print("PASS" if not problems else "FAIL", "from inside a branch, these can't be reached:", ", ".join(targets), *problems)
    return problems


print(hardware())
begin()
url = urls(pgfork("create", PARENT, "--memory", "512M", "--idle", 0))[0]
password, failed = url.split(":")[2].split("@")[0], 0
try:
    fill(url, 10)
    load = pgbench(url)
    writer = Writer(url)
    writer.start()
    for number in range(1, RUNS + 1):
        time.sleep(3)
        names = [f"{PARENT}-{number}a", f"{PARENT}-{number}b"]
        acknowledged = len(writer.times)
        printed = pgfork("fork", PARENT, *names)
        sent = writer.sent
        if number == 1:
            failed += bool(cut_off(names, urls(printed, password)[0]))
        problems, last = examine(names, printed, acknowledged, sent)
        print("PASS" if not problems else "FAIL", f"run {number}: 1 to {last} without a gap, {acknowledged} acknowledged "
              f"before and {sent} sent after; the same on disk", *problems, flush=True)
        failed += bool(problems)
        pgfork("delete", *names)

    writer.running = False
    load.terminate()
    load.wait()
    writer.join()
    pgfork("sleep", PARENT)
    printed = pgfork("fork", PARENT, f"{PARENT}-z")
    problems, last = examine([f"{PARENT}-z"], printed, len(writer.times), writer.sent)
    if branches()[PARENT]["state"] != "asleep":
        problems.append("the parent woke up")
    print("PASS" if not problems else "FAIL", f"a branch of the sleeping parent: 1 to {last}; the same on disk", *problems)
    failed += bool(problems)
    print("PASS" if not failed else "FAIL", f"{RUNS} runs with two branches each, and one from a sleeping parent")
finally:
    end()
sys.exit(bool(failed))
