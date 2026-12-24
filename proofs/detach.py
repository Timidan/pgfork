#!/usr/bin/env python3
"""Does a branch stop being its parent when the parent replicates and archives?

usage: detach.py

The parent gets everything that ties a database to others: a subscription with its slot, a second slot, a synchronous
standby that never answers, a WAL archive and a prepared transaction. A branch must be free of all of it, both when it
is forked now and when it starts from history, and the parent must still have it.
"""

import sys, time

from pg import Pg, begin, branches, end, hardware, pgfork, run, urls

NAME = "proof-detach"
STATE = """SELECT (SELECT count(*) FROM pg_replication_slots WHERE slot_name <> 'pg_conflict_detection'),
                  (SELECT count(*) FROM pg_subscription WHERE subenabled OR subslotname IS NOT NULL),
                  (SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'walsender'),
                  current_setting('synchronous_standby_names'), current_setting('archive_command')"""


def sessions(url):
    return Pg(url), Pg(url.removesuffix("postgres") + "source")


def arrives(source, target, number):
    """Whether a row written to the source database reaches the subscriber within 5 s."""
    source.query("SET synchronous_commit = local")
    source.query(f"INSERT INTO items VALUES ({number})")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if target.value(f"SELECT count(*) FROM items WHERE n = {number}") == "1":
            return True
        time.sleep(0.1)
    return False


print(hardware())
begin()
url = urls(pgfork("create", NAME, "--memory", "512M", "--idle", 0))[0]
password, failed = url.split(":")[2].split("@")[0], 0
try:
    main = Pg(url)
    for setting in ("wal_level = logical", "max_prepared_transactions = 5", "archive_mode = on",
                    "archive_command = 'cp %p /tmp/archive/%f'"):
        main.query(f"ALTER SYSTEM SET {setting}")
    main.query("COPY (SELECT 1) TO PROGRAM 'mkdir -p /tmp/archive'")
    main.query("CREATE DATABASE source")
    machine = branches()[NAME]["machine"]
    run("vx", "machine", "stop", machine, "--wait")
    run("vx", "machine", "start", machine, "--wait")
    time.sleep(3)
    main, source = sessions(url)
    source.query("CREATE TABLE items (n int PRIMARY KEY)")
    source.query("CREATE PUBLICATION everything FOR ALL TABLES")
    source.query("SELECT pg_create_logical_replication_slot('feed', 'pgoutput')")
    main.query("SELECT pg_create_physical_replication_slot('standby', true)")
    main.query("CREATE TABLE items (n int PRIMARY KEY)")
    main.query("""CREATE SUBSCRIPTION feed CONNECTION 'host=/var/run/postgresql dbname=source user=postgres'
                  PUBLICATION everything WITH (create_slot = false, slot_name = 'feed', copy_data = false)""")
    works = arrives(source, main, 1)
    main.query("BEGIN")
    main.query("INSERT INTO items VALUES (-1)")
    main.query("PREPARE TRANSACTION 'open'")
    main.query("ALTER SYSTEM SET synchronous_standby_names = 'nobody'")
    main.query("SELECT pg_reload_conf()")
    time.sleep(1)
    tied = main.query(STATE)[0]
    print("the parent:", tied, "and its subscription works" if works else "but its subscription does NOT work")
    failed += not works or tied[:3] != ["2", "1", "1"]
    pgfork("history", NAME, "10s")
    time.sleep(15)
    for name, how in ("proof-now", []), ("proof-then", ["--at", "0s"]):
        printed = pgfork("fork", NAME, name, *how)
        branch, copied = sessions(urls(printed, password)[0])
        state, problems = branch.query(STATE)[0], []
        if state != ["0", "0", "0", "", "/bin/true"]:
            problems.append(f"still tied to others: {state}")
        if "1 prepared transactions came along" not in printed:
            problems.append("no warning about the prepared transaction")
        began = time.monotonic()
        # With the parent's settings this commit would wait for ever.
        branch.query("CREATE TABLE own AS SELECT 1")
        took = time.monotonic() - began
        if arrives(copied, branch, 100):
            problems.append("its subscription still runs")
        print("PASS" if not problems else "FAIL", f"{name}: {state}, a commit took {took:.2f} s", *problems, flush=True)
        failed += bool(problems)
    if main.query(STATE)[0] != tied or not arrives(source, main, 2):
        print("FAIL the parent lost something:", main.query(STATE)[0])
        failed += 1
    else:
        print("PASS the parent still has all of it, and its subscription still works")
finally:
    end()
sys.exit(bool(failed))
