#!/usr/bin/env python3
"""Does a branch sleep under open sessions, and does the next query wake it where it left off?

usage: sessions.py [SECONDS_ASLEEP]      (60 unless given)
"""

import sys, threading, time

from pg import Pg, available_mb, begin, branches, end, hardware, pgfork, urls

ASLEEP = int((sys.argv + ["60"])[1])


def check(name, passed, detail=""):
    print("PASS" if passed else "FAIL", name, detail, flush=True)
    failed.append(name) if not passed else None


failed = []
print(hardware())
begin()
url = urls(pgfork("create", "proof-sleep", "--memory", "1G", "--idle", 0))[0]
try:
    a, b = Pg(url), Pg(url)
    b.query("LISTEN wake")
    a.query("CREATE TEMP TABLE t AS SELECT 42 AS n")
    a.query("PREPARE p AS SELECT n FROM t ORDER BY n")
    a.query("BEGIN")
    a.query("INSERT INTO t VALUES (43)")
    same = "SELECT pg_backend_pid(), pg_current_xact_id()"
    before, memory = a.query(same), available_mb()
    pgfork("sleep", "proof-sleep")
    freed = available_mb() - memory
    time.sleep(ASLEEP)
    branch = branches()["proof-sleep"]
    check("the branch slept with its sessions open", branch["state"] == "asleep" and branch["sessions"] == 2,
          f"({branch['sessions']} sessions, {ASLEEP} s asleep, {freed} MB given back)")

    began = time.monotonic()
    rows = a.query("EXECUTE p")
    took = time.monotonic() - began
    check("the next query woke it", rows == [["42"], ["43"]], f"(answered after {took:.2f} s)")
    check("same server process, same open transaction", a.query(same) == before)
    a.query("COMMIT")
    a.query("NOTIFY wake, 'hello'")
    kind, body = b.message(timeout=30)
    check("the listening session got its notification without sending anything", kind == b"A" and b"hello" in body)

    pgfork("sleep", "proof-sleep")
    layers, answers = branches()["proof-sleep"]["layers"], []

    def client():
        began = time.monotonic()
        answers.append((Pg(url).value("SELECT 1"), time.monotonic() - began))

    clients = [threading.Thread(target=client) for _ in range(50)]
    for one in clients:
        one.start()
    for one in clients:
        one.join()
    woke = branches()["proof-sleep"]
    check("50 new clients at once were all answered", len(answers) == 50 and all(value == "1" for value, _ in answers),
          f"(the slowest after {max(took for _, took in answers):.2f} s, layers {layers} to {woke['layers']})")

    url = urls(pgfork("create", "proof-idle", "--memory", "512M", "--idle", 10))[0]
    session = Pg(url)
    began = time.monotonic()
    session.query("SELECT pg_sleep(25)")
    check("a long query isn't put to sleep", 24 < time.monotonic() - began < 27, f"({time.monotonic() - began:.1f} s)")
    session.query("SET application_name = 'still here'")
    deadline = time.monotonic() + 40
    while branches()["proof-idle"]["state"] != "asleep" and time.monotonic() < deadline:
        time.sleep(1)
    check("a silent branch goes to sleep by itself", branches()["proof-idle"]["state"] == "asleep")
    check("and its session is still there", session.value("SHOW application_name") == "still here")
finally:
    end()
sys.exit(bool(failed))
