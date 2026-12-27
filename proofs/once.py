#!/usr/bin/env python3
"""Does each report count once, however close its end is to the moment of the move?

usage: once.py [ROUNDS]      (60 unless given)

In each round 40 reports end one shortly after the other, and `pgfork move` cancels them in the middle of that. There are
three kinds of rounds, in turn:

waits    The reports only wait.
writes   They hide a write in a function that is declared STABLE. One such function writes at its end. One catches the
         cancel and only claims to have written. One ends in an error, but if it is cancelled, it writes. Whoever is told
         "done" must find the write in the live database, and whoever is told of an error must not. A connection that is
         closed without a word says neither.
catches  They catch the cancel and answer something else, which their clients must never hear.
"""

import collections, re, sys, threading, time

from pg import Pg, begin, end, hardware
from reports import NAME, database, move

ROUNDS, CLIENTS, ROWS = int((sys.argv + ["60"])[1]), 40, 50
KINDS, WRITERS = ("waits", "writes", "catches"), ("hides", "lies", "fails")


class Client:
    """One session, by a socket of its own: half of them ask as psql does, half as the drivers of Java and Python do."""

    def __init__(self, number):
        self.number, self.writer = number, WRITERS[number // 2 % 3]
        self.connect()

    def connect(self):
        self.session = Pg(url)
        self.pid = self.session.value("SELECT pg_backend_pid()")

    def report(self, round_, wait, kind):
        """Says how it ended: "done", "failed" as it should have, "not kept", or what was wrong with it."""
        writer = f"{self.writer}({round_}, {self.number}, {wait})"
        last = {"waits": f"pg_sleep({wait})", "writes": writer, "catches": f"catches({wait})"}[kind]
        sql = f"SELECT g, repeat('x', 200), CASE g WHEN {ROWS} THEN {last}::text END FROM generate_series(1, {ROWS}) g"
        fails, right = last.startswith("fails"), [[str(g), "x" * 200, None] for g in range(1, ROWS)]
        if not fails:
            right.append([str(ROWS), "x" * 200, "" if kind == "waits" else "1"])
        session, body = self.session, sql.encode() + b"\0"
        if extended := self.number % 2:
            for one, words in (b"P", b"\0" + body + b"\0\0"), (b"B", bytes(8)), (b"D", b"P\0"), (b"E", bytes(5)), (b"S", b""):
                session._send(one, words)
        else:
            session._send(b"Q", body)
        came, rows, error = "", [], b""
        while not came.endswith("Z"):
            one, body = session.message()
            came += one.decode()
            if one == b"D":
                rows.append(session._row(body))
            if one == b"E":
                error = body
                if b"SFATAL\0" in body and b"\0C40001\0" in body and "C" not in came:
                    self.connect()
                    return "not kept"
        whole = ("12" if extended else "") + "T" + "D" * len(right) + ("EZ" if fails else "CZ")
        if (came, rows, b"\0CP0001\0" in error) != (whole, right, fails):
            return f"a wrong answer: {came}, which ends with {error or rows[-1:]}"
        if (home := session.value("SELECT pg_backend_pid()")) != self.pid:
            return f"its next statement ran in session {home}, not in {self.pid}"
        return "failed" if fails else "done"


failed = 0
print(hardware())
begin()
try:
    url = database()
    session = Pg(url)
    session.query("CREATE TABLE done (round int, client int)")
    session.query("""CREATE FUNCTION writes(r int, c int) RETURNS int LANGUAGE sql
                     AS 'INSERT INTO done VALUES (r, c) RETURNING 1'""")
    session.query("""CREATE FUNCTION hides(r int, c int, wait float) RETURNS int LANGUAGE plpgsql STABLE
                     AS $$ BEGIN PERFORM pg_sleep(wait); RETURN writes(r, c); END $$""")
    session.query("""CREATE FUNCTION lies(r int, c int, wait float) RETURNS int LANGUAGE plpgsql STABLE
                     AS $$ BEGIN RETURN hides(r, c, wait); EXCEPTION WHEN query_canceled THEN RETURN 1; END $$""")
    session.query("""CREATE FUNCTION fails(r int, c int, wait float) RETURNS int LANGUAGE plpgsql STABLE
                     AS $$ BEGIN PERFORM pg_sleep(wait); RAISE 'as it should';
                           EXCEPTION WHEN query_canceled THEN RETURN writes(r, c); END $$""")
    session.query("""CREATE FUNCTION catches(wait float) RETURNS int LANGUAGE plpgsql STABLE
                     AS $$ BEGIN PERFORM pg_sleep(wait); RETURN 1; EXCEPTION WHEN query_canceled THEN RETURN 0; END $$""")
    clients = [Client(number) for number in range(CLIENTS)]
    outcomes, told, unknown, problems, fates = collections.Counter(), set(), set(), [], collections.Counter()
    middle, step = 1.2, 0.5
    for round_ in range(ROUNDS):
        kind = KINDS[round_ % 3]

        def one(client):
            try:
                outcome = client.report(round_, middle + 0.4 * (client.number / CLIENTS - 0.5), kind)
            except ConnectionError:
                outcome = "closed"
                client.connect()
            except Exception as error:
                outcome = repr(error)
            outcomes[outcome] += 1
            if kind == "writes" and outcome in ("done", "closed"):
                (told if outcome == "done" else unknown).add((str(round_), str(client.number)))
            elif outcome not in (("failed", "not kept") if kind == "writes" else ("done",)):
                problems.append(f"round {round_}, client {client.number}: {outcome}")

        threads = [threading.Thread(target=one, args=(client,)) for client in clients]
        for thread in threads:
            thread.start()
        time.sleep(0.1)
        said = move("--older-than", 0)[1]
        for thread in threads:
            thread.join()
        moved = said.count("moved ")
        fates.update({"moved": moved, kind: moved})
        # Brings the moment of the move into the middle of the reports' ends, and keeps it there.
        middle, step = min(max(middle + (step if moved < CLIENTS / 2 else -step), 0.3), 6), max(step * 0.8, 0.05)
    rows = session.query("SELECT round, client FROM done")
    live = {tuple(row) for row in rows}
    if not told <= live <= told | unknown or len(rows) != len(live):
        wrong = f"told but not there: {told - live}; there but not told: {live - told - unknown}"
        problems.append(f"{wrong}; {len(rows)} rows")
    # Only whoever lies has said "done" without having written.
    if silent := {one for one in unknown - live if WRITERS[int(one[1]) // 2 % 3] != "lies"}:
        problems.append(f"closed without a word, although nothing was kept: {silent}")
    if (counted := sum(outcomes.values())) != ROUNDS * CLIENTS:
        problems.append(f"only {counted} of the reports had an outcome")
    if not all(fates[kind] for kind in KINDS):
        problems.append("nothing of one kind has moved, so this proves little: give it more rounds")
    print("PASS" if not problems else "FAIL", f"{ROUNDS * CLIENTS} reports, {fates['moved']} of them moved, had one outcome each")
    print(f"     {fates['catches']} of these had caught the cancel, and their clients got the right answer all the same")
    print(f"     {len(told)} clients were told that their hidden write is done, and the live database has all of these")
    print(f"     {outcomes['not kept'] + outcomes['failed']} were told of an error, and it has none of these")
    print(f"     {len(unknown)} connections were closed without a word, and it has {len(live & unknown)} of these")
    for problem in problems[:20]:
        print("FAIL", problem)
    failed = len(problems)
finally:
    end()
sys.exit(bool(failed))
