#!/usr/bin/env python3
"""Does `pgfork move` leave alone what it can't move safely, and say why?

usage: stay.py [SESSIONS] [--long-report]      (200 unless given)

Real clients run every kind of thing that must stay, all at the same time and next to three reports that do move.
"""

import argparse, os, re, signal, struct, subprocess, sys, threading, time
from urllib.parse import quote, urlparse

from pg import Pg, begin, branches, end, hardware, libpq, run
from reports import NAME, Psql, database, move, pg_dump

SLEEP = 9
NAP = f"SELECT pg_sleep({SLEEP});"
BLOCK, WRITES = "in a transaction that may still write", "has written something, or holds or waits for a lock"
NOT_ONE = "not a single SELECT or COPY"
NO_PLAIN_STREAM = "its connection uses end-to-end encryption or bypasses pgfork"
PLAIN = {"PGSSLMODE": "disable"}
# What each runs, and what pgfork must say about it.
KINDS = {
    "encrypted": (NAP, NO_PLAIN_STREAM),
    "not through pgfork": (NAP, NO_PLAIN_STREAM),
    "in a database with foreign tables": (NAP, "foreign tables"),
    "in a database with such a cast": (NAP, "a cast, a domain or a comparison"),
    "in a database with such a domain": (NAP, "a cast, a domain or a comparison"),
    "in a database with such a comparison": (NAP, "a cast, a domain or a comparison"),
    "in capitals in a Turkish database": (f"SELECT PG_SLEEP({SLEEP}), GEN_RANDOM_UUID();", "it uses gen_random_uuid"),
    "in Greek in that database": ("SELECT public.Σ(1);", "it uses Σ"),
    "with such letters in an old encoding": (f"SELECT 'é', pg_sleep({SLEEP});", "it has letters outside ASCII"),
    "in a transaction": (f"BEGIN; {NAP} COMMIT;", BLOCK),
    "in one for reading": (f"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT id FROM t WHERE id = 3; {NAP} COMMIT;", BLOCK),
    "in one that shares its view": (f"BEGIN; SELECT pg_export_snapshot(); {NAP} COMMIT;", BLOCK),
    "idle in one": (f"BEGIN; SELECT 1;\n\\! sleep {SLEEP}\nCOMMIT;", BLOCK),
    "two requests at once": (f"\\startpipeline\nSELECT pg_sleep({SLEEP}) \\bind \\sendpipeline\n\\syncpipeline\n"
                             "SELECT 1 \\bind \\sendpipeline\n\\endpipeline", BLOCK),
    "forgets its statement": (f"SELECT pg_sleep({SLEEP}) \\parse one\n\\startpipeline\n\\bind_named one \\sendpipeline\n"
                              "\\close_prepared one\n\\endpipeline", BLOCK),
    "has written": (f"BEGIN; INSERT INTO log VALUES ('stay', 1); {NAP} COMMIT;", WRITES),
    "changes a row": (f"UPDATE t SET pad = pad WHERE id = 1 AND pg_sleep({SLEEP}) IS NOT NULL;", WRITES),
    "locks a row": (f"SELECT pg_sleep({SLEEP}) FROM t WHERE id = 2 FOR UPDATE;", WRITES),
    "makes a table": (f"SELECT 1 AS i INTO TEMP made FROM pg_sleep({SLEEP});", WRITES),
    "holds a lock": (f"BEGIN; LOCK TABLE locked; {NAP} COMMIT;", WRITES),
    "waits for that lock": ("\\! sleep 1\nTABLE locked;", WRITES),
    "holds an advisory lock": (f"SELECT pg_advisory_lock(1); {NAP}", WRITES),
    "has a replication slot": (f"SELECT count(pg_create_physical_replication_slot('s', true, true)); {NAP}", "replication slot"),
    "is serializable": (f"SET default_transaction_isolation = serializable; {NAP}", "serializable"),
    "may not be idle for long": (f"SET idle_session_timeout = '1h'; {NAP}", "idle_session_timeout"),
    "copies to a file": (f"COPY (SELECT pg_sleep({SLEEP})) TO '/tmp/nap';", "does not copy to its client"),
    "copies to a program": (f"COPY (SELECT pg_sleep({SLEEP})) TO PROGRAM 'cat > /dev/null';", "does not copy to its client"),
    "does so in the guise of a pg_dump": ("SET restrict_nonsystem_relation_kind = 'view, foreign-table';\n"
                                          "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; SELECT 1;\n"
                                          f"COPY (SELECT pg_sleep({SLEEP})) TO '/tmp/nap'; COMMIT;", "does not copy to its client"),
    "is being planned": ("SELECT plans();", "still being planned"),
    "DO": (f"DO $$ BEGIN PERFORM pg_sleep({SLEEP}); END $$;", NOT_ONE),
    "CALL": ("CALL naps();", NOT_ONE),
    "CALL behind a comment in a comment": ("/* /* */ SELECT */ CALL naps();", NOT_ONE),
    "EXPLAIN ANALYZE": (f"EXPLAIN ANALYZE {NAP}", NOT_ONE),
    "several statements": (f"SELECT 1\\; {NAP}", NOT_ONE),
    "calls what may write": ("SELECT late(1);", "it uses late"),
    "the same after 3000 letters": (f"SELECT /* {'x' * 3000} */ late(1);", "it uses late"),
    "the same in a view": ("TABLE view;", "it uses late"),
    "the same in a row policy": ("SET ROLE reader; TABLE guarded;", "it uses late"),
    "the same in an operator": ("SELECT 1 === 1;", "it uses ==="),
    "the same in a view's operator": ("TABLE compared;", "it uses same"),
    "the same in an aggregate": ("SELECT total(1);", "it uses total"),
    "the same in a view's aggregate": ("TABLE totals;", "it uses total"),
    "the same by default": ("SELECT harmless();", "it uses harmless"),
    "the same in Unicode escapes": ('SELECT U&"l\\0061te"(1);', "it uses a name in Unicode escapes"),
    "the same with a quote in its name": ('SELECT "l""ate"(1);', 'it uses l"ate'),
    "the same with a name that Postgres cuts": (f"SELECT {'late' * 20}(1);", f"it uses {'late' * 15}lat"),
    "draws a number": (f"SELECT pg_sleep({SLEEP}), nextval('numbers');", "it uses nextval"),
    "draws at random": (f"SELECT pg_sleep({SLEEP}), gen_random_uuid();", "it uses gen_random_uuid"),
    "asks for its ID": (f"SELECT pg_sleep({SLEEP}), txid_current();", "it uses txid_current"),
    "looks at this server": (f"SELECT count(*) FROM pg_stat_activity, pg_sleep({SLEEP});", "it uses pg_stat_get_activity"),
}
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("sessions", type=int, nargs="?", default=200)
parser.add_argument("--long-report", action="store_true", help="pace only the eligible reports over 30 seconds")
args = parser.parse_args()
if args.sessions < 1:
    parser.error("supply a positive session count")
if r"\startpipeline" not in run("psql", "--help=commands"):
    parser.error("the pipeline cases require psql 18 or newer")
ROUNDS = -(-args.sessions // len(KINDS))
# Leave room for multi-database checks, snapshots and copy startup on busy CI runners.
REPORT = 30 if args.long_report else 16


class Client(threading.Thread):
    """A psql that runs one of them."""

    def __init__(self, kind, url, **settings):
        super().__init__(daemon=True)
        self.kind, self.pid, self.said, self.took = kind, None, None, 0
        target, env = libpq(url, **(PLAIN | settings))
        self.process = subprocess.Popen(["psql", "-XAtq", target], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        stderr=subprocess.STDOUT, text=True, env=env)
        self.process.stdin.write("SELECT pg_backend_pid();\n")
        self.process.stdin.flush()

    def run(self):
        began = time.monotonic()
        self.said, _ = self.process.communicate(f"{KINDS[self.kind][0]}\nSELECT 'done';\n")
        self.took = time.monotonic() - began

    def fine(self):
        return (self.process.returncode == 0 and self.said and self.said.endswith("done\n")
                and not re.search("ERROR|FATAL|error:", self.said))


def fates(*words):
    """What `pgfork move` says about each PID."""
    said = move(*words)[1]
    found = re.findall(r"^(moved|stayed) +pid (\d+) +(?:running +\d+ \w+ +)?(.*)$", said, re.M)
    return {pid: (fate, why) for fate, pid, why in found}, said


def check(passed, *words):
    print("PASS" if passed else "FAIL", *words, flush=True)
    failed.append(words) if not passed else None


failed = []
print(hardware())
begin()
try:
    url = database()
    session, machine = Pg(url), branches()[NAME]
    make = "openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=x -keyout server.key -out server.crt"
    run("vx", "machine", "exec", "--no-terminal", machine["machine"], "--", "su", "postgres", "-c", f"cd $PGDATA && {make}")
    for sql in f"""ALTER SYSTEM SET ssl = on; SELECT pg_reload_conf(); CREATE DATABASE "it's"; CREATE DATABASE far;
                   CREATE SEQUENCE numbers; CREATE TABLE locked (i int); CREATE TABLE guarded AS SELECT 1 AS i;
                   CREATE ROLE reader; GRANT SELECT ON guarded TO reader; ALTER TABLE guarded ENABLE ROW LEVEL SECURITY;
                   CREATE FUNCTION late(i int) RETURNS int LANGUAGE sql AS 'SELECT i FROM pg_sleep({SLEEP})';
                   CREATE FUNCTION same(a int, b int) RETURNS bool LANGUAGE sql AS 'SELECT late(a) = b';
                   CREATE FUNCTION plans() RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT 1 FROM pg_sleep({SLEEP})';
                   CREATE PROCEDURE naps() LANGUAGE sql AS '{NAP.strip(";")}';
                   CREATE OPERATOR === (LEFTARG = int, RIGHTARG = int, FUNCTION = same);
                   CREATE VIEW view AS SELECT late(1); CREATE VIEW compared AS SELECT i === 1 FROM generate_series(1, 1) i;
                   CREATE FUNCTION adds(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT late(b)';
                   CREATE AGGREGATE total(int) (SFUNC = adds, STYPE = int);
                   CREATE VIEW totals AS SELECT total(i) FROM generate_series(1, 1) i;
                   CREATE FUNCTION harmless(i int DEFAULT late(1)) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT i';
                   CREATE FUNCTION g() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN END';
                   CREATE FUNCTION "l""ate"(i int) RETURNS int LANGUAGE sql AS 'SELECT late(i)';
                   CREATE FUNCTION {'late' * 20}(i int) RETURNS int LANGUAGE sql AS 'SELECT late(i)';
                   CREATE DATABASE casts; CREATE DATABASE domains; CREATE DATABASE comparisons;
                   CREATE DATABASE turkish TEMPLATE template0 LOCALE_PROVIDER icu ICU_LOCALE 'tr' LOCALE 'C.UTF-8' ENCODING 'UTF8';
                   CREATE DATABASE latin TEMPLATE template0 LOCALE 'C' ENCODING 'LATIN1';
                   CREATE POLICY late ON guarded USING (late(i) = i)""".split(";"):
        session.query(sql)
    path = urlparse(url).path
    beside = lambda name: url.removesuffix(path) + "/" + quote(name)
    Pg(beside("far")).query("""CREATE EXTENSION postgres_fdw; CREATE SERVER s FOREIGN DATA WRAPPER postgres_fdw;
                               CREATE FOREIGN TABLE away (i int) SERVER s""")
    Pg(beside("casts")).query("""CREATE TYPE pair AS (a int, b int);
                                 CREATE FUNCTION first(pair) RETURNS int LANGUAGE sql AS 'SELECT $1.a';
                                 CREATE CAST (pair AS int) WITH FUNCTION first(pair)""")
    Pg(beside("domains")).query("""CREATE FUNCTION fine(int) RETURNS bool LANGUAGE sql AS 'SELECT true';
                                   CREATE DOMAIN good AS int CHECK (fine(value))""")
    Pg(beside("comparisons")).query("""CREATE FUNCTION alike(text, int) RETURNS bool LANGUAGE sql AS 'SELECT true';
                                       CREATE OPERATOR = (LEFTARG = text, RIGHTARG = int, FUNCTION = alike)""")
    Pg(beside("turkish")).query(f"CREATE FUNCTION Σ(i int) RETURNS int LANGUAGE sql AS 'SELECT i FROM pg_sleep({SLEEP})'")
    where = {"not through pgfork": url.replace(urlparse(url).netloc.split("@")[1], machine["address"] + ":5432"),
             "in a database with foreign tables": beside("far"), "in a database with such a cast": beside("casts"),
             "in a database with such a domain": beside("domains"), "in capitals in a Turkish database": beside("turkish"),
             "in a database with such a comparison": beside("comparisons"), "in Greek in that database": beside("turkish"),
             "with such letters in an old encoding": beside("latin")}
    movers = [Psql(url, "one", **PLAIN), Psql(beside("it's"), "two", **PLAIN), Psql(beside("turkish"), "three", **PLAIN)]

    right, moved, wrong, longest = 0, 0, [], (0, "")
    for _ in range(ROUNDS):
        clients = [Client(kind, where.get(kind, url), **({"PGSSLMODE": "require"} if kind == "encrypted" else {}))
                   for kind in KINDS]
        # Wait for every login before starting any timed work, including the slot creation.
        for client in clients:
            client.pid = client.process.stdout.readline().strip()
            if not client.pid.isdigit():
                raise SystemExit(f"FAIL {client.kind} did not connect")
        # One that has sent half of its request is not running anything yet.
        half = Pg(url)
        half.sock.sendall(b"Q" + struct.pack("!I", 14) + b"SELECT")
        for client in clients:
            client.start()
        for mover in movers:
            mover.begin(f"SELECT g, pg_sleep(1) /* é? */ FROM generate_series(1, {REPORT}) g;")
        time.sleep(2.5)
        said, text = fates("--older-than", 0)
        half.sock.sendall(b" 42\0")
        if half._ready() != [["42"]] or half.value("SELECT pg_backend_pid()") in said:
            wrong.append("a half request was not left alone")
        count = sum(said.get(str(mover.pid), ("", ""))[0] == "moved" for mover in movers)
        moved += count
        if count != len(movers):
            wrong.append(f"a report did not move next to them: {text}")
        for mover in movers:
            if mover.rest() != [f"{g}|" for g in range(1, REPORT + 1)]:
                wrong.append("a report that had moved has a wrong answer")
        for client in clients:
            client.join(60)
            fate, why = said.get(client.pid, ("not listed", ""))
            if fate == "stayed" and KINDS[client.kind][1] in why and client.fine():
                right += 1
            else:
                wrong.append(f"{client.kind}: {fate} {why}; it said {client.said!r}")
            if not client.kind.startswith("waits"):
                longest = max(longest, (client.took, client.kind))
    check(not wrong, f"{right} of {ROUNDS * len(KINDS)} sessions of {len(KINDS)} kinds stayed, for the right reason, and "
                     f"ended normally, while {moved} of {len(movers) * ROUNDS} reports next to them moved", *wrong[:5])
    check(longest[0] < SLEEP + 3, f"none was held up: what takes {SLEEP} s took {longest[0]:.1f} s at most ({longest[1]})")

    home = pg_dump()
    target, settings = libpq(url, **PLAIN, LD_LIBRARY_PATH=home)
    # Give both parallel workers a long COPY. With just one big table, the
    # other worker can finish its transaction while we are sampling the PIDs.
    session.query("CREATE TABLE big_second AS TABLE big")
    # The parallel dump has its own process group. Unwind it even on a CI timeout.
    signal.signal(signal.SIGTERM, lambda sig, _: sys.exit(128 + sig))
    plain = subprocess.Popen([f"{home}/pg_dump", target], stdout=subprocess.PIPE, env=settings)
    parallel = subprocess.Popen([f"{home}/pg_dump", "-j", "2", "-Fd", "-f", f"{home}/dump", target],
                                env=settings, start_new_session=True)
    # The plain dump is blocked on its unread pipe. Stop both other clients mid-COPY.
    dumps = "SELECT pid FROM pg_stat_activity WHERE application_name = 'pg_dump' AND backend_xmin IS NOT NULL"
    until = time.monotonic() + 30
    try:
        while len(session.query(f"SELECT pid FROM pg_stat_progress_copy WHERE pid IN ({dumps})")) < 3:
            if time.monotonic() > until:
                sys.exit("FAIL did not observe the plain dump and both parallel workers copying together")
            time.sleep(0.01)
        os.killpg(parallel.pid, signal.SIGSTOP)
        pids = [pid for pid, in session.query(dumps)]
        said, text = fates(*pids)
        os.killpg(parallel.pid, signal.SIGCONT)
        size = len(plain.stdout.read())
        exits = plain.wait(), parallel.wait()
    finally:
        if parallel.poll() is None:
            # Only on failure. These disposable readers can still be stopped.
            os.killpg(parallel.pid, signal.SIGKILL)
            parallel.wait()
        if plain.poll() is None:
            plain.kill()
            plain.wait()
    shared = [pid for pid in pids if "shares its view of the data" in said.get(pid, ("", ""))[1]]
    check(len(pids) == 4 and shared == pids and size > 20_000_000 and exits == (0, 0),
          "a pg_dump and the helpers of a pg_dump -j stayed, and ended normally", *([] if shared == pids else [text]))
finally:
    end()
sys.exit(bool(failed))
