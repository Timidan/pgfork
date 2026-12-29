"""What the proofs of `pgfork move` share: a table that changes all the time, and real clients that run reports on it."""

import atexit, fcntl, os, pty, random, re, shutil, subprocess, tempfile, termios, threading, time

from pg import PGFORK, Pg, branches, libpq, pgfork, urls

NAME = "proof-move"
ROWS = 4000
WORK = "SELECT g, id, v, (SELECT sum(k) FROM generate_series(1, 2700) k WHERE k <> id) FROM generate_series(1, 12) g, t"
# As in long.py, make each scan depend on its sleep, so the planner cannot sleep once per row.
CALM = """SELECT g, id, v FROM generate_series(1, 12) g, LATERAL (SELECT pg_sleep(1.5 + 0 * g) AS slept) s,
          LATERAL (SELECT id, v FROM t WHERE slept IS NOT NULL OFFSET 0) t"""
# Each reads the whole table several times over, so that it can't add up if it mixes two moments. The number is how often,
# and then after how many rows its client reads nothing for 6 seconds. That answer is more than all the buffers on its way
# can hold, so its report has to wait.
REPORTS = {
    "slow client": (8, 1000, "COPY (SELECT g, id, v, repeat('x', 3000) FROM generate_series(1, 8) g, t) TO STDOUT;"),
    "computing": (12, None, f"COPY ({WORK}) TO STDOUT;"),
    "with a parameter": (12, None, f"SELECT * FROM ({CALM}) w WHERE $1 = 1 \\bind 1 \\g"),
    "parallel": (3, None, "SELECT g, id, v, slow(id) FROM t, generate_series(1, 3) g;"),
    "silent": (12, None, f"SELECT g, count(*), sum(v), md5(string_agg(id || ':' || v, ',' ORDER BY id)) FROM ({CALM}) w GROUP BY g;"),
}


def database():
    """A branch with the tables, and its connection string."""
    url = urls(pgfork("create", NAME, "--memory", "1G", "--idle", 0))[0]
    Pg(url).query(f"""
        CREATE TABLE t (id int PRIMARY KEY, v int NOT NULL, n int NOT NULL, pad text);
        INSERT INTO t SELECT i, 0, 0, repeat('p', 100) FROM generate_series(1, {ROWS}) i;
        CREATE TABLE big AS SELECT i AS id, repeat(md5(i::text), 12) AS pad FROM generate_series(1, 60000) i;
        CREATE TABLE log (who text, n int);
        CREATE FUNCTION slow(i int) RETURNS int LANGUAGE plpgsql STABLE PARALLEL SAFE COST 100000
            AS $$ BEGIN PERFORM sum(k) FROM generate_series(1, 6000) k WHERE k <> i; RETURN 1; END $$;
        ANALYZE""")
    return url


class Changer(threading.Thread):
    """Changes two rows at a time, one up and one down: at every moment v adds up to 0 over the whole table."""

    def __init__(self, url):
        super().__init__(daemon=True)
        self.session, self.times, self.quiet, self.running = Pg(url), [], threading.Lock(), True

    def run(self):
        while self.running:
            up, down = random.sample(range(1, ROWS + 1), 2)
            with self.quiet:
                self.session.query(f"""UPDATE t SET v = v + CASE id WHEN {up} THEN 1 ELSE -1 END, n = n + 1
                                       WHERE id IN ({up}, {down})""")
            self.times.append(time.monotonic())
            time.sleep(0.002)


class Psql:
    """A real psql that stays open, and has a temporary table to be known by."""

    def __init__(self, url, who, **settings):
        target, env = libpq(url, **settings)
        self.process, self.told = self.start(["psql", "-XAtq", target], env), 0
        self.pid = int(self.ask(f"""CREATE TEMP TABLE mine AS SELECT '{who}' AS who;
                                    SET max_parallel_workers_per_gather = 2; SET min_parallel_table_scan_size = 0;
                                    SET parallel_setup_cost = 0; SET parallel_tuple_cost = 0;
                                    SELECT pg_backend_pid();""")[0])

    def start(self, command, env):
        return subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                                env=env)

    def begin(self, sql):
        self.process.stdin.write(f"{sql}\n\\echo :end:\n")
        self.process.stdin.flush()

    def rest(self, pause=None):
        """What it prints until then, with a pause after so many rows."""
        lines = []
        for line in self.process.stdout:
            if line == ":end:\n":
                return lines
            lines.append(line[:-1])
            if len(lines) == pause:
                time.sleep(6)
        raise ConnectionError(" ".join(lines[-5:]) or "psql has ended")

    def ask(self, sql):
        self.begin(sql)
        return self.rest()

    def report(self, kind):
        """Runs a report, and then writes a row. Returns what is wrong with either."""
        times, pause, sql = REPORTS[kind]
        self.begin(f"/* {kind} */ {sql}")
        problem = faults(kind, times, self.rest(pause))
        logged = self.ask(f"INSERT INTO log SELECT who, {self.told + 1} FROM mine RETURNING 'logged ' || n;")
        self.told += 1
        return problem or ("" if logged == [f"logged {self.told}"] else f"its next write: {logged}")


class Terminal(Psql):
    """One in a terminal: in a script, Ctrl-C would end psql itself."""

    def start(self, command, env):
        screen, inside = pty.openpty()
        settings = termios.tcgetattr(inside)
        settings[3] &= ~termios.ECHO
        termios.tcsetattr(inside, termios.TCSANOW, settings)
        process = subprocess.Popen([*command, "-n", "-P", "pager=off", "-v", "PROMPT1=", "-v", "PROMPT2="], env=env,
                                   stdin=inside, stdout=inside, stderr=inside, start_new_session=True,
                                   preexec_fn=lambda: fcntl.ioctl(0, termios.TIOCSCTTY, 0))
        os.close(inside)
        process.stdin, process.stdout = open(os.dup(screen), "w"), open(screen)
        return process

    def ctrl_c(self):
        # It also takes away what was typed and not read yet.
        self.process.stdin.write("\x03\\echo :end:\n")
        self.process.stdin.flush()


def faults(kind, times, lines):
    """What is wrong with a report's answer: each time it must have read the same whole table, which adds up to 0."""
    if wrong := [line for line in lines if not line[:1].isdigit()]:
        return " ".join(wrong)
    if kind == "silent":
        seen = {tuple(line.split("|")[1:]) for line in lines}
        return "" if len(lines) == times and len(seen) == 1 and seen.pop()[:2] == (str(ROWS), "0") else f"{lines[:3]}"
    reads = {}
    for line in lines:
        time_, id, v = re.split(r"[|\t]", line, maxsplit=3)[:3]
        reads.setdefault(time_, {})[id] = int(v)
    first = next(iter(reads.values()), {})
    if len(lines) != times * ROWS or len(reads) != times or len(first) != ROWS:
        return f"{len(lines)} rows of {times * ROWS}"
    return "" if all(read == first for read in reads.values()) and not sum(first.values()) else "it mixes two moments"


def pg_dump():
    """A pg_dump as new as the server, taken from the branch's own image, and what it needs to run here."""
    here, machine = tempfile.mkdtemp(prefix="pg_dump-"), branches()[NAME]["machine"]
    atexit.register(shutil.rmtree, here, True)
    files = "-C /usr/lib/postgresql/19/bin pg_dump -C /usr/lib/x86_64-linux-gnu libpq.so.5"
    image = subprocess.run(["vx", "machine", "exec", "--no-terminal", machine, "--", "sh", "-c", f"tar -chf - {files}"],
                           check=True, stdout=subprocess.PIPE).stdout
    subprocess.run(["tar", "-xf", "-", "-C", here], check=True, input=image)
    return here


def move(*words):
    """Runs `pgfork move`. Returns whether it was content, and all that it said."""
    done = subprocess.run([PGFORK, "move", NAME, *map(str, words)], capture_output=True, text=True)
    return done.returncode == 0, done.stdout + done.stderr
