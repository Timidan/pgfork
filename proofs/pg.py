"""What the proofs share: a small Postgres client on a plain socket, and pgfork's commands."""

import base64, hashlib, hmac, json, os, re, select, socket, struct, subprocess, sys, threading, time
from urllib.parse import unquote, urlparse

PGFORK = os.environ.get("PGFORK", "pgfork")


class Pg:
    """One session. A plain socket, because a proof must see bytes that arrive unasked."""

    def __init__(self, url, timeout=60):
        self.url, self.timeout, self.buf = urlparse(url), timeout, b""
        self.sock = socket.create_connection((self.url.hostname, self.url.port), timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        user, database = self.url.username, self.url.path[1:] or "postgres"
        self._send(b"", struct.pack("!I", 196608) + f"user\0{user}\0database\0{database}\0\0".encode())
        self._ready()

    def query(self, sql):
        self._send(b"Q", sql.encode() + b"\0")
        return self._ready()

    def value(self, sql):
        return self.query(sql)[0][0]

    def message(self, timeout=None):
        while len(self.buf) < 5 or len(self.buf) < 1 + struct.unpack("!I", self.buf[1:5])[0]:
            if not select.select([self.sock], [], [], timeout or self.timeout)[0]:
                raise TimeoutError(f"nothing came for {timeout or self.timeout} s")
            data = self.sock.recv(65536)
            if not data:
                raise ConnectionError("the server closed the connection")
            self.buf += data
        end = 1 + struct.unpack("!I", self.buf[1:5])[0]
        kind, body, self.buf = self.buf[:1], self.buf[5:end], self.buf[end:]
        return kind, body

    def _send(self, kind, body):
        self.sock.sendall(kind + struct.pack("!I", len(body) + 4) + body)

    def _ready(self):
        rows, error = [], None
        while True:
            kind, body = self.message()
            if kind == b"E":
                error = " ".join(field[1:].decode() for field in body.split(b"\0") if field[:1] in b"CM" and field)
                if body.startswith(b"SFATAL"):
                    raise ConnectionError(error)
            elif kind == b"R":
                self._authenticate(struct.unpack("!I", body[:4])[0], body[4:])
            elif kind == b"D":
                rows.append(self._row(body))
            elif kind == b"Z":
                if error:
                    raise RuntimeError(error)
                return rows

    @staticmethod
    def _row(body):
        row, at = [], 2
        for _ in range(struct.unpack("!H", body[:2])[0]):
            size = struct.unpack("!i", body[at : at + 4])[0]
            row.append(None if size < 0 else body[at + 4 : at + 4 + size].decode())
            at += 4 + max(size, 0)
        return row

    def _authenticate(self, step, body):
        def sign(key, text):
            return hmac.new(key, text, hashlib.sha256).digest()

        if step == 10:
            self.first = "n=,r=" + base64.b64encode(os.urandom(18)).decode()
            message = ("n,," + self.first).encode()
            self._send(b"p", b"SCRAM-SHA-256\0" + struct.pack("!I", len(message)) + message)
        elif step == 11:
            said = dict(part.split("=", 1) for part in body.decode().split(","))
            password = unquote(self.url.password or "").encode()
            salted = hashlib.pbkdf2_hmac("sha256", password, base64.b64decode(said["s"]), int(said["i"]))
            key, last = sign(salted, b"Client Key"), "c=biws,r=" + said["r"]
            signature = sign(hashlib.sha256(key).digest(), f"{self.first},{body.decode()},{last}".encode())
            proof = base64.b64encode(bytes(a ^ b for a, b in zip(key, signature))).decode()
            self._send(b"p", f"{last},p={proof}".encode())
        elif step not in (0, 12):
            raise RuntimeError(f"the server asks for a sign-in this client doesn't know ({step})")


class Writer(threading.Thread):
    """Writes 1, 2, 3 and so on, each in a transaction of its own, and keeps the time each was acknowledged."""

    ROWS = "SELECT count(*), min(n), max(n) FROM numbers"

    def __init__(self, url, pause=0.0):
        super().__init__(daemon=True)
        self.session, self.sent, self.times, self.pause, self.running = Pg(url), 0, [], pause, True
        self.session.query("CREATE TABLE numbers (n bigint PRIMARY KEY, t timestamptz DEFAULT clock_timestamp())")

    def run(self):
        while self.running:
            self.sent += 1
            self.session.query(f"INSERT INTO numbers VALUES ({self.sent})")
            self.times.append(time.monotonic())
            time.sleep(self.pause)

    def longest_gap(self, since, until):
        times = [t for t in self.times if since - 0.05 <= t <= until]
        return max(b - a for a, b in zip(times, times[1:]))


def libpq(url, **settings):
    """Keep generated passwords out of process arguments and command errors."""
    parsed = urlparse(url)
    env = {**os.environ, **settings}
    if parsed.password is not None:
        env["PGPASSWORD"] = unquote(parsed.password)
        address = parsed.netloc.rsplit("@", 1)[1]
        url = parsed._replace(netloc=f"{parsed.username}@{address}").geturl()
    return url, env


def fill(url, scale):
    """Makes pgbench's tables."""
    target, env = libpq(url)
    subprocess.run(["pgbench", "-i", "-q", "-s", str(scale), target], env=env, check=True, capture_output=True)


def pgbench(url, *how):
    """Runs pgbench against its tables until it is told to end."""
    target, env = libpq(url)
    return subprocess.Popen(["pgbench", *(how or ("-c", "4", "-j", "2")), "-T", "86400", target],
                            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def damage(session):
    """What is wrong with the tables of a branch, by Postgres's own checks and by pgbench's sums."""
    problems = []
    # pgbench adds the same amounts to all of these in one transaction, so they differ if any of it is lost.
    if session.value("""SELECT (SELECT sum(abalance) FROM pgbench_accounts) = (SELECT sum(bbalance) FROM pgbench_branches)
                        AND (SELECT sum(tbalance) FROM pgbench_tellers) = (SELECT sum(delta) FROM pgbench_history)
                        AND (SELECT sum(abalance) FROM pgbench_accounts) = (SELECT sum(delta) FROM pgbench_history)
                     """) != "t":
        problems.append("pgbench's totals don't match")
    session.query("CREATE EXTENSION IF NOT EXISTS amcheck")
    if session.value("""SELECT count(*) FROM pg_class c, LATERAL verify_heapam(c.oid)
                        WHERE c.relname IN ('numbers', 'pgbench_accounts', 'pgbench_history')""") != "0":
        problems.append("damaged table pages")
    session.query("SELECT bt_index_check('numbers_pkey', true), bt_index_check('pgbench_accounts_pkey', true)")
    return problems


def run(*words):
    done = subprocess.run(words, capture_output=True, text=True)
    if done.returncode:
        raise RuntimeError(f"{' '.join(words)}\n{done.stdout}{done.stderr}".strip())
    return done.stdout


MADE = set()


def pgfork(*words):
    if words[0] in ("create", "fork"):
        MADE.update(word for word in words if str(word).startswith("proof-"))
    return run(PGFORK, *map(str, words))


def urls(text, password=None):
    """The connection strings in what pgfork printed, with the password put back where it left it out."""
    found = [urlparse(url) for url in re.findall(r"postgres(?:ql)?://\S+", text)]
    return [
        f"postgres://{url.username}:{url.password or password}@{url.hostname}:{url.port}{url.path}" for url in found
    ]


def branches():
    return {branch["name"]: branch for branch in json.loads(pgfork("list", "--json"))["branches"]}


def begin():
    """The proofs call their branches proof-…, so nobody else's may have such a name."""
    try:
        existing = branches()
    except FileNotFoundError:
        sys.exit(f"Cannot find {PGFORK}. Install pgfork and add it to PATH, or set PGFORK to its path.")
    except RuntimeError as error:
        sys.exit(str(error))
    if there := [name for name in existing if name.startswith("proof-")]:
        sys.exit(f"these branches are in the way, and may be yours: {', '.join(there)}")


def end():
    """Deletes the branches that this proof has made, and no others."""
    if there := MADE & branches().keys():
        pgfork("delete", *there)


def available_mb():
    with open("/proc/meminfo") as info:
        return int(re.search(r"MemAvailable:\s+(\d+)", info.read())[1]) // 1024


def hardware():
    with open("/proc/cpuinfo") as info:
        cpu = re.search(r"model name\s*: (.+)", info.read())[1]
    with open("/proc/meminfo") as info:
        memory = int(re.search(r"MemTotal:\s+(\d+)", info.read())[1]) / 2**20
    return f"{cpu}, {os.cpu_count()} cores, {memory:.1f} GiB, {time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime())}"
