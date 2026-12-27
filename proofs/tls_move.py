#!/usr/bin/env python3
"""Check a report and its next write over proxy TLS 1.3.

Set PGFORK_TLS_URL to an existing test branch URL and PGSSLROOTCERT to its CA.
Use --branch NAME to require a real move, or --local to exercise TLS without a move.
"""

import argparse, os, re, secrets, time
from urllib.parse import unquote, urlsplit

from pg import branches, pgfork
from reports import Psql


def trial(url, branch, long_report=False):
    # Keep the password out of argv and prevent URL options from weakening the TLS checks.
    target = url._replace(netloc=url.netloc.rsplit("@", 1)[-1], query="", fragment="").geturl()
    login = {}
    if url.username:
        login["PGUSER"] = unquote(url.username)
    if url.password:
        login["PGPASSWORD"] = unquote(url.password)
    session = Psql(target, "tls", **login, PGSSLMODE="verify-full", PGGSSENCMODE="disable",
                   PGSSLMINPROTOCOLVERSION="TLSv1.3", PGSSLMAXPROTOCOLVERSION="TLSv1.3", PGCONNECT_TIMEOUT="10")
    with session.process:
        if session.ask("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid();") != ["f"]:
            raise SystemExit("FAIL expected TLS to end at pgfork")
        pid, marker = session.pid, "tls_" + secrets.token_hex(6)
        prefix = f"SELECT /* {marker} */"
        pause = (30 if long_report else 10) if branch else 0.2
        session.begin(f"{prefix} i, repeat('x', 128), CASE WHEN i = 512 THEN pg_sleep({pause}) END "
                      "FROM generate_series(1, 1024) i;")
        if branch:
            time.sleep(0.2)
            said = pgfork("move", branch, pid)
            if not re.search(rf"^moved\s+pid {pid}\s+running\s+\d+ s\s+{re.escape(prefix)}", said, re.M):
                raise SystemExit(f"FAIL no confirmed move of the report on pid {pid}")
        if session.rest() != [f"{i}|{'x' * 128}|" for i in range(1, 1025)]:
            raise SystemExit("FAIL report rows differ")
        if session.ask("INSERT INTO mine VALUES (pg_backend_pid()::text) RETURNING who;") != [str(pid)]:
            raise SystemExit("FAIL next INSERT did not run on the original backend")
        action = "moved" if branch else "local only, no move"
        print(f"PASS proxy TLS 1.3 ({action}), 1024 exact rows and next INSERT on original pid {pid}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--local", action="store_true")
    mode.add_argument("--branch", metavar="NAME", type=str.strip)
    parser.add_argument("--long-report", action="store_true", help="allow 30 seconds for a cross-worker move")
    args = parser.parse_args()
    if args.long_report and not args.branch:
        parser.error("--long-report requires --branch")
    url = urlsplit(os.environ.pop("PGFORK_TLS_URL", ""))
    if not (url.scheme in ("postgres", "postgresql") and url.hostname and url.port and os.getenv("PGSSLROOTCERT")):
        parser.error("set PGFORK_TLS_URL with host and port, and PGSSLROOTCERT")
    if not args.local and (not args.branch or branches().get(args.branch, {}).get("port") != url.port):
        parser.error("supply the branch that owns this port")
    trial(url, args.branch, args.long_report)
