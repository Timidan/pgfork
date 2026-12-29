#!/usr/bin/env python3
"""Apply four more column changes while a PostgreSQL 19 export reads old_total."""

import threading
from concurrent.futures import ThreadPoolExecutor

import migrate as m
from pg import Pg, begin, branches, end, pgfork, urls

m.PAUSE = 0.1
CHANGES = [
    ("DROP COLUMN old_total", "SELECT count(*) FROM information_schema.columns WHERE table_name='orders' AND column_name='old_total'", "0"),
    ("ADD COLUMN note text DEFAULT 'new'", "SELECT note FROM orders WHERE id = 1", "new"),
    ("ALTER COLUMN old_total TYPE bigint", "SELECT pg_typeof(old_total) FROM orders WHERE id = 1", "bigint"),
    ("ALTER COLUMN old_total SET NOT NULL", "SELECT attnotnull FROM pg_attribute WHERE attrelid='orders'::regclass AND attname='old_total'", "t"),
]

begin()
try:
    url = urls(pgfork("create", m.NAME, "--postgres", 19, "--idle", 0))[0]
    for change, query, expected in CHANGES:
        live, client, writer = Pg(url), Pg(url), Pg(url)
        live.query(f"""DROP TABLE IF EXISTS orders;
                       CREATE TABLE orders (id int PRIMARY KEY, old_total int, ticks int DEFAULT 0);
                       INSERT INTO orders SELECT i, i * 17 FROM generate_series(0, {m.ROWS}) i""")
        pid = client.value("SELECT pg_backend_pid()")
        times, started, stop = [], threading.Event(), threading.Event()
        with ThreadPoolExecutor(2) as pool:
            writes = pool.submit(m.write, writer, stop)
            report = pool.submit(m.stream, client, "old_total", times, started)
            try:
                if not started.wait(15):
                    raise SystemExit(f"FAIL {change}: export did not stream")
                pgfork("migrate", m.NAME, f"ALTER TABLE orders {change}")
                if live.value(query) != expected:
                    raise SystemExit(f"FAIL {change}: source schema did not change")
                copies = [b for b in branches().values() if b.get("parent") == m.NAME and b["state"] == "copy" and b["sessions"]]
                if len(copies) != 1 or len(times) == m.ROWS:
                    raise SystemExit(f"FAIL {change}: expected the copy to still be streaming")
                if report.result() != m.ROWS:
                    raise SystemExit(f"FAIL {change}: export ended early")
                if client.value(query) != expected or client.value("SELECT pg_backend_pid()") != pid:
                    raise SystemExit(f"FAIL {change}: next query missed the new schema or changed backend")
            finally:
                stop.set()
            acks = writes.result()
        if live.value("SELECT ticks FROM orders WHERE id = 0") != str(len(acks)):
            raise SystemExit(f"FAIL {change}: lost a write")
        print(f"PASS {change}: {m.ROWS} byte-exact rows, next query saw the change on the original backend")
finally:
    end()
