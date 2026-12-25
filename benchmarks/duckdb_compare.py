"""Compare SQLite vs DuckDB ingestion + Gold aggregation latency on identical rows.

Requires the optional `duckdb` package (`pip install duckdb`).
"""

from __future__ import annotations

import sqlite3
import tempfile
import time
from pathlib import Path

import duckdb


def make_rows(n: int) -> list[tuple[int, str, str, float, str]]:
    currencies = ("USD", "CAD", "EUR")
    statuses = ("COMPLETED", "PENDING", "REFUNDED")
    return [
        (i, f"cust-{i % 500}", currencies[i % 3], round(10.0 + (i % 250) * 1.25, 2), statuses[i % 3])
        for i in range(1, n + 1)
    ]


def bench_sqlite(rows: list[tuple[int, str, str, float, str]], db_path: Path) -> tuple[float, float, int]:
    t0 = time.perf_counter()
    con = sqlite3.connect(db_path)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("CREATE TABLE orders (order_id INTEGER PRIMARY KEY, customer_id TEXT, currency TEXT, amount REAL, status TEXT)")
    con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", rows)
    con.commit()
    ingest_ms = (time.perf_counter() - t0) * 1000
    t1 = time.perf_counter()
    agg = con.execute("SELECT currency, status, COUNT(*), ROUND(SUM(amount), 2) FROM orders GROUP BY 1, 2 ORDER BY 1, 2").fetchall()
    agg_ms = (time.perf_counter() - t1) * 1000
    con.close()
    return ingest_ms, agg_ms, len(agg)


def bench_duckdb(rows: list[tuple[int, str, str, float, str]], db_path: Path) -> tuple[float, float, int]:
    t0 = time.perf_counter()
    con = duckdb.connect(str(db_path))
    con.execute("CREATE TABLE orders (order_id INTEGER, customer_id VARCHAR, currency VARCHAR, amount DOUBLE, status VARCHAR)")
    con.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", rows)
    ingest_ms = (time.perf_counter() - t0) * 1000
    t1 = time.perf_counter()
    agg = con.execute("SELECT currency, status, COUNT(*), ROUND(SUM(amount), 2) FROM orders GROUP BY 1, 2 ORDER BY 1, 2").fetchall()
    agg_ms = (time.perf_counter() - t1) * 1000
    con.close()
    return ingest_ms, agg_ms, len(agg)


def main() -> None:
    print(f"DuckDB {duckdb.__version__} | SQLite {sqlite3.sqlite_version}")
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td)
        for n in (1_000, 10_000, 25_000):
            rows = make_rows(n)
            s_in, s_ag, s_g = bench_sqlite(rows, tmp / f"s_{n}.db")
            d_in, d_ag, d_g = bench_duckdb(rows, tmp / f"d_{n}.duckdb")
            assert s_g == d_g
            print(
                f"n={n:6d} | SQLite ingest={s_in:7.2f}ms agg={s_ag:5.2f}ms "
                f"| DuckDB executemany={d_in:8.2f}ms agg={d_ag:5.2f}ms | groups={s_g}"
            )


if __name__ == "__main__":
    main()
