"""Compare SQLite DELETE vs WAL journal mode throughput + peak memory via tracemalloc."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import time
import tracemalloc
from pathlib import Path


def _run_mode(mode: str, rows: int = 10_000) -> dict[str, int | float | str]:
    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / f"{mode}.db"
        conn = sqlite3.connect(str(db))
        conn.execute(f"PRAGMA journal_mode={mode};")
        conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, val TEXT NOT NULL);")
        tracemalloc.start()
        t0 = time.perf_counter()
        conn.executemany("INSERT INTO events (id, val) VALUES (?, ?)", ((i, f"payload-{i}") for i in range(rows)))
        conn.commit()
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        _cur, peak_bytes = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        conn.close()
        return {
            "journal_mode": mode,
            "rows": rows,
            "elapsed_ms": round(elapsed_ms, 2),
            "rows_per_sec": round(rows / max(elapsed_ms / 1000.0, 1e-6)),
            "peak_kb": round(peak_bytes / 1024.0, 1),
        }


if __name__ == "__main__":
    print(json.dumps([_run_mode("DELETE"), _run_mode("WAL")], indent=2))
