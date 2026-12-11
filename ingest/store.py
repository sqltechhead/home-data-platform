"""Bronze storage: one Parquet file per source per month, deduplicated on a key.

Monthly files keep git diffs small in the private data repo: a daily run only
rewrites the current month's file.
"""
from __future__ import annotations

from datetime import datetime
from pathlib import Path

import duckdb


def bronze_dir(data_dir: Path, source: str) -> Path:
    path = data_dir / "bronze" / source
    path.mkdir(parents=True, exist_ok=True)
    return path


def high_watermark(data_dir: Path, source: str, column: str) -> datetime | None:
    """The latest value of `column` already stored for `source`, or None if empty."""
    files = sorted(bronze_dir(data_dir, source).glob("*.parquet"))
    if not files:
        return None
    con = duckdb.connect()
    value = con.execute(
        f"SELECT max({column}) FROM read_parquet(?)", [[str(f) for f in files]]
    ).fetchone()[0]
    return value


def upsert(data_dir: Path, source: str, rows: list[dict], key: list[str], ts_column: str) -> int:
    """Merge rows into the monthly Parquet files for `source`.

    Rows are split by the month of `ts_column`; within each month the newest copy
    of each key wins, so re-running a load never creates duplicates.
    Returns the number of new or changed rows written.
    """
    if not rows:
        return 0
    con = duckdb.connect()
    cols = list(rows[0].keys())
    con.execute(
        "CREATE TEMP TABLE incoming AS SELECT * FROM (SELECT unnest(?, recursive := true))",
        [rows],
    )
    months = [r[0] for r in con.execute(f"SELECT DISTINCT strftime({ts_column}, '%Y-%m') FROM incoming").fetchall()]
    written = 0
    key_list = ", ".join(key)
    col_list = ", ".join(cols)
    for month in months:
        path = bronze_dir(data_dir, source) / f"{month}.parquet"
        existing = f"SELECT {col_list}, 0 AS _new FROM read_parquet('{path}')" if path.exists() else None
        new_rows = f"SELECT {col_list}, 1 AS _new FROM incoming WHERE strftime({ts_column}, '%Y-%m') = '{month}'"
        union = f"{existing} UNION ALL {new_rows}" if existing else new_rows
        before = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0] if path.exists() else 0
        tmp = path.with_suffix(".tmp.parquet")
        con.execute(
            f"""
            COPY (
                SELECT {col_list} FROM ({union})
                QUALIFY row_number() OVER (PARTITION BY {key_list} ORDER BY _new DESC) = 1
                ORDER BY {ts_column}
            ) TO '{tmp}' (FORMAT parquet, COMPRESSION zstd)
            """
        )
        tmp.replace(path)
        after = con.execute(f"SELECT count(*) FROM read_parquet('{path}')").fetchone()[0]
        written += after - before
    return written
