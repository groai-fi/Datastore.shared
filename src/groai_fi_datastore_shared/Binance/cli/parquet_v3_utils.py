"""Shared Parquet v3 helpers for local USD-M and funding rate CLIs."""
from __future__ import annotations

import os
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq


def ensure_utc(value: datetime) -> datetime:
    """Return a timezone-aware UTC datetime (naive datetimes assumed UTC)."""
    return (
        value.replace(tzinfo=timezone.utc)
        if value.tzinfo is None
        else value.astimezone(timezone.utc)
    )


def build_v3_parquet_table(df: pd.DataFrame) -> pa.Table:
    """Validate price_parquet_v3 contract and return an encoded PyArrow table."""
    assert df.index.name == "date", (
        f"build_v3_parquet_table: DataFrame index must be named 'date', got '{df.index.name}'."
    )
    assert isinstance(df.index, pd.DatetimeIndex) and df.index.tz is not None, (
        "build_v3_parquet_table: 'date' index must be a timezone-aware DatetimeIndex (UTC)."
    )
    assert str(df.index.tz) == "UTC", (
        f"build_v3_parquet_table: 'date' index must be UTC, got tz={df.index.tz}."
    )
    for hive_col in ("exchange", "symbol"):
        assert hive_col not in df.columns, (
            f"build_v3_parquet_table: '{hive_col}' must NOT be a file column."
        )

    working_df = df.copy()
    if "yymm" in working_df.columns:
        working_df["yymm"] = working_df["yymm"].astype(str)

    table = pa.Table.from_pandas(working_df, preserve_index=True)

    if "date" in table.schema.names:
        date_idx = table.schema.get_field_index("date")
        date_us = table.column("date").cast(pa.timestamp("us", tz="UTC"))
        table = table.set_column(
            date_idx, pa.field("date", pa.timestamp("us", tz="UTC")), date_us
        )

    if "yymm" in table.schema.names:
        idx = table.schema.get_field_index("yymm")
        yymm_utf8 = table.column("yymm").cast(pa.utf8())
        encoded = pc.dictionary_encode(yymm_utf8)
        table = table.set_column(idx, pa.field("yymm", encoded.type), encoded)

    return table


def write_parquet_v3_local(df: pd.DataFrame, dest_path: Path) -> None:
    """Atomically write a v3-compliant Snappy Parquet file to local disk."""
    table = build_v3_parquet_table(df)
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{dest_path.name}.",
        suffix=".tmp",
        dir=str(dest_path.parent),
    )
    os.close(fd)
    tmp_path = Path(tmp_name)
    try:
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, dest_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink()
        raise


def get_max_date_local(symbol_dir: Path) -> datetime | None:
    """Return max UTC datetime across part.*.parquet in symbol_dir, or None."""
    if not symbol_dir.exists():
        return None

    parts = sorted(symbol_dir.glob("part.*.parquet"))
    if not parts:
        return None

    max_dt: datetime | None = None
    for part in parts:
        table = pq.read_table(part, columns=["date"])
        if table.num_rows == 0:
            continue
        val = pc.max(table["date"]).as_py()
        if val is None:
            continue
        if isinstance(val, datetime):
            dt_utc = ensure_utc(val)
        else:
            dt_utc = pd.Timestamp(val, tz="UTC").to_pydatetime()

        if max_dt is None or dt_utc > max_dt:
            max_dt = dt_utc

    return max_dt


def next_part_path(symbol_dir: Path) -> Path:
    """Return a unique part.<ts_ms>.parquet path under symbol_dir."""
    ts_ms = int(time.time() * 1000)
    candidate = symbol_dir / f"part.{ts_ms}.parquet"
    while candidate.exists():
        ts_ms += 1
        candidate = symbol_dir / f"part.{ts_ms}.parquet"
    return candidate
