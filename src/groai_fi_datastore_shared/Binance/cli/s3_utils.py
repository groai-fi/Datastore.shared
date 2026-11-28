"""
Shared S3 utilities for Binance S3 CLI scripts.

All functions read credentials from environment variables:
    S3_ENDPOINT_URL      e.g. https://t3.storageapi.dev
    S3_BUCKET_NAME       e.g. stashed-bento-3z1jiwv2yj7
    S3_ACCESS_KEY_ID
    S3_SECRET_ACCESS_KEY
"""
from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pandas as pd


# ── DuckDB configuration ─────────────────────────────────────────────────────

def _sql_quote(value: str) -> str:
    """Return a single-quoted SQL string literal with embedded quotes escaped."""
    return "'" + value.replace("'", "''") + "'"


def _sql_ident(value: str) -> str:
    """Return a double-quoted SQL identifier with embedded quotes escaped."""
    return '"' + value.replace('"', '""') + '"'


def configure_duckdb_s3(con: Any) -> Any:
    """
    Load the httpfs extension and configure S3-compatible credentials.
    Reads endpoint / key / secret from environment variables.
    """
    endpoint_raw = os.environ["S3_ENDPOINT_URL"]
    # Strip scheme so DuckDB receives only the host (e.g. t3.storageapi.dev)
    endpoint = endpoint_raw.replace("https://", "").replace("http://", "").rstrip("/")

    try:
        con.execute("LOAD httpfs;")
    except Exception:
        con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        SET s3_endpoint={_sql_quote(endpoint)};
        SET s3_access_key_id={_sql_quote(os.environ["S3_ACCESS_KEY_ID"])};
        SET s3_secret_access_key={_sql_quote(os.environ["S3_SECRET_ACCESS_KEY"])};
        SET s3_region='auto';
        SET s3_url_style='path';
    """)
    return con


# ── Validation helpers ───────────────────────────────────────────────────────

_S3_SEGMENT_RE = re.compile(r"^[A-Za-z0-9._-]+$")


def _validate_bucket(bucket: str) -> str:
    """Validate that an S3 bucket name is a non-empty single-token identifier."""
    if not isinstance(bucket, str) or not bucket:
        raise ValueError(f"Invalid S3 bucket: must be a non-empty string (got {bucket!r}).")
    if "\x00" in bucket or any(ch.isspace() for ch in bucket) or "/" in bucket or "\\" in bucket:
        raise ValueError(f"Invalid S3 bucket: {bucket!r}.")
    return bucket


def validate_s3_segment(value: str, field_name: str) -> str:
    """
    Validate a single S3 path segment (e.g. exchange, symbol, or root component).

    Rejects empty/whitespace strings, '/', '\\', '..', '*', '?', null bytes,
    and standalone '.', requiring characters matching ^[A-Za-z0-9._-]+$.
    """
    if not isinstance(value, str) or not value:
        raise ValueError(f"Invalid {field_name}: must be a non-empty string (got {value!r}).")
    if "\x00" in value or any(ch.isspace() for ch in value):
        raise ValueError(
            f"Invalid {field_name}: must not contain whitespace or null bytes (got {value!r})."
        )
    if "/" in value or "\\" in value or ".." in value or "*" in value or "?" in value or value == ".":
        raise ValueError(
            f"Invalid {field_name}: contains forbidden path or wildcard characters (got {value!r})."
        )
    if not _S3_SEGMENT_RE.fullmatch(value):
        raise ValueError(
            f"Invalid {field_name}: must match ^[A-Za-z0-9._-]+$ (got {value!r})."
        )
    return value


def validate_s3_root(price_root: str) -> str:
    """
    Validate a relative S3 dataset root (e.g. 'prices_v3.parquet' or 'env/prices_v3.parquet').

    Rejects empty/whitespace strings, leading/trailing '/', '..', '*', '?', '\\',
    null bytes, and empty or invalid path segments.
    """
    if not isinstance(price_root, str) or not price_root:
        raise ValueError(f"Invalid price_root: must be a non-empty string (got {price_root!r}).")
    if "\x00" in price_root or any(ch.isspace() for ch in price_root):
        raise ValueError(
            f"Invalid price_root: must not contain whitespace or null bytes (got {price_root!r})."
        )
    if (
        price_root.startswith("/")
        or price_root.endswith("/")
        or "\\" in price_root
        or ".." in price_root
        or "*" in price_root
        or "?" in price_root
    ):
        raise ValueError(f"Invalid price_root: {price_root!r}.")

    segments = price_root.split("/")
    if any(not seg for seg in segments):
        raise ValueError(f"Invalid price_root: empty path segment in {price_root!r}.")
    for seg in segments:
        validate_s3_segment(seg, "price_root segment")
    return price_root


def validate_symbol_scoped_prefix(prefix: str) -> str:
    """
    Enforce that prefix strictly matches:
        <valid_root>/exchange=<valid_exchange>/symbol=<valid_symbol>/
    """
    if not isinstance(prefix, str) or not prefix:
        raise ValueError(f"Invalid symbol-scoped S3 prefix: must be non-empty (got {prefix!r}).")
    if "\x00" in prefix or any(ch.isspace() for ch in prefix):
        raise ValueError(
            f"Invalid symbol-scoped S3 prefix: must not contain whitespace or null bytes (got {prefix!r})."
        )
    if (
        prefix.startswith("/")
        or "\\" in prefix
        or ".." in prefix
        or "*" in prefix
        or "?" in prefix
    ):
        raise ValueError(f"Invalid symbol-scoped S3 prefix: {prefix!r}.")
    if not prefix.endswith("/"):
        raise ValueError(
            f"Invalid symbol-scoped S3 prefix {prefix!r}: trailing '/' is required."
        )

    parts = prefix[:-1].split("/")
    if len(parts) < 3 or any(not part for part in parts):
        raise ValueError(
            f"Invalid symbol-scoped S3 prefix {prefix!r}: must match "
            "<root>/exchange=<exchange>/symbol=<symbol>/."
        )

    exchange_part = parts[-2]
    symbol_part = parts[-1]
    if not exchange_part.startswith("exchange="):
        raise ValueError(
            f"Invalid symbol-scoped S3 prefix {prefix!r}: missing 'exchange=<X>' segment."
        )
    if not symbol_part.startswith("symbol="):
        raise ValueError(
            f"Invalid symbol-scoped S3 prefix {prefix!r}: missing 'symbol=<Y>' segment."
        )

    validate_s3_root("/".join(parts[:-2]))
    validate_s3_segment(exchange_part[len("exchange="):], "exchange")
    validate_s3_segment(symbol_part[len("symbol="):], "symbol")
    return prefix


def _extract_symbol_prefix_from_key(key: str) -> str:
    """Validate an S3 key and return its enclosing <root>/exchange=<X>/symbol=<Y>/ prefix."""
    if not isinstance(key, str) or not key:
        raise ValueError(f"Invalid S3 key: must be a non-empty string (got {key!r}).")
    if "\x00" in key or any(ch.isspace() for ch in key):
        raise ValueError(
            f"Invalid S3 key: must not contain whitespace or null bytes (got {key!r})."
        )
    if (
        key.startswith("/")
        or key.endswith("/")
        or "\\" in key
        or ".." in key
        or "*" in key
        or "?" in key
    ):
        raise ValueError(f"Invalid S3 key: {key!r}.")

    parts = key.split("/")
    if any(not part or part == "." for part in parts):
        raise ValueError(f"Invalid S3 key {key!r}: empty or '.' path segment.")

    for idx in range(2, len(parts) - 1):
        if parts[idx - 1].startswith("exchange=") and parts[idx].startswith("symbol="):
            sym_prefix = "/".join(parts[: idx + 1]) + "/"
            validate_symbol_scoped_prefix(sym_prefix)
            return sym_prefix

    raise ValueError(
        f"Invalid S3 key {key!r}: must be scoped under <root>/exchange=<X>/symbol=<Y>/<object>."
    )


def validate_symbol_scoped_keys(
    keys: list[str],
    *,
    expected_prefix: str | None = None,
) -> list[str]:
    """
    Validate that every key belongs to the exact same validated symbol prefix
    (<root>/exchange=<X>/symbol=<Y>/<object>) and matches expected_prefix if given.

    When expected_prefix is explicitly provided (already validated as a symbol-scoped
    prefix), an exact 0-byte directory marker key equal to expected_prefix is also
    permitted so whole-symbol deletions handle S3 folder markers safely.
    """
    if expected_prefix is not None:
        validate_symbol_scoped_prefix(expected_prefix)
    if not keys:
        return []

    first_prefix: str | None = None
    validated: list[str] = []
    for key in keys:
        if expected_prefix is not None and key == expected_prefix:
            key_prefix = expected_prefix
        else:
            key_prefix = _extract_symbol_prefix_from_key(key)
        if first_prefix is None:
            first_prefix = key_prefix
        elif key_prefix != first_prefix:
            raise ValueError(
                f"Refusing batch operation across multiple symbol prefixes: "
                f"{first_prefix!r} vs {key_prefix!r}."
            )
        if expected_prefix is not None and (
            not key.startswith(expected_prefix) or key_prefix != expected_prefix
        ):
            raise ValueError(
                f"S3 key {key!r} does not match expected symbol prefix {expected_prefix!r}."
            )
        validated.append(key)
    return validated


# ── Path helpers ─────────────────────────────────────────────────────────────

def get_s3_prefix(bucket: str, price_root: str, exchange: str, symbol: str) -> str:
    """
    Return the canonical S3 prefix for a symbol.
    e.g. s3://my-bucket/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT
    """
    _validate_bucket(bucket)
    validate_s3_root(price_root)
    validate_s3_segment(exchange, "exchange")
    validate_s3_segment(symbol, "symbol")
    return f"s3://{bucket}/{price_root}/exchange={exchange}/symbol={symbol}"


def get_s3_glob(bucket: str, price_root: str, exchange: str, symbol: str) -> str:
    """Return a glob that matches all part files for a symbol."""
    return get_s3_prefix(bucket, price_root, exchange, symbol) + "/part.*.parquet"


# ── Symbol discovery ─────────────────────────────────────────────────────────

def list_s3_symbols(bucket: str, price_root: str, exchange: str) -> list:
    """
    Return a sorted list of symbol names tracked under the given exchange prefix.
    Uses boto3 list_objects_v2 with a delimiter to find symbol= sub-prefixes.
    """
    _validate_bucket(bucket)
    validate_s3_root(price_root)
    validate_s3_segment(exchange, "exchange")
    s3 = _boto3_client()
    prefix = f"{price_root}/exchange={exchange}/"
    paginator = s3.get_paginator("list_objects_v2")
    symbols = set()
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix, Delimiter="/"):
        for cp in page.get("CommonPrefixes", []):
            folder = cp["Prefix"].rstrip("/").split("/")[-1]
            if folder.startswith("symbol="):
                symbols.add(folder.replace("symbol=", ""))
    return sorted(symbols)


# ── Date and count queries ───────────────────────────────────────────────────

def _normalize_duckdb_dt(val: object) -> datetime | None:
    """Normalize a DuckDB timestamp or integer-nanosecond value to a UTC-aware datetime."""
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.replace(tzinfo=timezone.utc) if val.tzinfo is None else val.astimezone(timezone.utc)
    return datetime.fromtimestamp(float(val) / 1e9, tz=timezone.utc)


def get_max_date_s3(
    con: Any, s3_glob: str, *, raise_on_error: bool = False
) -> datetime | None:
    """
    Return the maximum date found across all parquet files matching s3_glob.
    Returns None if no files exist or all files are empty.
    When raise_on_error=True, re-raises query/S3 errors instead of returning None.
    """
    try:
        row = con.execute(
            f"SELECT MAX(date) FROM read_parquet({_sql_quote(s3_glob)}, union_by_name=true)"
        ).fetchone()
        val = row[0] if row else None
        return _normalize_duckdb_dt(val)
    except Exception:
        if raise_on_error:
            raise
        return None


def count_rows_s3(
    con: Any,
    s3_glob: str,
    *,
    distinct_col: str | None = None,
    raise_on_error: bool = False,
) -> int:
    """
    Return the row count (or distinct count for distinct_col) across parquet files matching s3_glob.
    Used for merge validation.
    When raise_on_error=True, re-raises query/S3 errors instead of returning 0.
    """
    agg_expr = f"COUNT(DISTINCT {_sql_ident(distinct_col)})" if distinct_col else "COUNT(*)"
    try:
        row = con.execute(
            f"SELECT {agg_expr} FROM read_parquet({_sql_quote(s3_glob)}, union_by_name=true)"
        ).fetchone()
        return int(row[0]) if row else 0
    except Exception:
        if raise_on_error:
            raise
        return 0


def get_date_bounds_s3(
    con: Any,
    s3_path_or_glob: str,
) -> tuple[datetime | None, datetime | None]:
    """Return (MIN(date), MAX(date)) as UTC-aware datetimes across s3_path_or_glob."""
    row = con.execute(
        f"SELECT MIN(date), MAX(date) FROM read_parquet({_sql_quote(s3_path_or_glob)}, union_by_name=true)"
    ).fetchone()
    if not row:
        return None, None
    return _normalize_duckdb_dt(row[0]), _normalize_duckdb_dt(row[1])


def get_count_and_bounds_s3(
    con: Any,
    s3_path_or_glob: str,
) -> tuple[int, datetime | None, datetime | None]:
    """Return (COUNT(*), MIN(date), MAX(date)) for staging validation."""
    row = con.execute(
        f"SELECT COUNT(*), MIN(date), MAX(date) FROM read_parquet({_sql_quote(s3_path_or_glob)}, union_by_name=true)"
    ).fetchone()
    if not row:
        return 0, None, None
    return int(row[0]), _normalize_duckdb_dt(row[1]), _normalize_duckdb_dt(row[2])


def count_parts_s3(bucket: str, price_root: str, exchange: str, symbol: str) -> int:
    """
    Return the number of part.*.parquet objects for a symbol via boto3.
    Does not require a DuckDB connection.
    """
    _validate_bucket(bucket)
    validate_s3_root(price_root)
    validate_s3_segment(exchange, "exchange")
    validate_s3_segment(symbol, "symbol")
    s3 = _boto3_client()
    prefix = f"{price_root}/exchange={exchange}/symbol={symbol}/"
    count = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            fname = key.split("/")[-1]
            if fname.startswith("part.") and fname.endswith(".parquet"):
                count += 1
    return count


# ── Deletion helpers ─────────────────────────────────────────────────────────

def list_part_keys(bucket: str, price_root: str, exchange: str, symbol: str,
                   exclude: str | None = None) -> list:
    """
    Return a list of S3 keys for all part.*.parquet objects under a symbol prefix.
    Optionally exclude one filename (e.g. 'part.00000.parquet' after merge).
    """
    _validate_bucket(bucket)
    validate_s3_root(price_root)
    validate_s3_segment(exchange, "exchange")
    validate_s3_segment(symbol, "symbol")
    s3 = _boto3_client()
    prefix = f"{price_root}/exchange={exchange}/symbol={symbol}/"
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            fname = key.split("/")[-1]
            if fname.startswith("part.") and fname.endswith(".parquet"):
                if exclude and fname == exclude:
                    continue
                keys.append(key)
    return keys


def delete_s3_keys(
    bucket: str,
    keys: list[str],
    *,
    expected_prefix: str | None = None,
) -> int:
    """
    Batch-delete a list of S3 keys (1 000 keys per request, as per S3 API limit).
    Enforces single-symbol key scoping before any boto3 call.
    Prints progress to stdout. Returns the number of keys successfully deleted.
    """
    _validate_bucket(bucket)
    validated_keys = validate_symbol_scoped_keys(keys, expected_prefix=expected_prefix)
    if not validated_keys:
        return 0

    s3 = _boto3_client()
    deleted = 0
    batch_size = 1000
    for i in range(0, len(validated_keys), batch_size):
        batch = validated_keys[i: i + batch_size]
        response = s3.delete_objects(
            Bucket=bucket,
            Delete={"Objects": [{"Key": k} for k in batch], "Quiet": True},
        )
        errors = response.get("Errors", [])
        for err in errors:
            print(f"  [ERROR] Failed to delete {err['Key']}: {err['Message']}")
        batch_deleted = len(batch) - len(errors)
        deleted += batch_deleted
        print(f"  Deleted batch of {batch_deleted} objects")
    return deleted


def delete_s3_prefix(bucket: str, prefix: str) -> int:
    """
    Delete ALL S3 objects whose key starts with a validated symbol-scoped prefix.
    Used by remove_symbol_s3 to wipe an entire symbol.
    Returns total deleted count.
    """
    _validate_bucket(bucket)
    validate_symbol_scoped_prefix(prefix)
    s3 = _boto3_client()
    keys = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    return delete_s3_keys(bucket, keys, expected_prefix=prefix)


def copy_s3_object(bucket: str, src_key: str, dst_key: str) -> None:
    """
    Copy an S3 object within the same validated symbol partition.
    Used for atomic staging promotion (.staging.part.<ts>.parquet -> part.00000.parquet).
    """
    _validate_bucket(bucket)
    validate_symbol_scoped_keys([src_key, dst_key])
    s3 = _boto3_client()
    s3.copy_object(
        Bucket=bucket,
        CopySource={"Bucket": bucket, "Key": src_key},
        Key=dst_key,
    )


# ── Canonical S3 Parquet writer ──────────────────────────────────────────────

def write_parquet_to_s3(df: pd.DataFrame, s3_path: str) -> None:
    """
    Write a price DataFrame to S3 as a price_parquet_v3-compliant Parquet file.

    Enforces the full schema contract (see PRICE_PARQUET_V3_SPEC.md):
      - ``date`` must already be the DataFrame index (UTC-aware timestamp).
      - ``yymm`` is dictionary-encoded (BYTE_ARRAY + RLE_DICTIONARY).
      - ``exchange`` and ``symbol`` must NOT be in df.columns (Hive path encodes them).
      - Compression: Snappy.

    Parameters
    ----------
    df : pd.DataFrame
        Price data with ``date`` set as the index.  Must not contain
        ``exchange`` or ``symbol`` columns.
    s3_path : str
        Full S3 URI, e.g.
        ``s3://bucket/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.00000.parquet``
    """
    import pyarrow.parquet as pq
    import s3fs

    from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
        build_v3_parquet_table,
    )

    table = build_v3_parquet_table(df)

    fs = s3fs.S3FileSystem(
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        key=os.environ["S3_ACCESS_KEY_ID"],
        secret=os.environ["S3_SECRET_ACCESS_KEY"],
    )

    # s3fs expects bucket/key — strip the s3:// scheme
    path = s3_path.removeprefix("s3://")
    pq.write_table(table, path, filesystem=fs, compression="snappy")


# ── Internal ─────────────────────────────────────────────────────────────────

def _boto3_client():
    """Return a boto3 S3 client configured from environment variables."""
    import boto3
    return boto3.client(
        "s3",
        endpoint_url=os.environ["S3_ENDPOINT_URL"],
        aws_access_key_id=os.environ["S3_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["S3_SECRET_ACCESS_KEY"],
    )
