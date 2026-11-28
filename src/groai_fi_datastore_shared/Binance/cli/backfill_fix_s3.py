"""
One-shot backfill script to re-write existing Parquet files in the new S3 bucket
so they comply with the price_parquet_v3 schema specification.

Background
----------
The initial data written to ``stashed-bento-3z1jiwv2yj7`` had three structural bugs:
  1. ``date`` was a plain column with RangeIndex instead of the Parquet row-group index.
  2. ``yymm``, ``exchange``, ``symbol`` were plain strings instead of dict-encoded.
  3. ``exchange`` and ``symbol`` were duplicated in the file data even though they
     already live in the Hive S3 path.

This script snapshots existing part keys, reads all existing parts per symbol via DuckDB
(fast, parallel S3 reads), deduplicates and sorts by date, writes a single clean
``.staging.part.<ts_ms>.parquet`` via PyArrow (``write_parquet_to_s3``), validates both
row count and ``MIN(date)``/``MAX(date)`` bounds against pre-backfill bounds, promotes to
``part.00000.parquet`` via ``copy_s3_object``, re-verifies the promoted file, and only
then deletes staging and the snapshotted old part files.

Symbols processed (per user decision)
--------------------------------------
BTCUSDT and ETHUSDT — the two symbols currently tracked in the new bucket.

Safety model
------------
1. Snapshot ``old_keys``, unique date count (dedup-aware), and ``MIN(date)``/``MAX(date)`` bounds via DuckDB.
2. Deduplicate & sort in pandas, assert ``len(merged_df) == pre_dedup_count``, and write non-globbed ``.staging.part.<ts_ms>.parquet`` via ``write_parquet_to_s3``.
3. Validate staging object via DuckDB: ``staging_count == pre_dedup_count`` AND ``(MIN(date), MAX(date))`` == pre-backfill bounds.
4. Promote staging -> ``part.00000.parquet`` via ``copy_s3_object`` and re-verify ``post_count == pre_dedup_count``.
5. On pass: delete staging and snapshotted old part files.
6. On fail: raise ``RuntimeError`` with best-effort staging cleanup — old parts and ``part.00000.parquet`` remain intact.
7. ``--dry-run``: prints counts, no S3 writes or deletes.
8. ``--no-delete``: promotes ``part.00000.parquet`` and cleans up staging, skipping deletion of old parts (debug mode).

Usage (installed CLI)
---------------------
    binance-backfill-fix-s3
    binance-backfill-fix-s3 --dry-run
    binance-backfill-fix-s3 --symbols BTCUSDT --no-delete

Usage (direct)
--------------
    python -m groai_fi_datastore_shared.Binance.cli.backfill_fix_s3

Required env vars
-----------------
    S3_ENDPOINT_URL, S3_BUCKET_NAME, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY
"""
from __future__ import annotations

import argparse
import contextlib
import os
import sys
import time

import duckdb
import pandas as pd

from groai_fi_datastore_shared.Binance.cli.s3_utils import (
    _sql_quote,
    _validate_bucket,
    configure_duckdb_s3,
    copy_s3_object,
    count_rows_s3,
    delete_s3_keys,
    get_count_and_bounds_s3,
    get_date_bounds_s3,
    get_s3_glob,
    get_s3_prefix,
    list_part_keys,
    validate_s3_root,
    validate_s3_segment,
    write_parquet_to_s3,
)
from groai_fi_datastore_shared.Binance.cli.shared import validate_spot_only_target
from groai_fi_datastore_shared.Binance.utils import readable_error

# ── Default symbols (per PRICE_PARQUET_V3_SPEC.md backfill scope) ────────────

DEFAULT_SYMBOLS = ["BTCUSDT", "ETHUSDT"]
DEFAULT_EXCHANGE  = "Binance"
DEFAULT_PRICE_ROOT = "prices_v3.parquet"


# ── Argument parsing ─────────────────────────────────────────────────────────

def parse_arguments(argv=None):
    parser = argparse.ArgumentParser(
        description=(
            "One-shot backfill: rewrite existing S3 Parquet files to comply with "
            "the price_parquet_v3 schema spec (date as index, yymm dict-encoded, "
            "exchange/symbol in path only)."
        )
    )
    parser.add_argument(
        "--symbols", type=str, nargs="+", default=DEFAULT_SYMBOLS,
        help=f"Symbols to backfill (default: {' '.join(DEFAULT_SYMBOLS)})"
    )
    parser.add_argument(
        "--bucket", type=str,
        default=os.environ.get("S3_BUCKET_NAME", ""),
        help="S3 bucket name (default: $S3_BUCKET_NAME)"
    )
    parser.add_argument(
        "--price-root", type=str, default=DEFAULT_PRICE_ROOT,
        help=f"Root prefix inside the bucket (default: {DEFAULT_PRICE_ROOT})"
    )
    parser.add_argument(
        "--exchange", type=str, default=DEFAULT_EXCHANGE,
        help=f"Exchange label (default: {DEFAULT_EXCHANGE})"
    )
    parser.add_argument(
        "--dry-run", action="store_true",
        help="Print counts and actions without writing or deleting anything."
    )
    parser.add_argument(
        "--no-delete", action="store_true",
        help="Write the new part.00000.parquet but skip deleting old parts (debug mode)."
    )
    return parser.parse_args(argv)


# ── Per-symbol backfill ──────────────────────────────────────────────────────

def run_for_symbol(
    symbol: str,
    bucket: str,
    price_root: str,
    exchange: str,
    con: duckdb.DuckDBPyConnection,
    dry_run: bool = False,
    no_delete: bool = False,
) -> bool:
    """
    Read, deduplicate, and rewrite all Parquet data for one symbol.

    Returns True on success, False if there was no data to process.
    Raises RuntimeError if post-write validation fails.
    """
    validate_spot_only_target(exchange, price_root, "binance-backfill-fix-s3")
    validate_s3_root(price_root)
    validate_s3_segment(exchange, "exchange")
    validate_s3_segment(symbol, "symbol")
    s3_prefix   = get_s3_prefix(bucket, price_root, exchange, symbol)
    s3_glob     = get_s3_glob(bucket, price_root, exchange, symbol)
    merged_path = f"{s3_prefix}/part.00000.parquet"
    key_prefix = f"{price_root}/exchange={exchange}/symbol={symbol}/"
    canonical_key = f"{key_prefix}part.00000.parquet"
    ts_ms = int(time.time() * 1000)
    staging_filename = f".staging.part.{ts_ms}.parquet"
    staging_key = f"{key_prefix}{staging_filename}"
    staging_path = f"{s3_prefix}/{staging_filename}"

    # Snapshot old_keys BEFORE reading/counting/writing so concurrently uploaded
    # parts are never deleted without having been included in the backfill.
    old_keys = (
        []
        if dry_run
        else list_part_keys(bucket, price_root, exchange, symbol, exclude="part.00000.parquet")
    )

    # ── Step 1: Count unique dates (dedup-aware pre-count) ────────────────────
    try:
        pre_dedup_count = con.execute(
            f"SELECT COUNT(DISTINCT date) FROM read_parquet({_sql_quote(s3_glob)}, union_by_name=true)"
        ).fetchone()[0]
    except Exception as e:
        print(f"  [{symbol}] No data found or read error: {e}. Skipping.")
        return False

    if pre_dedup_count == 0:
        print(f"  [{symbol}] No rows found at {s3_glob}. Skipping.")
        return False

    raw_count = count_rows_s3(con, s3_glob)
    print(f"  [{symbol}] Raw rows (incl. duplicates): {raw_count}")
    print(f"  [{symbol}] Unique dates (post-dedup):   {pre_dedup_count}")

    if dry_run:
        print(f"  [{symbol}] [DRY RUN] Would write {pre_dedup_count} rows → {merged_path}")
        return True

    pre_min, pre_max = get_date_bounds_s3(con, s3_glob)

    # ── Step 2: Read all data via DuckDB, select canonical columns ────────────
    # Explicitly name columns so legacy files with exchange/symbol are handled.
    # yymm is recomputed from date to guarantee correctness regardless of what
    # the old writer stored.
    merged_df = con.execute(f"""
        SELECT date, yymm, open, high, low, close, volume
        FROM (
            SELECT *,
                ROW_NUMBER() OVER (PARTITION BY date ORDER BY date) AS _rn
            FROM read_parquet({_sql_quote(s3_glob)}, union_by_name=true)
        )
        WHERE _rn = 1
        ORDER BY date
    """).df()

    if merged_df.empty:
        print(f"  [{symbol}] DataFrame is empty after dedup. Skipping.")
        return False

    merged_df["date"] = pd.to_datetime(merged_df["date"], utc=True)
    merged_df = merged_df.set_index("date")

    if len(merged_df) != pre_dedup_count:
        raise RuntimeError(
            f"Backfill validation FAILED for {symbol} before write: "
            f"expected {pre_dedup_count} unique rows, got {len(merged_df)}. "
            "Old parts and part.00000.parquet were NOT modified."
        )

    # ── Step 3: Write spec-compliant staging object ──────────────────────────
    print(f"  [{symbol}] Writing {len(merged_df)} rows → {staging_path}")
    try:
        write_parquet_to_s3(merged_df, staging_path)
    except Exception:
        with contextlib.suppress(Exception):
            delete_s3_keys(bucket, [staging_key], expected_prefix=key_prefix)
        raise

    # ── Step 4: Validate staging object, promote, and re-verify canonical ───
    try:
        staging_count, staging_min, staging_max = get_count_and_bounds_s3(con, staging_path)
    except Exception as exc:
        with contextlib.suppress(Exception):
            delete_s3_keys(bucket, [staging_key], expected_prefix=key_prefix)
        raise RuntimeError(
            f"Backfill validation FAILED for {symbol}: could not read staging object {staging_filename}: {exc}. "
            "Old parts and part.00000.parquet were NOT modified."
        ) from exc

    if staging_count != pre_dedup_count or (staging_min, staging_max) != (pre_min, pre_max):
        with contextlib.suppress(Exception):
            delete_s3_keys(bucket, [staging_key], expected_prefix=key_prefix)
        raise RuntimeError(
            f"Backfill validation FAILED for {symbol}: "
            f"staging_count={staging_count} (expected {pre_dedup_count}), "
            f"staging_bounds=({staging_min}, {staging_max}) (expected ({pre_min}, {pre_max})). "
            "Old parts and part.00000.parquet were NOT modified."
        )

    try:
        copy_s3_object(bucket, staging_key, canonical_key)
        # ── Re-verify promoted part.00000.parquet ─────────────────────────────
        post_count = count_rows_s3(con, merged_path, raise_on_error=True)
    except Exception:
        with contextlib.suppress(Exception):
            delete_s3_keys(bucket, [staging_key], expected_prefix=key_prefix)
        raise
    print(f"  [{symbol}] Post-write row count: {post_count}")

    if post_count != pre_dedup_count:
        with contextlib.suppress(Exception):
            delete_s3_keys(bucket, [staging_key], expected_prefix=key_prefix)
        raise RuntimeError(
            f"Backfill validation FAILED for {symbol}: "
            f"expected {pre_dedup_count} unique rows, "
            f"got {post_count} in the merged file. "
            f"Old parts have NOT been deleted. Inspect {s3_glob}."
        )
    print(f"  [{symbol}] Validation passed ✅ ({post_count} rows)")

    # ── Step 5: Delete staging and (unless --no-delete) snapshotted old parts ─
    keys_to_delete = [staging_key] if no_delete else [*old_keys, staging_key]
    deleted = delete_s3_keys(bucket, keys_to_delete, expected_prefix=key_prefix)
    if deleted != len(keys_to_delete):
        raise RuntimeError(
            f"Backfill cleanup incomplete for {symbol}: "
            f"deleted {deleted}/{len(keys_to_delete)} objects. "
            f"part.00000.parquet is intact; inspect {s3_prefix}."
        )
    if no_delete:
        print(f"  [{symbol}] --no-delete set: cleaned up staging and skipped deletion of {len(old_keys)} old part(s)")
    elif old_keys:
        print(f"  [{symbol}] Deleted {len(old_keys)} old part file(s) and staging ✅")
    else:
        print(f"  [{symbol}] Cleaned up staging (already a single file)")

    return True


# ── CLI entry point ──────────────────────────────────────────────────────────

def run(argv=None):
    """Main entry point registered as ``binance-backfill-fix-s3``."""
    args = parse_arguments(argv)
    try:
        validate_spot_only_target(args.exchange, args.price_root, "binance-backfill-fix-s3")
        validate_s3_root(args.price_root)
        validate_s3_segment(args.exchange, "exchange")
        for sym in args.symbols:
            validate_s3_segment(sym, "symbol")
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)

    if not args.bucket:
        print("Error: S3 bucket not specified. Set --bucket or $S3_BUCKET_NAME.")
        sys.exit(1)

    try:
        _validate_bucket(args.bucket)
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)

    mode = "[DRY RUN] " if args.dry_run else ""
    print(f"\n{'=' * 65}")
    print(f"price_parquet_v3 Backfill {mode}— bucket: {args.bucket}")
    print(f"Symbols: {', '.join(args.symbols)}")
    print(f"{'=' * 65}\n")

    con = configure_duckdb_s3(duckdb.connect())

    success_count = 0
    fail_count    = 0

    for symbol in args.symbols:
        print(f"\n── {symbol} {'─' * (55 - len(symbol))}")
        try:
            ok = run_for_symbol(
                symbol=symbol,
                bucket=args.bucket,
                price_root=args.price_root,
                exchange=args.exchange,
                con=con,
                dry_run=args.dry_run,
                no_delete=args.no_delete,
            )
            if ok:
                print(f"  [{symbol}] ✓ Backfill complete")
                success_count += 1
            else:
                print(f"  [{symbol}] ⚠ Skipped (no data)")
        except RuntimeError as e:
            print(f"  [{symbol}] ✗ Validation error: {e}")
            fail_count += 1
        except Exception as e:
            err = readable_error(e, __file__)
            print(f"  [{symbol}] ✗ Error: {err}")
            fail_count += 1

    print(f"\n{'=' * 65}")
    print(f"Backfill {mode}completed!")
    print(f"  Success: {success_count}")
    print(f"  Failed:  {fail_count}")
    print(f"  Total:   {len(args.symbols)}")
    print(f"{'=' * 65}")

    if fail_count > 0:
        sys.exit(1)


if __name__ == "__main__":
    run()
