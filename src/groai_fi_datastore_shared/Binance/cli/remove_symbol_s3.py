"""
Permanently remove S3 data (entire symbol or UTC date range) for a Binance symbol.

After full-symbol removal, the symbol will no longer appear in
`binance-list-symbols-s3` output and `binance-auto-update-s3` will not attempt
to update it. When `--start-date` and/or `--end-date` are provided, only rows
within the inclusive UTC date range are removed while preserving remaining rows
and the dataset's `price_parquet_v3` schema.

Safety model
------------
- Validates `--bucket`, `--price-root`, `--exchange`, and `--symbol` upfront (exit 1 on bad input)
- Date-range rewrites stage to `.staging.part.<ts_ms>.parquet`, validate count + UTC bounds, promote via `copy_s3_object`, and re-verify before deleting old parts (with best-effort staging/partial cleanup on error)
- Without --yes: lists the scope/objects to be deleted and prompts for confirmation
- With --yes:    deletes immediately (for scripted / cron use)
- With --dry-run: previews affected scope, counts, and objects without modifying S3
- Deletions are irreversible — S3 has no recycle bin

Usage (installed CLI):
    # Interactive (prompts before deleting)
    binance-remove-symbol-s3 --symbol SOLUSDT

    # Non-interactive (for scripts)
    binance-remove-symbol-s3 --symbol SOLUSDT --yes

    # Preview date-range removal without modifying S3
    binance-remove-symbol-s3 --symbol BTCUSDT --start-date 2026/01/01 --end-date 2026/01/02 --dry-run

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 --symbol SOLUSDT

Required env vars:
    S3_ENDPOINT_URL, S3_BUCKET_NAME, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY
"""
from __future__ import annotations

import argparse
import contextlib
import os
import re
import sys
import time
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Any

import duckdb
import pandas as pd

from groai_fi_datastore_shared.Binance.cli.s3_utils import (
    _boto3_client,
    _normalize_duckdb_dt,
    _sql_ident,
    _sql_quote,
    _validate_bucket,
    configure_duckdb_s3,
    copy_s3_object,
    count_rows_s3,
    delete_s3_keys,
    get_count_and_bounds_s3,
    get_s3_glob,
    get_s3_prefix,
    list_part_keys,
    validate_s3_root,
    validate_s3_segment,
    validate_symbol_scoped_prefix,
    write_parquet_to_s3,
)
from groai_fi_datastore_shared.Binance.utils import readable_error

_PART_ID_REGEX = r"part\.(\d+)\.parquet$"
_DATE_ONLY_SLASH_RE = re.compile(r"^\d{4}/\d{2}/\d{2}$")
_DATE_ONLY_DASH_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ISO_DATETIME_RE = re.compile(
    r"^(?P<date>\d{4}-\d{2}-\d{2})"
    r"[Tt ]"
    r"(?P<hm>\d{2}:\d{2})"
    r"(?::(?P<sec>\d{2})(?:\.(?P<frac>\d{1,6}))?)?"
    r"(?P<tz>[Zz]|[+-]\d{2}:\d{2})?$"
)


# ── Date parsing helpers ─────────────────────────────────────────────────────

def _normalize_utc_dt(dt: datetime) -> datetime:
    """Return a timezone-aware UTC datetime (naive inputs assumed UTC)."""
    return dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)


def _parse_utc_bound(raw: str, *, is_end: bool) -> datetime:
    """
    Parse a CLI date/timestamp string into a UTC-aware datetime.

    Supports YYYY/MM/DD, YYYY-MM-DD, and ISO-8601 timestamps (with trailing Z or offset).
    Date-only inputs expand to 00:00:00+00:00 for start bounds and
    23:59:59.999999+00:00 for end bounds.
    """
    if not isinstance(raw, str):
        raise ValueError(f"Invalid date {raw!r}: must be a string.")
    text = raw.strip()
    if not text:
        raise ValueError("Date string must not be empty.")

    try:
        if _DATE_ONLY_SLASH_RE.fullmatch(text):
            dt = datetime.strptime(text, "%Y/%m/%d").replace(tzinfo=timezone.utc)
            if is_end:
                dt = dt.replace(hour=23, minute=59, second=59, microsecond=999999)
            return dt
        if _DATE_ONLY_DASH_RE.fullmatch(text):
            dt = datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            if is_end:
                dt = dt.replace(hour=23, minute=59, second=59, microsecond=999999)
            return dt

        match = _ISO_DATETIME_RE.fullmatch(text)
        if match is None:
            raise ValueError(f"Malformed ISO-8601 timestamp: {raw!r}")

        base = f"{match.group('date')}T{match.group('hm')}"
        if match.group("sec") is not None:
            base += f":{match.group('sec')}"
            frac = match.group("frac")
            if frac is not None:
                base += f".{frac.ljust(6, '0')}"

        tz_part = match.group("tz") or ""
        if tz_part in ("Z", "z"):
            tz_part = "+00:00"

        dt = datetime.fromisoformat(base + tz_part)
        return _normalize_utc_dt(dt)
    except ValueError as exc:
        raise ValueError(
            f"Invalid date {raw!r}: expected YYYY/MM/DD or ISO-8601 YYYY-MM-DD[THH:MM:SS[Z]]."
        ) from exc


# ── Argument parsing ─────────────────────────────────────────────────────────

def parse_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Permanently remove S3 data (whole symbol or UTC date range) for a Binance symbol."
    )
    parser.add_argument("--symbol", type=str, required=True,
                        help="Trading pair symbol to remove (e.g. SOLUSDT)")
    parser.add_argument("--bucket", type=str,
                        default=os.environ.get("S3_BUCKET_NAME", ""),
                        help="S3 bucket name (default: $S3_BUCKET_NAME)")
    parser.add_argument("--price-root", type=str, default="prices_v3.parquet",
                        help="Root prefix inside the bucket (default: prices_v3.parquet)")
    parser.add_argument("--exchange", type=str, default="Binance",
                        help="Exchange label (default: Binance)")
    parser.add_argument("--start-date", type=str, default=None,
                        help="Optional UTC start bound (inclusive): YYYY/MM/DD or ISO-8601")
    parser.add_argument("--end-date", type=str, default=None,
                        help="Optional UTC end bound (inclusive): YYYY/MM/DD or ISO-8601")
    parser.add_argument("--dry-run", action="store_true",
                        help="Preview affected scope, counts, and objects without modifying S3")
    parser.add_argument("--yes", action="store_true",
                        help="Skip confirmation prompt (use in scripts/cron)")
    return parser.parse_args(argv)


# ── Date-range removal ───────────────────────────────────────────────────────

def remove_date_range_for_symbol(
    bucket: str,
    price_root: str,
    exchange: str,
    symbol: str,
    start_dt: datetime | None = None,
    end_dt: datetime | None = None,
    dry_run: bool = False,
    assume_yes: bool = False,
    *,
    con: Any = None,
) -> dict[str, int | bool]:
    """
    Remove rows falling inside [start_dt, end_dt] (inclusive, UTC) for a single symbol.

    Preserves Spot, USD-M extended klines, and funding rate schemas dynamically and
    leaves old part files untouched on any validation or write failure.
    """
    _validate_bucket(bucket)
    validate_s3_root(price_root)
    validate_s3_segment(exchange, "exchange")
    validate_s3_segment(symbol, "symbol")

    if start_dt is None and end_dt is None:
        raise ValueError("At least one of start_dt or end_dt must be provided.")

    start_utc = _normalize_utc_dt(start_dt) if start_dt is not None else None
    end_utc = _normalize_utc_dt(end_dt) if end_dt is not None else None
    if start_utc is not None and end_utc is not None and start_utc > end_utc:
        raise ValueError(
            f"start_dt ({start_utc.isoformat()}) must be <= end_dt ({end_utc.isoformat()})."
        )

    prefix = f"{price_root}/exchange={exchange}/symbol={symbol}/"
    validate_symbol_scoped_prefix(prefix)
    s3_url = f"s3://{bucket}/{prefix}"
    s3_prefix = get_s3_prefix(bucket, price_root, exchange, symbol)
    s3_glob = get_s3_glob(bucket, price_root, exchange, symbol)

    # 1. Snapshot existing part.*.parquet keys before reading/writing
    old_keys = list_part_keys(bucket, price_root, exchange, symbol)
    if not old_keys:
        print(f"No part.*.parquet files found for symbol={symbol} at {s3_url}")
        print("Nothing to remove.")
        return {
            "original_rows": 0,
            "removed_rows": 0,
            "kept_rows": 0,
            "deleted_keys": 0,
            "aborted": False,
            "dry_run": dry_run,
        }

    # 2. Read all non-Hive columns via DuckDB, deduplicating by date (highest part ID wins)
    owns_con = con is None
    active_con = configure_duckdb_s3(duckdb.connect()) if owns_con else con
    try:
        excluded_cols = {"exchange", "symbol", "filename"}
        desc_rows = active_con.execute(
            f"DESCRIBE SELECT * FROM read_parquet({_sql_quote(s3_glob)}, union_by_name=true)"
        ).fetchall()
        select_cols = [row[0] for row in desc_rows if row[0] not in excluded_cols]
        if "date" not in select_cols:
            raise RuntimeError(
                f"Cannot remove date range for {symbol}: required 'date' column missing in {s3_glob} "
                f"(found: {select_cols})"
            )

        cols_sql = ", ".join(_sql_ident(col) for col in select_cols)
        full_df = active_con.execute(f"""
            SELECT {cols_sql}
            FROM (
                SELECT
                    *,
                    ROW_NUMBER() OVER (
                        PARTITION BY date
                        ORDER BY
                            COALESCE(
                                TRY_CAST(regexp_extract(filename, {_sql_quote(_PART_ID_REGEX)}, 1) AS BIGINT),
                                -1
                            ) DESC,
                            filename DESC
                    ) AS _rn
                FROM read_parquet({_sql_quote(s3_glob)}, union_by_name=true, filename=true)
            )
            WHERE _rn = 1
            ORDER BY date
        """).df()

        if full_df.empty:
            print(f"No rows found for symbol={symbol} at {s3_url}")
            return {
                "original_rows": 0,
                "removed_rows": 0,
                "kept_rows": 0,
                "deleted_keys": 0,
                "aborted": False,
                "dry_run": dry_run,
            }

        full_df["date"] = pd.to_datetime(full_df["date"], utc=True)
        full_df = full_df.set_index("date")

        # 3. Compute exact UTC inclusive filter
        in_range = pd.Series(True, index=full_df.index)
        if start_utc is not None:
            in_range &= full_df.index >= pd.Timestamp(start_utc)
        if end_utc is not None:
            in_range &= full_df.index <= pd.Timestamp(end_utc)

        original_rows = len(full_df)
        removed_rows = int(in_range.sum())
        kept_df = full_df.loc[~in_range]
        kept_rows = len(kept_df)

        start_label = start_utc.isoformat() if start_utc is not None else "-inf"
        end_label = end_utc.isoformat() if end_utc is not None else "+inf"

        # 4. Safe no-op if nothing matched
        if removed_rows == 0:
            print(
                f"No rows matched UTC range [{start_label}, {end_label}] for {symbol} at {s3_url} "
                f"(original_rows={original_rows})."
            )
            return {
                "original_rows": original_rows,
                "removed_rows": 0,
                "kept_rows": kept_rows,
                "deleted_keys": 0,
                "aborted": False,
                "dry_run": dry_run,
            }

        # 5. Preview affected scope
        print(f"\nDate-range removal preview for {s3_url}:")
        print(f"  UTC range (inclusive): [{start_label}, {end_label}]")
        print(f"  original_rows:         {original_rows}")
        print(f"  removed_rows:          {removed_rows}")
        print(f"  kept_rows:             {kept_rows}")
        print(f"  Part objects to supersede ({len(old_keys)}):")
        for k in old_keys:
            print(f"    {k}")

        if dry_run:
            print("\n[DRY RUN] No data was written or deleted.")
            return {
                "original_rows": original_rows,
                "removed_rows": removed_rows,
                "kept_rows": kept_rows,
                "deleted_keys": 0,
                "aborted": False,
                "dry_run": True,
            }

        # 6. Interactive confirmation unless --yes
        if not assume_yes:
            if kept_rows == 0:
                print(
                    "\n⚠  WARNING: 100% of rows for this symbol fall within the range and "
                    "ALL part files will be permanently deleted."
                )
            try:
                answer = input(
                    f"\n⚠  This action is IRREVERSIBLE. "
                    f"Type the symbol '{symbol}' to confirm removal: "
                ).strip()
            except (EOFError, KeyboardInterrupt):
                print("\nAborted.")
                return {
                    "original_rows": original_rows,
                    "removed_rows": removed_rows,
                    "kept_rows": kept_rows,
                    "deleted_keys": 0,
                    "aborted": True,
                    "dry_run": False,
                }

            if answer != symbol:
                print("Confirmation did not match. Aborted — nothing was modified.")
                return {
                    "original_rows": original_rows,
                    "removed_rows": removed_rows,
                    "kept_rows": kept_rows,
                    "deleted_keys": 0,
                    "aborted": True,
                    "dry_run": False,
                }

        # 7. Stage remaining rows (if any), validate, promote, and delete snapshotted old_keys
        if kept_rows > 0:
            existing_names = {k.rsplit("/", 1)[-1] for k in old_keys}
            ts_ms = int(time.time() * 1000)
            part_name = f"part.{ts_ms}.parquet"
            while part_name in existing_names:
                ts_ms += 1
                part_name = f"part.{ts_ms}.parquet"

            staging_filename = f".staging.part.{ts_ms}.parquet"
            staging_key = f"{prefix}{staging_filename}"
            staging_path = f"{s3_prefix}/{staging_filename}"
            new_key = f"{prefix}{part_name}"
            new_path = f"{s3_prefix}/{part_name}"

            expected_min = _normalize_duckdb_dt(kept_df.index.min().to_pydatetime())
            expected_max = _normalize_duckdb_dt(kept_df.index.max().to_pydatetime())

            try:
                write_parquet_to_s3(kept_df, staging_path)
            except Exception:
                with contextlib.suppress(Exception):
                    delete_s3_keys(bucket, [staging_key], expected_prefix=prefix)
                raise

            try:
                staging_count, staging_min, staging_max = get_count_and_bounds_s3(active_con, staging_path)
            except Exception as exc:
                with contextlib.suppress(Exception):
                    delete_s3_keys(bucket, [staging_key], expected_prefix=prefix)
                raise RuntimeError(
                    f"Date-range removal validation FAILED for {symbol}: "
                    f"could not read staging object {staging_filename}: {exc}. "
                    "Old parts have NOT been deleted."
                ) from exc

            if (
                staging_count != kept_rows
                or kept_rows + removed_rows != original_rows
                or (staging_min, staging_max) != (expected_min, expected_max)
            ):
                with contextlib.suppress(Exception):
                    delete_s3_keys(bucket, [staging_key], expected_prefix=prefix)
                raise RuntimeError(
                    f"Date-range removal validation FAILED for {symbol}: "
                    f"staging_count={staging_count} (expected kept_rows={kept_rows}), "
                    f"staging_bounds=({staging_min}, {staging_max}) "
                    f"(expected ({expected_min}, {expected_max})), "
                    f"original_rows={original_rows}, removed_rows={removed_rows}. "
                    "Old parts have NOT been deleted."
                )

            try:
                copy_s3_object(bucket, staging_key, new_key)
            except Exception:
                with contextlib.suppress(Exception):
                    delete_s3_keys(bucket, [staging_key], expected_prefix=prefix)
                raise

            try:
                post_count = count_rows_s3(active_con, new_path, raise_on_error=True)
            except Exception as exc:
                with contextlib.suppress(Exception):
                    delete_s3_keys(bucket, [new_key, staging_key], expected_prefix=prefix)
                raise RuntimeError(
                    f"Date-range removal validation FAILED for {symbol}: "
                    f"could not verify promoted part {part_name}: {exc}. "
                    "Old parts have NOT been deleted."
                ) from exc

            if post_count != kept_rows or kept_rows + removed_rows != original_rows:
                with contextlib.suppress(Exception):
                    delete_s3_keys(bucket, [new_key, staging_key], expected_prefix=prefix)
                raise RuntimeError(
                    f"Date-range removal validation FAILED for {symbol}: "
                    f"expected kept_rows={kept_rows}, post_count={post_count}, "
                    f"original_rows={original_rows}, removed_rows={removed_rows}. "
                    "Old parts have NOT been deleted."
                )

            keys_to_delete = [*old_keys, staging_key]
            total_deleted = delete_s3_keys(bucket, keys_to_delete, expected_prefix=prefix)
            if total_deleted != len(keys_to_delete):
                raise RuntimeError(
                    f"Date-range removal cleanup incomplete for {symbol}: "
                    f"deleted {total_deleted}/{len(keys_to_delete)} objects. "
                    f"New part {part_name} is intact; inspect {s3_prefix}."
                )
            deleted = len(old_keys)
            print(f"\n✓ Wrote {kept_rows} kept row(s) → {new_path} and deleted {deleted} old part(s) and staging")
        else:
            # 8. 100% matched: delete ONLY snapshotted old_keys (part.*.parquet), keeping non-part objects intact
            deleted = delete_s3_keys(bucket, old_keys, expected_prefix=prefix)
            if deleted != len(old_keys):
                raise RuntimeError(
                    f"Date-range removal cleanup incomplete for {symbol}: "
                    f"deleted {deleted}/{len(old_keys)} old part files; inspect {s3_prefix}."
                )
            print(f"\n✓ Removed all {removed_rows} row(s); deleted {deleted} part file(s) for symbol={symbol}")

        return {
            "original_rows": original_rows,
            "removed_rows": removed_rows,
            "kept_rows": kept_rows,
            "deleted_keys": deleted,
            "aborted": False,
            "dry_run": False,
        }
    finally:
        if owns_con:
            active_con.close()


# ── Main ─────────────────────────────────────────────────────────────────────

def run(argv: Sequence[str] | None = None) -> None:
    """Main entry point (registered as `binance-remove-symbol-s3` CLI)."""
    args = parse_arguments(argv)

    try:
        validate_s3_root(args.price_root)
        validate_s3_segment(args.exchange, "exchange")
        validate_s3_segment(args.symbol, "symbol")
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)

    try:
        start_dt = _parse_utc_bound(args.start_date, is_end=False) if args.start_date is not None else None
        end_dt = _parse_utc_bound(args.end_date, is_end=True) if args.end_date is not None else None
        if start_dt is not None and end_dt is not None and start_dt > end_dt:
            raise ValueError(
                f"--start-date ({start_dt.isoformat()}) must be <= --end-date ({end_dt.isoformat()})."
            )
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

    if start_dt is not None or end_dt is not None:
        try:
            result = remove_date_range_for_symbol(
                bucket=args.bucket,
                price_root=args.price_root,
                exchange=args.exchange,
                symbol=args.symbol,
                start_dt=start_dt,
                end_dt=end_dt,
                dry_run=args.dry_run,
                assume_yes=args.yes,
            )
        except Exception as e:
            err = readable_error(e, __file__)
            print(f"✗ Date-range removal failed: {err}")
            sys.exit(1)

        if result["dry_run"] or result["aborted"] or result["removed_rows"] == 0:
            sys.exit(0)
        return

    prefix = f"{args.price_root}/exchange={args.exchange}/symbol={args.symbol}/"
    validate_symbol_scoped_prefix(prefix)
    s3_url = f"s3://{args.bucket}/{prefix}"

    # ── List objects to be deleted ────────────────────────────────────────────
    try:
        s3 = _boto3_client()
        keys = []
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=args.bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                keys.append(obj["Key"])
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"Error listing objects: {err}")
        sys.exit(1)

    if not keys:
        print(f"No data found for symbol={args.symbol} at {s3_url}")
        print("Nothing to remove.")
        sys.exit(0)

    # ── Confirmation prompt ───────────────────────────────────────────────────
    print(f"\nObjects to be permanently deleted from {s3_url}:")
    for k in keys:
        print(f"  {k}")
    print(f"\nTotal: {len(keys)} object(s)")

    if args.dry_run:
        print("\n[DRY RUN] No objects were deleted.")
        sys.exit(0)

    if not args.yes:
        try:
            answer = input(
                f"\n⚠  This action is IRREVERSIBLE. "
                f"Type the symbol '{args.symbol}' to confirm deletion: "
            ).strip()
        except (EOFError, KeyboardInterrupt):
            print("\nAborted.")
            sys.exit(0)

        if answer != args.symbol:
            print("Confirmation did not match. Aborted — nothing was deleted.")
            sys.exit(0)

    # ── Delete ────────────────────────────────────────────────────────────────
    try:
        deleted = delete_s3_keys(args.bucket, keys, expected_prefix=prefix)
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"✗ Deletion failed: {err}")
        sys.exit(1)

    if deleted != len(keys):
        print(
            f"✗ Deletion incomplete for symbol={args.symbol}: "
            f"deleted {deleted}/{len(keys)} object(s); inspect {s3_url}."
        )
        sys.exit(1)

    print(f"\n✓ Deleted {deleted} object(s) for symbol={args.symbol}")
    print(f"  `binance-auto-update-s3` will no longer track {args.symbol}.")


if __name__ == "__main__":
    run()
