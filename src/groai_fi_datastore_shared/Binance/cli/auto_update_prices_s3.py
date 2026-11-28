"""
Auto-update all Binance symbols tracked on S3.

Discovers every symbol present on S3 (via boto3 prefix listing), finds
the last recorded date for each (via DuckDB MAX query), downloads the gap
from the Binance API, and merges when the part count exceeds a threshold.

This is the S3 counterpart of auto_update_prices.py.

Relationship to other scripts
-------------------------------
  download_price_binance_s3.run_for_symbol()  ← called in-process (no subprocess)
  merge_parquet_prices_s3.run_for_symbol()    ← called in-process (no subprocess)

Symbol discovery
-----------------
Symbols are discovered by listing S3 prefixes — no local filesystem or config
file is needed. Adding a new symbol is done by running:
    binance-download-price-s3 --symbol NEWTOKEN --start-date YYYY/MM/DD
After that, this script will automatically include it on the next run.

Usage (installed CLI):
    binance-auto-update-s3

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.auto_update_prices_s3

Required env vars:
    S3_ENDPOINT_URL, S3_BUCKET_NAME, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY
    BINANCE_API_KEY, BINANCE_API_SECRET
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime

from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
    run_for_symbol as download_symbol,
)
from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
    run_for_symbol as merge_symbol,
)
from groai_fi_datastore_shared.Binance.cli.s3_utils import (
    count_parts_s3,
    list_s3_symbols,
)
from groai_fi_datastore_shared.Binance.cli.shared import (
    get_active_spot_symbols,
    parse_skip_symbols,
    validate_spot_only_target,
)
from groai_fi_datastore_shared.Binance.utils import readable_error

# ── Argument parsing ─────────────────────────────────────────────────────────

def parse_arguments(argv=None):
    parser = argparse.ArgumentParser(
        description="Auto-update all Binance symbols tracked on S3."
    )
    parser.add_argument("--bucket", type=str,
                        default=os.environ.get("S3_BUCKET_NAME", ""),
                        help="S3 bucket name (default: $S3_BUCKET_NAME)")
    parser.add_argument("--price-root", type=str, default="prices_v3.parquet",
                        help="Root prefix inside the bucket (default: prices_v3.parquet)")
    parser.add_argument("--tframe", type=str, default="1m",
                        help="Kline timeframe (default: 1m)")
    parser.add_argument("--exchange", type=str, default="Binance",
                        help="Exchange label (default: Binance)")
    parser.add_argument("--merge-threshold", type=int, default=50,
                        help="Part count that triggers a merge (default: 50)")
    parser.add_argument("--no-delete-parts", action="store_true",
                        help="Skip deleting old parts after merge (debug opt-out, passed to merge)")
    parser.add_argument("--skip-symbols", type=str, default="",
                        help="Comma-separated symbols to skip (e.g. LUNAUSDT,FTTUSDT)")
    parser.add_argument("--include-inactive", action="store_true",
                        help="Bypass Binance exchangeInfo TRADING check and attempt all symbols")
    return parser.parse_args(argv)


# ── Main ─────────────────────────────────────────────────────────────────────

def main(argv=None):
    """Main entry point (registered as `binance-auto-update-s3` CLI)."""
    args = parse_arguments(argv)

    try:
        validate_spot_only_target(args.exchange, args.price_root, "binance-auto-update-s3")
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)

    if not args.bucket:
        print("Error: S3 bucket not specified. Set --bucket or $S3_BUCKET_NAME.")
        sys.exit(1)

    if args.merge_threshold < 0:
        print(f"Error: --merge-threshold must be >= 0, got {args.merge_threshold}.")
        sys.exit(1)

    # ── Step 1: Discover symbols ──────────────────────────────────────────────
    print(f"\nDiscovering symbols on s3://{args.bucket}/{args.price_root}/exchange={args.exchange}/...")
    try:
        symbols = list_s3_symbols(args.bucket, args.price_root, args.exchange)
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"Error: Symbol discovery failed: {err}")
        sys.exit(1)

    if not symbols:
        print("No symbols found on S3. Use `binance-download-price-s3` to add a symbol first.")
        sys.exit(0)

    print(f"Found {len(symbols)} symbol(s): {', '.join(symbols[:10])}", end="")
    if len(symbols) > 10:
        print(f" … and {len(symbols) - 10} more")
    else:
        print()

    skip_symbols = parse_skip_symbols(args.skip_symbols)
    active_symbols = None
    if not args.include_inactive:
        try:
            active_symbols = get_active_spot_symbols()
            print(f"Loaded {len(active_symbols)} active TRADING Spot symbol(s) from Binance.")
        except Exception as e:
            err = readable_error(e, __file__)
            print(f"Error: Failed to fetch active Spot symbols from Binance exchangeInfo: {err}")
            sys.exit(1)

    # ── Step 2: Process each symbol ───────────────────────────────────────────
    success_count = 0
    skipped_count = 0
    fail_count    = 0

    for symbol in symbols:
        print(f"\n{'=' * 60}")
        print(f"Processing {symbol}")
        print(f"{'=' * 60}")

        if symbol.upper() in skip_symbols:
            print(f"  Skipping {symbol} (--skip-symbols)")
            skipped_count += 1
            continue

        if active_symbols is not None and symbol not in active_symbols:
            print(f"  Skipping {symbol} (delisted/inactive on Binance; historical data preserved)")
            skipped_count += 1
            continue

        # Download
        try:
            rows = download_symbol(
                symbol=symbol,
                tframe=args.tframe,
                bucket=args.bucket,
                price_root=args.price_root,
                start_date_fallback=datetime(2018, 3, 1),
                exchange=args.exchange,
            )
            print(f"  Downloaded: {rows} new rows")
        except Exception as e:
            err = readable_error(e, __file__)
            print(f"  ✗ Download failed: {err}")
            fail_count += 1
            continue

        # Merge if needed
        try:
            part_count = count_parts_s3(args.bucket, args.price_root, args.exchange, symbol)
            print(f"  Part count: {part_count} (threshold: {args.merge_threshold})")

            if part_count > args.merge_threshold:
                print("  Merging...")
                merged = merge_symbol(
                    symbol=symbol,
                    bucket=args.bucket,
                    price_root=args.price_root,
                    exchange=args.exchange,
                    no_delete_parts=args.no_delete_parts,
                )
                if merged:
                    print("  ✓ Merged → part.00000.parquet")
                else:
                    print("  Nothing to merge (0 rows found)")
            else:
                print("  Skipping merge (below threshold)")
        except Exception as e:
            err = readable_error(e, __file__)
            print(f"  ✗ Merge failed: {err}")
            fail_count += 1
            continue

        print(f"  ✓ {symbol} updated successfully")
        success_count += 1

    # ── Step 3: Summary ───────────────────────────────────────────────────────
    print(f"\n{'=' * 60}")
    print("Auto update completed!")
    print(f"  Success: {success_count}")
    print(f"  Skipped: {skipped_count}")
    print(f"  Failed:  {fail_count}")
    print(f"  Total:   {len(symbols)}")
    print(f"{'=' * 60}")

    sys.exit(1 if fail_count > 0 else 0)


if __name__ == "__main__":
    main()
