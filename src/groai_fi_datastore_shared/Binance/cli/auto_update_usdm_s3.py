"""
Auto-update all Binance USD-M Perpetual symbols (1m klines & funding rates) on S3.

Discovers every symbol tracked under the configured USD-M S3 prefixes, checks
Binance ``futures_exchange_info`` once to skip delisted/inactive contracts
(preserving historical Parquet data), downloads gaps via the USD-M S3 downloaders,
and compacts with ``merge_parquet_prices_s3`` when part counts exceed ``--merge-threshold``.

Usage (installed CLI):
    binance-auto-update-usdm-s3 --bucket my-bucket
    binance-auto-update-usdm-s3 --bucket my-bucket --dataset klines
    binance-auto-update-usdm-s3 --bucket my-bucket --dataset funding

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.auto_update_usdm_s3
"""
from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
    get_active_usdm_symbols,
)
from groai_fi_datastore_shared.Binance.cli.download_funding_rate_binance_s3 import (
    run_for_symbol as download_funding_symbol,
)
from groai_fi_datastore_shared.Binance.cli.download_usdm_binance_s3 import (
    run_for_symbol as download_usdm_symbol,
)
from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
    run_for_symbol as merge_symbol,
)
from groai_fi_datastore_shared.Binance.cli.s3_utils import (
    count_parts_s3,
    list_s3_symbols,
)
from groai_fi_datastore_shared.Binance.cli.shared import parse_skip_symbols
from groai_fi_datastore_shared.Binance.utils import readable_error


def parse_arguments(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Auto-update Binance USD-M Perpetual 1m klines and funding rates on S3."
    )
    parser.add_argument(
        "--bucket",
        type=str,
        default=os.environ.get("S3_BUCKET_NAME", ""),
        help="S3 bucket name (default: $S3_BUCKET_NAME)",
    )
    parser.add_argument(
        "--dataset",
        choices=("all", "klines", "funding"),
        default="all",
        help="Which USD-M datasets to update (default: all)",
    )
    parser.add_argument(
        "--price-root",
        type=str,
        default="usdm_perp_1m_v3.parquet",
        help="Root prefix for USD-M 1m klines (default: usdm_perp_1m_v3.parquet)",
    )
    parser.add_argument(
        "--funding-root",
        type=str,
        default="usdm_perp_funding_v3.parquet",
        help="Root prefix for USD-M funding rates (default: usdm_perp_funding_v3.parquet)",
    )
    parser.add_argument(
        "--exchange",
        type=str,
        default="BinanceUSDM",
        help="Exchange label (default: BinanceUSDM)",
    )
    parser.add_argument(
        "--merge-threshold",
        type=int,
        default=50,
        help="Part count that triggers a merge (default: 50)",
    )
    parser.add_argument(
        "--no-delete-parts",
        action="store_true",
        help="Skip deleting old parts after merge (debug opt-out, passed to merge)",
    )
    parser.add_argument(
        "--pause",
        type=float,
        default=0.15,
        help="Seconds to sleep between paginated API requests (default: 0.15)",
    )
    parser.add_argument(
        "--chunk-rows",
        type=int,
        default=100_000,
        help="Upload a Parquet part file every N rows during backfills (default: 100000)",
    )
    parser.add_argument(
        "--skip-symbols",
        type=str,
        default="",
        help="Comma-separated symbols to skip (e.g. LUNAUSDT,FTTUSDT)",
    )
    parser.add_argument(
        "--include-inactive",
        action="store_true",
        help="Bypass Binance futures_exchange_info TRADING check and attempt all symbols",
    )
    return parser.parse_args(argv)


def _validate_usdm_args(args: argparse.Namespace) -> None:
    if not args.bucket:
        raise ValueError("S3 bucket not specified. Set --bucket or $S3_BUCKET_NAME.")
    if str(args.exchange).strip().lower() == "binance":
        raise ValueError(
            "binance-auto-update-usdm-s3 is for USD-M Futures (e.g. --exchange BinanceUSDM). "
            "Use binance-auto-update-s3 for Spot."
        )
    if args.dataset in ("all", "klines"):
        parts = {p.lower() for p in Path(str(args.price_root).rstrip("/\\")).parts}
        if "prices_v3.parquet" in parts:
            raise ValueError(
                "binance-auto-update-usdm-s3 cannot target Spot root 'prices_v3.parquet' via --price-root."
            )
    if args.dataset in ("all", "funding"):
        parts = {p.lower() for p in Path(str(args.funding_root).rstrip("/\\")).parts}
        if "prices_v3.parquet" in parts:
            raise ValueError(
                "binance-auto-update-usdm-s3 cannot target Spot root 'prices_v3.parquet' via --funding-root."
            )
    if args.merge_threshold < 0:
        raise ValueError(f"--merge-threshold must be >= 0, got {args.merge_threshold}.")
    if args.chunk_rows <= 0:
        raise ValueError(f"--chunk-rows must be > 0, got {args.chunk_rows}.")
    if args.pause < 0:
        raise ValueError(f"--pause must be >= 0, got {args.pause}.")


def main(argv: Sequence[str] | None = None) -> None:
    """Main entry point (registered as `binance-auto-update-usdm-s3` CLI)."""
    args = parse_arguments(argv)

    try:
        _validate_usdm_args(args)
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)

    enabled_datasets: list[tuple[str, str]] = []
    if args.dataset in ("all", "klines"):
        enabled_datasets.append(("klines", args.price_root))
    if args.dataset in ("all", "funding"):
        enabled_datasets.append(("funding", args.funding_root))

    discovered: list[tuple[str, str, list[str]]] = []
    total_symbols = 0
    for kind, root in enabled_datasets:
        print(
            f"\nDiscovering USD-M {kind} symbols on "
            f"s3://{args.bucket}/{root}/exchange={args.exchange}/..."
        )
        try:
            symbols = list_s3_symbols(args.bucket, root, args.exchange)
        except Exception as e:
            err = readable_error(e, __file__)
            print(f"Error: Symbol discovery failed for {kind} ({root}): {err}")
            sys.exit(1)

        if symbols:
            preview = ", ".join(symbols[:10])
            suffix = f" … and {len(symbols) - 10} more" if len(symbols) > 10 else ""
            print(f"Found {len(symbols)} {kind} symbol(s): {preview}{suffix}")
        else:
            print(f"No {kind} symbols found under {root}.")

        discovered.append((kind, root, symbols))
        total_symbols += len(symbols)

    if total_symbols == 0:
        print(
            "No USD-M symbols found on S3. Use `binance-download-usdm-perp-1m-s3` or "
            "`binance-download-usdm-perp-funding-s3` to add a symbol first."
        )
        sys.exit(0)

    skip_symbols = parse_skip_symbols(args.skip_symbols)
    active_symbols: set[str] | None = None
    if not args.include_inactive:
        try:
            active_symbols = get_active_usdm_symbols()
            print(f"Loaded {len(active_symbols)} active TRADING USD-M contract(s) from Binance.")
        except Exception as e:
            err = readable_error(e, __file__)
            print(f"Error: Failed to fetch active USD-M symbols from Binance futures_exchange_info: {err}")
            sys.exit(1)

    success_count = 0
    skipped_count = 0
    fail_count = 0

    for kind, root, symbols in discovered:
        for symbol in symbols:
            print(f"\n{'=' * 60}")
            print(f"Processing USD-M {kind}: {symbol}")
            print(f"{'=' * 60}")

            if symbol in skip_symbols:
                print(f"  Skipping {symbol} (--skip-symbols)")
                skipped_count += 1
                continue

            if active_symbols is not None and symbol not in active_symbols:
                print(
                    f"  Skipping {symbol} (delisted/inactive on Binance USD-M; "
                    "historical data preserved)"
                )
                skipped_count += 1
                continue

            try:
                if kind == "klines":
                    rows = download_usdm_symbol(
                        symbol=symbol,
                        tframe="1m",
                        bucket=args.bucket,
                        price_root=root,
                        start_date_fallback=datetime(2020, 1, 1),
                        exchange=args.exchange,
                        pause=args.pause,
                        chunk_rows=args.chunk_rows,
                    )
                else:
                    rows = download_funding_symbol(
                        symbol=symbol,
                        bucket=args.bucket,
                        funding_root=root,
                        start_date_fallback=datetime(2019, 9, 1),
                        exchange=args.exchange,
                        pause=args.pause,
                        chunk_rows=args.chunk_rows,
                    )
                print(f"  Downloaded: {rows} new rows")
            except Exception as e:
                err = readable_error(e, __file__)
                print(f"  ✗ Download failed: {err}")
                fail_count += 1
                continue

            try:
                part_count = count_parts_s3(args.bucket, root, args.exchange, symbol)
                print(f"  Part count: {part_count} (threshold: {args.merge_threshold})")

                if part_count > args.merge_threshold:
                    print("  Merging...")
                    merged = merge_symbol(
                        symbol=symbol,
                        bucket=args.bucket,
                        price_root=root,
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

            print(f"  ✓ {symbol} ({kind}) updated successfully")
            success_count += 1

    print(f"\n{'=' * 60}")
    print("USD-M auto update completed!")
    print(f"  Success: {success_count}")
    print(f"  Skipped: {skipped_count}")
    print(f"  Failed:  {fail_count}")
    print(f"  Total:   {total_symbols}")
    print(f"{'=' * 60}")

    sys.exit(1 if fail_count > 0 else 0)


if __name__ == "__main__":
    main()
