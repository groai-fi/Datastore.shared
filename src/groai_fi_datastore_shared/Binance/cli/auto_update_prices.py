"""
Auto update prices for all symbols

Usage (installed CLI):
    binance-auto-update --exchange Binance --path /data/prices_v3.parquet

Usage (direct):
    python -m groai_fi_datastore_shared.Binance.cli.auto_update_prices --exchange Binance --path /data/...
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd

# Import from installed package
from groai_fi_datastore_shared.Binance import BinanceMarketDataDownloader, helper
from groai_fi_datastore_shared.Binance.cli.shared import (
    copy_dir,
    get_active_spot_symbols,
    parse_skip_symbols,
    validate_spot_only_target,
)
from groai_fi_datastore_shared.Binance.utils import readable_error


def parse_arguments(argv=None):
    parser = argparse.ArgumentParser(
        description='Auto update Binance price data for all discovered symbols'
    )
    parser.add_argument(
        '--exchange', type=str, required=False, default='Binance',
        help='Exchange name (default: Binance)'
    )
    parser.add_argument(
        '--path', type=str, required=True,
        help='Absolute path to the price root directory, e.g. /data/prices_v3.parquet'
    )
    parser.add_argument(
        '--tframe', type=str, default='1m',
        help='Kline timeframe (default: 1m)'
    )
    parser.add_argument(
        '--skip-symbols', type=str, default='',
        help='Comma-separated symbols to skip (e.g. LUNAUSDT,FTTUSDT)'
    )
    parser.add_argument(
        '--include-inactive', action='store_true',
        help='Bypass Binance exchangeInfo TRADING check and attempt all symbols'
    )
    return parser.parse_args(argv)


def get_last_date(symbol_path):
    """Get the last date from parquet files"""
    try:
        # Optimization: Find the last partition file and read only that
        files = list(symbol_path.glob("part.*.parquet"))
        if not files:
            # Fallback for non-partitioned or standard read if no parts found
            if not any(symbol_path.iterdir()):
                return None
            df = pd.read_parquet(symbol_path, engine='pyarrow')
        else:
            # Sort by partition number (part.N.parquet)
            try:
                files.sort(key=lambda x: int(x.name.split('.')[1]))
                last_file = files[-1]
                # Read only the last file
                df = pd.read_parquet(last_file, engine='pyarrow')
            except Exception as e:
                print(f"Warning: Error identifying last partition in {symbol_path}: {e}. Reading full dir.")
                df = pd.read_parquet(symbol_path, engine='pyarrow')

        if df.empty:
            return None

        # Assume index is date or 'date' column exists 
        if 'date' in df.columns:
            last_date = df['date'].max()
        elif isinstance(df.index, pd.DatetimeIndex):
            last_date = df.index.max()
        else:
            print(f"Warning: Could not determine date column for {symbol_path}")
            return None

        return last_date
    except Exception as e:
        print(f"Error reading parquet {symbol_path}: {e}")
        return None


def download_symbol(symbol, start_date, price_root, tframe):
    """Download price data for a symbol"""
    import logging
    _null_logger = logging.getLogger(f"binance.autoupdate.{symbol}")
    _null_logger.addHandler(logging.NullHandler())
    try:
        print(f"  Downloading from {start_date.strftime('%Y/%m/%d')}...")
        result = BinanceMarketDataDownloader.catchup_price_binance(
            symbol=symbol,
            kline_tframe=tframe,
            default_download_start_date=start_date,
            price_root_dir=price_root,
            logger=_null_logger
        )
        return result is not None
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"  Error: {err}")
        return False


def merge_symbol(symbol, exchange, price_root):
    """Merge and compact price data for a symbol"""
    import logging
    _null_logger = logging.getLogger(f"binance.merge.{symbol}")
    _null_logger.addHandler(logging.NullHandler())
    try:
        print("  Merging and compacting...")
        price_dir_full = f"{price_root}/exchange={exchange}/symbol={symbol}"
        
        # Backup
        now_str = dt.datetime.now().strftime('%Y%m%dT%H%M%S')
        backup_dir = f"{price_dir_full}_{now_str}"

        # Load prices
        price_dd = helper.load_base_price(
            exchange=exchange,
            symbol=symbol,
            price_data_path=price_root,
            interval_base="1m",
            cols=None,
            index=False
        )
        if price_dd is None:
            print(f"  Error: Failed to load price data for {symbol}")
            return False
        try:
            copy_dir(price_dir_full, backup_dir, _null_logger)
            print(f'  Backup → {backup_dir}')
        except Exception as e:
            err = readable_error(e, __file__)
            print(f'  Warning: Backup failed: {err}')
        price_pd = price_dd.compute()
        
        # Reset index if needed
        if price_pd.index.name in [None, '__null_dask_index__']:
            price_pd = price_pd.reset_index(drop=True)

        # Ensure required columns
        if 'exchange' not in price_pd.columns:
            price_pd['exchange'] = exchange
        if 'symbol' not in price_pd.columns:
            price_pd['symbol'] = symbol
        
        # Set date as index
        if 'date' in price_pd.columns and price_pd.index.name != 'date':
            price_pd.set_index('date', inplace=True)

        # Save merged
        helper.save_price_parquet(
            price_pd,
            price_dir_full,
            append=False,
            overwrite=True,
            n_partitions=10
        )
        print(f'  ✓ Saved merged data to {price_dir_full}')
        return True
    except Exception as e:
        err = readable_error(e, __file__)
        print(f"  Error: {err}")
        return False


def get_earliest_date(symbol, tframe):
    """Get the earliest available date for a symbol from Binance API"""
    try:
        from binance.client import Client

        client = Client(os.getenv("BINANCE_API_KEY"), os.getenv("BINANCE_API_SECRET"), testnet=False)
        first_candle = client.get_klines(symbol=symbol, interval=tframe, startTime=0, limit=1)

        if first_candle and len(first_candle) > 0:
            # First element is open time in milliseconds
            first_timestamp_ms = first_candle[0][0]
            first_date = datetime.fromtimestamp(first_timestamp_ms / 1000)
            print(f"  Earliest available date for {symbol}: {first_date}")
            return first_date
        else:
            print(f"  Warning: No candles found for {symbol}, using default date")
            return datetime(2013, 1, 1)

    except Exception as e:
        print(f"  Warning: Failed to fetch earliest timestamp for {symbol}: {e}. Using default date.")
        return datetime(2013, 1, 1)


def main(argv=None):
    """Main entry point (registered as `binance-auto-update` CLI)"""
    args = parse_arguments(argv)
    exchange = args.exchange
    price_root = args.path
    tframe = args.tframe
    try:
        validate_spot_only_target(exchange, price_root, "binance-auto-update")
    except ValueError as e:
        print(f"Error: {e}")
        sys.exit(1)
    exchange_dir = Path(price_root) / f"exchange={exchange}"

    if not exchange_dir.exists():
        print(f"Error: Exchange directory not found at {exchange_dir}")
        sys.exit(1)

    # 1. Discover Symbols
    discovered_symbols = []
    for symbol_dir in exchange_dir.iterdir():
        if symbol_dir.is_dir() and symbol_dir.name.startswith("symbol="):
            symbol = symbol_dir.name.replace("symbol=", "")
            discovered_symbols.append(symbol)

    if not discovered_symbols:
        print("No symbols found in exchange directory")
        sys.exit(0)

    print(f"Found {len(discovered_symbols)} symbols: {', '.join(discovered_symbols[:10])}")
    if len(discovered_symbols) > 10:
        print(f"  ... and {len(discovered_symbols) - 10} more")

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

    # 2. Process each symbol
    success_count = 0
    skipped_count = 0
    fail_count = 0

    for symbol in discovered_symbols:
        print(f"\n{'='*60}")
        print(f"Processing {symbol}")
        print(f"{'='*60}")

        if symbol.upper() in skip_symbols:
            print(f"  Skipping {symbol} (--skip-symbols)")
            skipped_count += 1
            continue

        if active_symbols is not None and symbol not in active_symbols:
            print(f"  Skipping {symbol} (delisted/inactive on Binance; historical data preserved)")
            skipped_count += 1
            continue

        symbol_path = exchange_dir / f"symbol={symbol}"

        # Get last date
        last_date = get_last_date(symbol_path)

        if last_date is None:
            print(f"Could not determine last date for {symbol}, fetching earliest from Binance API...")
            start_date = get_earliest_date(symbol, tframe)
            print(f"Starting from earliest available: {start_date.strftime('%Y/%m/%d')}")
        else:
            # Add 1 day to last date
            next_date = pd.Timestamp(last_date) + timedelta(days=1)
            start_date = next_date.to_pydatetime()
            print(f"Last date: {last_date}, starting from: {start_date.strftime('%Y/%m/%d')}")

        # 3. Download
        if not download_symbol(symbol, start_date, price_root, tframe):
            print(f"✗ Download failed for {symbol}, skipping merge")
            fail_count += 1
            continue

        # 4. Merge if too many parquet files
        num_parquets = len(list(symbol_path.glob("part.*.parquet")))
        if num_parquets > 50:
            if not merge_symbol(symbol, exchange, price_root):
                print(f"✗ Merge failed for {symbol}")
                fail_count += 1
                continue
        else:
            print(f"Skipping merge, only {num_parquets} parquet files (threshold: 50)")

        print(f"✓ Successfully updated {symbol}")
        success_count += 1

    print(f"\n{'='*60}")
    print("Auto update completed!")
    print(f"  Success: {success_count}")
    print(f"  Skipped: {skipped_count}")
    print(f"  Failed:  {fail_count}")
    print(f"  Total:   {len(discovered_symbols)}")
    print(f"{'='*60}")

    sys.exit(1 if fail_count > 0 else 0)


if __name__ == "__main__":
    main()
