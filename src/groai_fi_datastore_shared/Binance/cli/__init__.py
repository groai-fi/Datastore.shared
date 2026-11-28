"""
Binance CLI Entry Scripts

This package contains installed entry-point scripts for the Binance module.
All scripts are self-contained and use absolute package imports.

Local entry points (registered in pyproject.toml):
    binance-download-price            → download_price_binance:run
    binance-merge-parquet             → merge_parquet_prices:run
    binance-auto-update               → auto_update_prices:main
    binance-list-symbols              → list_symbols:run
    binance-remove-symbol             → remove_symbol:run
    binance-download-usdm-perp-1m     → download_usdm_binance:run
    binance-download-usdm-perp-funding → download_funding_rate_binance:run
    binance-resample-usdm             → usdm_resample:run

S3 entry points (registered in pyproject.toml):
    binance-download-price-s3            → download_price_binance_s3:run
    binance-merge-parquet-s3             → merge_parquet_prices_s3:run
    binance-auto-update-s3               → auto_update_prices_s3:main
    binance-list-symbols-s3              → list_symbols_s3:run
    binance-remove-symbol-s3             → remove_symbol_s3:run
    binance-backfill-fix-s3              → backfill_fix_s3:run
    binance-download-usdm-perp-1m-s3     → download_usdm_binance_s3:run
    binance-download-usdm-perp-funding-s3 → download_funding_rate_binance_s3:run
    binance-auto-update-usdm-s3          → auto_update_usdm_s3:main
"""

__all__ = [
    "auto_update_prices",
    "auto_update_prices_s3",
    "auto_update_usdm_s3",
    "backfill_fix_s3",
    "download_funding_rate_binance",
    "download_funding_rate_binance_s3",
    "download_price_binance",
    "download_price_binance_s3",
    "download_usdm_binance",
    "download_usdm_binance_s3",
    "list_symbols",
    "list_symbols_s3",
    "merge_parquet_prices",
    "merge_parquet_prices_s3",
    "parquet_v3_utils",
    "remove_symbol",
    "remove_symbol_s3",
    "s3_utils",
    "shared",
    "usdm_resample",
]
