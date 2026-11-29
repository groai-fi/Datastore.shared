"""
Tests for S3 CLI scripts:
  - s3_utils core helpers (mocked — runs in CI)
  - download_price_binance_s3 (integration — requires live S3)
  - merge_parquet_prices_s3   (integration — requires live S3)
  - list_symbols_s3           (integration — requires live S3)
  - remove_symbol_s3          (integration — requires live S3)

Marker strategy
---------------
No marker        → runs in every CI job; uses unittest.mock to avoid boto3/duckdb.
@pytest.mark.integration → requires live S3 credentials in environment:
    S3_ENDPOINT_URL, S3_BUCKET_NAME, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY
    BINANCE_API_KEY, BINANCE_API_SECRET

Run integration tests locally:
    pytest -m integration tests/Binance/test_s3_scripts.py
"""
from __future__ import annotations

import contextlib
import os
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

# ─────────────────────────────────────────────────────────────────────────────
# Unit tests — mocked; run in CI
# ─────────────────────────────────────────────────────────────────────────────

class TestS3UtilsPaths(unittest.TestCase):
    """Test path-construction helpers (no I/O, no mocking needed)."""

    def test_get_s3_prefix(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import get_s3_prefix
        result = get_s3_prefix("my-bucket", "prices_v3.parquet", "Binance", "BTCUSDT")
        self.assertEqual(
            result,
            "s3://my-bucket/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT"
        )

    def test_get_s3_glob(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import get_s3_glob
        result = get_s3_glob("my-bucket", "prices_v3.parquet", "Binance", "BTCUSDT")
        self.assertEqual(
            result,
            "s3://my-bucket/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.*.parquet"
        )

    def test_get_s3_prefix_strips_nothing(self):
        """Prefix should not contain trailing slash."""
        from groai_fi_datastore_shared.Binance.cli.s3_utils import get_s3_prefix
        result = get_s3_prefix("bkt", "root", "Ex", "SYM")
        self.assertFalse(result.endswith("/"))


class TestDeleteS3KeysMocked(unittest.TestCase):
    """Test delete_s3_keys with boto3 mocked out."""

    def _make_mock_s3(self, error_keys=None):
        """Return a mock boto3 client that simulates delete_objects."""
        error_keys = error_keys or []
        mock_s3 = MagicMock()
        mock_s3.delete_objects.return_value = {
            "Errors": [{"Key": k, "Message": "simulated error"} for k in error_keys]
        }
        return mock_s3

    def test_empty_key_list_returns_zero(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_keys
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mk:
            result = delete_s3_keys("bkt", [])
        self.assertEqual(result, 0)
        mk.assert_not_called()

    def test_single_batch_all_succeed(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_keys
        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        keys = [f"{prefix}part.1.parquet", f"{prefix}part.2.parquet"]
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mk:
            mk.return_value = self._make_mock_s3()
            result = delete_s3_keys("bkt", keys, expected_prefix=prefix)
        self.assertEqual(result, 2)

    def test_partial_failures_counted_correctly(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_keys
        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        keys = [f"{prefix}part.1.parquet", f"{prefix}part.2.parquet", f"{prefix}part.3.parquet"]
        # Simulate one key failing
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mk:
            mk.return_value = self._make_mock_s3(error_keys=[f"{prefix}part.2.parquet"])
            result = delete_s3_keys("bkt", keys)
        self.assertEqual(result, 2)  # 3 attempted - 1 error = 2 deleted

    def test_large_batch_split_into_chunks_of_1000(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_keys
        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        keys = [f"{prefix}part.{i}.parquet" for i in range(2500)]
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mk:
            mock_s3 = self._make_mock_s3()
            mk.return_value = mock_s3
            result = delete_s3_keys("bkt", keys)

        # 2500 keys → ceil(2500/1000) = 3 batches
        self.assertEqual(mock_s3.delete_objects.call_count, 3)
        self.assertEqual(result, 2500)


class TestListS3SymbolsMocked(unittest.TestCase):
    """Test list_s3_symbols with boto3 paginator mocked."""

    def test_returns_sorted_symbol_names(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import list_s3_symbols

        fake_page = {
            "CommonPrefixes": [
                {"Prefix": "prices/exchange=Binance/symbol=SOLUSDT/"},
                {"Prefix": "prices/exchange=Binance/symbol=BTCUSDT/"},
                {"Prefix": "prices/exchange=Binance/symbol=ETHUSDT/"},
            ]
        }
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [fake_page]

        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client",
                   return_value=mock_s3):
            symbols = list_s3_symbols("bkt", "prices", "Binance")

        self.assertEqual(symbols, ["BTCUSDT", "ETHUSDT", "SOLUSDT"])

    def test_ignores_non_symbol_prefixes(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import list_s3_symbols

        fake_page = {
            "CommonPrefixes": [
                {"Prefix": "prices/exchange=Binance/symbol=BTCUSDT/"},
                {"Prefix": "prices/exchange=Binance/_metadata/"},    # not a symbol
            ]
        }
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [fake_page]

        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client",
                   return_value=mock_s3):
            symbols = list_s3_symbols("bkt", "prices", "Binance")

        self.assertEqual(symbols, ["BTCUSDT"])

    def test_empty_bucket_returns_empty_list(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import list_s3_symbols

        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [{"CommonPrefixes": []}]

        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client",
                   return_value=mock_s3):
            symbols = list_s3_symbols("bkt", "prices", "Binance")

        self.assertEqual(symbols, [])


class TestCountPartsMocked(unittest.TestCase):
    """Test count_parts_s3 with boto3 paginator mocked."""

    def test_counts_only_parquet_parts(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import count_parts_s3

        fake_page = {
            "Contents": [
                {"Key": "prices/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"},
                {"Key": "prices/exchange=Binance/symbol=BTCUSDT/part.1700000000.parquet"},
                {"Key": "prices/exchange=Binance/symbol=BTCUSDT/.write.lock"},  # not a part
                {"Key": "prices/exchange=Binance/symbol=BTCUSDT/part.1700000001.parquet"},
            ]
        }
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [fake_page]

        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client",
                   return_value=mock_s3):
            count = count_parts_s3("bkt", "prices", "Binance", "BTCUSDT")

        self.assertEqual(count, 3)  # 3 part.*.parquet files (excluding .write.lock)


class TestListPartKeysMocked(unittest.TestCase):
    """Test list_part_keys with boto3 paginator mocked."""

    def test_excludes_specified_filename(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import list_part_keys

        fake_page = {
            "Contents": [
                {"Key": "prices/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"},
                {"Key": "prices/exchange=Binance/symbol=BTCUSDT/part.1700000000.parquet"},
            ]
        }
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [fake_page]

        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client",
                   return_value=mock_s3):
            keys = list_part_keys("bkt", "prices", "Binance", "BTCUSDT",
                                  exclude="part.00000.parquet")

        self.assertEqual(len(keys), 1)
        self.assertIn("part.1700000000.parquet", keys[0])
        self.assertNotIn("part.00000.parquet", keys[0])


class TestRemoveSymbolS3Mocked(unittest.TestCase):
    """Test remove_symbol_s3 CLI with mocked boto3."""

    def _argv(self, symbol, extra=None):
        base = ["binance-remove-symbol-s3", "--symbol", symbol,
                "--bucket", "test-bucket", "--yes"]
        return base + (extra or [])

    def _mock_s3_with_keys(self, keys):
        """Return a mock boto3 client with paginator listing given keys."""
        fake_page = {"Contents": [{"Key": k} for k in keys]}
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [fake_page]
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator
        mock_s3.delete_objects.return_value = {"Errors": []}
        return mock_s3

    def test_no_keys_found_exits_zero(self):
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        mock_s3 = self._mock_s3_with_keys([])  # nothing found
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client",
                return_value=mock_s3,
            ),
            patch("sys.argv", self._argv("GHOST")),
            self.assertRaises(SystemExit) as ctx,
        ):
            run()
        self.assertEqual(ctx.exception.code, 0)

    def test_with_keys_calls_delete(self):
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        keys = ["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"]
        mock_s3 = self._mock_s3_with_keys(keys)

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client",
                return_value=mock_s3,
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client",
                return_value=mock_s3,
            ),
            patch("sys.argv", self._argv("BTCUSDT")),
        ):
            run()

        mock_s3.delete_objects.assert_called_once()
        deleted_objs = mock_s3.delete_objects.call_args.kwargs["Delete"]["Objects"]
        self.assertEqual(deleted_objs, [{"Key": keys[0]}])

    def test_abort_on_wrong_confirmation(self):
        """Without --yes and wrong confirmation answer, nothing should be deleted."""
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        keys = ["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"]
        mock_s3 = self._mock_s3_with_keys(keys)

        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client",
                return_value=mock_s3,
            ),
            patch("builtins.input", return_value="WRONG"),
            patch(
                "sys.argv",
                [
                    "binance-remove-symbol-s3",
                    "--symbol",
                    "BTCUSDT",
                    "--bucket",
                    "test-bucket",
                ],
            ),
            self.assertRaises(SystemExit) as ctx,
        ):
            run()
        self.assertEqual(ctx.exception.code, 0)

        mock_s3.delete_objects.assert_not_called()


class TestListSymbolsS3Mocked(unittest.TestCase):
    """Test list_symbols_s3 with mocked boto3 + duckdb.

    Skipped automatically when duckdb is not installed in the environment.
    """

    @classmethod
    def setUpClass(cls):
        pytest.importorskip("duckdb", reason="duckdb not installed — skip list_symbols_s3 mocked tests")

    def test_no_symbols_exits_zero(self):
        from groai_fi_datastore_shared.Binance.cli.list_symbols_s3 import run

        # No symbols on S3
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.list_symbols_s3.list_s3_symbols",
                return_value=[],
            ),
            patch("sys.argv", ["binance-list-symbols-s3", "--bucket", "test-bucket"]),
            self.assertRaises(SystemExit) as ctx,
        ):
            run()
        self.assertEqual(ctx.exception.code, 0)

    def test_symbols_printed(self):
        from groai_fi_datastore_shared.Binance.cli.list_symbols_s3 import run

        captured = StringIO()
        with (
            patch(
                "groai_fi_datastore_shared.Binance.cli.list_symbols_s3.list_s3_symbols",
                return_value=["BTCUSDT", "ETHUSDT"],
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.list_symbols_s3.get_max_date_s3",
                return_value=datetime(2024, 4, 10, tzinfo=timezone.utc),
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.list_symbols_s3.count_parts_s3",
                return_value=1,
            ),
            patch(
                "groai_fi_datastore_shared.Binance.cli.list_symbols_s3.configure_duckdb_s3",
                return_value=MagicMock(),
            ),
            patch("sys.argv", ["binance-list-symbols-s3", "--bucket", "test-bucket"]),
            patch("sys.stdout", captured),
        ):
            run()

        output = captured.getvalue()
        self.assertIn("BTCUSDT", output)
        self.assertIn("ETHUSDT", output)

    def test_missing_bucket_exits_nonzero(self):
        from groai_fi_datastore_shared.Binance.cli.list_symbols_s3 import run

        env = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with (
            patch.dict(os.environ, env, clear=True),
            patch("sys.argv", ["binance-list-symbols-s3"]),
            self.assertRaises(SystemExit) as ctx,
        ):
            run()
        self.assertEqual(ctx.exception.code, 1)


# ─────────────────────────────────────────────────────────────────────────────
# Schema contract unit tests — pure PyArrow, no S3 connection needed
# ─────────────────────────────────────────────────────────────────────────────

class TestSchemaContractUnit(unittest.TestCase):
    """
    Verify that _shape_df + the write_parquet_to_s3 PyArrow logic produce a
    price_parquet_v3-compliant schema.

    No S3 connection is required — writes are done to a local temp file.
    """

    def _make_raw_klines(self, n: int = 120) -> pd.DataFrame:
        """Simulate raw klines as returned by download_data_from_binance_1minute."""
        dates = pd.date_range("2024-01-01", periods=n, freq="1min", tz="UTC")
        return pd.DataFrame({
            "date":     (dates.astype("int64") // 10 ** 6).tolist(),  # ms integers
            "open":     100.0, "high": 101.0, "low": 99.0,
            "close":    100.5, "volume": 1000.0,
            # Binance klines have 12 columns; _shape_df slices the first 6
            "close_time": 0, "qav": 0.0, "num_trades": 0,
            "tbb": 0.0, "tbq": 0.0, "ignore": 0.0,
        })

    # ------------------------------------------------------------------
    # Rule 1 — date as index
    # ------------------------------------------------------------------

    def test_shape_df_date_is_index(self):
        """_shape_df must return a DataFrame with 'date' as the named index."""
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import _shape_df

        shaped = _shape_df(self._make_raw_klines(), symbol="BTCUSDT", exchange="Binance")

        self.assertEqual(shaped.index.name, "date",
                         "index must be named 'date'")
        self.assertNotIn("date", shaped.columns,
                         "'date' must not also appear as a regular column")

    def test_shape_df_date_index_is_utc(self):
        """The date index must be a UTC-aware DatetimeTZDtype."""
        import pyarrow as pa

        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            _shape_df,
        )

        shaped = _shape_df(self._make_raw_klines(), symbol="BTCUSDT", exchange="Binance")

        # Inspect via PyArrow table to check the actual Parquet-level type
        table = pa.Table.from_pandas(shaped, preserve_index=True)
        date_type = table.schema.field("date").type
        self.assertTrue(pa.types.is_timestamp(date_type),
                        f"date must be a timestamp type, got {date_type}")
        self.assertEqual(str(date_type.tz), "UTC",
                         f"date must be UTC-tagged, got tz={date_type.tz}")

    # ------------------------------------------------------------------
    # Rule 3 — exchange / symbol not in file data
    # ------------------------------------------------------------------

    def test_shape_df_no_hive_columns(self):
        """exchange and symbol must not appear as data columns."""
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            _shape_df,
        )

        shaped = _shape_df(self._make_raw_klines(), symbol="BTCUSDT", exchange="Binance")

        self.assertNotIn("exchange", shaped.columns,
                         "'exchange' must not be a file data column")
        self.assertNotIn("symbol", shaped.columns,
                         "'symbol' must not be a file data column")

    # ------------------------------------------------------------------
    # Rule 2 — yymm dict-encoded  |  Rule 3 — no exchange/symbol in schema
    # Rule 1 — date is Parquet index  |  Rule 4 — UTC timezone (us)
    # (full spec validation via a local temp Parquet file)
    # ------------------------------------------------------------------

    def test_write_path_produces_spec_compliant_schema(self):
        """
        Exercise build_v3_parquet_table (used by write_parquet_to_s3) and write to a
        local temp file, then validate every rule from PRICE_PARQUET_V3_SPEC.md.
        """
        import tempfile

        import pyarrow as pa
        import pyarrow.parquet as pq

        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            _shape_df,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            build_v3_parquet_table,
        )

        shaped = _shape_df(self._make_raw_klines(), symbol="BTCUSDT", exchange="Binance")
        table = build_v3_parquet_table(shaped)

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as fh:
            tmp_path = fh.name
        try:
            pq.write_table(table, tmp_path, compression="snappy")
            schema    = pq.read_schema(tmp_path)
            field_names = [f.name for f in schema]

            # Rule 3: exchange and symbol NOT in file schema
            self.assertNotIn("exchange", field_names,
                             "exchange must not be a file column (Hive path only)")
            self.assertNotIn("symbol", field_names,
                             "symbol must not be a file column (Hive path only)")

            # Rule 2: yymm is dictionary-encoded
            self.assertIn("yymm", field_names, "yymm must be present")
            yymm_type = schema.field("yymm").type
            self.assertTrue(pa.types.is_dictionary(yymm_type),
                            f"yymm must be dictionary-encoded, got {yymm_type}")

            # Rule 1 + Rule 4: date is Parquet-level index, UTC us timestamp
            # When preserve_index=True, 'date' appears in schema.names as the stored field
            self.assertIn("date", field_names,
                          "date must be stored as a Parquet field (as the index)")
            date_type = schema.field("date").type
            self.assertTrue(pa.types.is_timestamp(date_type),
                            f"date must be a timestamp type, got {date_type}")
            self.assertEqual(date_type.unit, "us",
                             f"date must use microsecond precision, got unit={date_type.unit}")
            self.assertEqual(str(date_type.tz), "UTC",
                             f"date must be UTC-tagged, got tz={date_type.tz}")

            # Verify pandas metadata marks date as index (not data column)
            pandas_meta   = schema.pandas_metadata
            index_columns = pandas_meta.get("index_columns", [])
            self.assertIn("date", index_columns,
                          "pandas metadata must mark 'date' as the index column")
        finally:
            os.unlink(tmp_path)


class TestS3UtilsDuckDBAndPrefix(unittest.TestCase):
    """Offline tests for configure_duckdb_s3, get_max_date_s3, and delete_s3_prefix."""

    def test_configure_duckdb_s3_strips_scheme_and_requires_env(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import configure_duckdb_s3

        con = MagicMock()
        with patch.dict(
            os.environ,
            {
                "S3_ENDPOINT_URL": "https://t3.storageapi.dev/",
                "S3_ACCESS_KEY_ID": "ak",
                "S3_SECRET_ACCESS_KEY": "sk",
            },
            clear=False,
        ):
            ret = configure_duckdb_s3(con)

        self.assertIs(ret, con)
        self.assertEqual(con.execute.call_count, 2)
        self.assertEqual(con.execute.call_args_list[0].args[0], "LOAD httpfs;")
        sql = con.execute.call_args_list[1].args[0]
        self.assertIn("SET s3_endpoint='t3.storageapi.dev';", sql)
        self.assertIn("SET s3_access_key_id='ak';", sql)
        self.assertIn("SET s3_secret_access_key='sk';", sql)

        # Fallback when httpfs is not yet installed + SQL single-quote escaping
        con.reset_mock()
        con.execute.side_effect = [RuntimeError("Extension not installed"), None, None]
        with patch.dict(
            os.environ,
            {
                "S3_ENDPOINT_URL": "http://localhost:9000/",
                "S3_ACCESS_KEY_ID": "ak2",
                "S3_SECRET_ACCESS_KEY": "s'k",
            },
            clear=False,
        ):
            configure_duckdb_s3(con)
        self.assertEqual(con.execute.call_args_list[0].args[0], "LOAD httpfs;")
        self.assertEqual(con.execute.call_args_list[1].args[0], "INSTALL httpfs; LOAD httpfs;")
        sql_fallback = con.execute.call_args_list[2].args[0]
        self.assertIn("SET s3_endpoint='localhost:9000';", sql_fallback)
        self.assertIn("SET s3_secret_access_key='s''k';", sql_fallback)

        env_no_endpoint = {k: v for k, v in os.environ.items() if k != "S3_ENDPOINT_URL"}
        with (
            patch.dict(os.environ, env_no_endpoint, clear=True),
            self.assertRaises(KeyError),
        ):
            configure_duckdb_s3(MagicMock())

    def test_get_max_date_s3_utc_naive_int_ns_empty_and_errors(self):
        import duckdb
        import pyarrow as pa
        import pyarrow.parquet as pq

        from groai_fi_datastore_shared.Binance.cli.s3_utils import get_max_date_s3

        con = duckdb.connect()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                # 1. UTC timestamp Parquet file
                utc_dir = os.path.join(tmpdir, "utc")
                os.makedirs(utc_dir)
                utc_dates = pd.date_range("2024-01-01 00:00", periods=2, freq="1min", tz="UTC")
                utc_df = pd.DataFrame({"open": [1.0, 2.0]}, index=pd.Index(utc_dates, name="date"))
                utc_df.to_parquet(os.path.join(utc_dir, "part.1.parquet"))
                self.assertEqual(
                    get_max_date_s3(con, os.path.join(utc_dir, "part.*.parquet")),
                    datetime(2024, 1, 1, 0, 1, tzinfo=timezone.utc),
                )

                # 2. Naive timestamp Parquet file
                naive_dir = os.path.join(tmpdir, "naive")
                os.makedirs(naive_dir)
                naive_dates = pd.date_range("2024-01-01", periods=2, freq="1min")
                naive_df = pd.DataFrame({"open": [1.0, 2.0]}, index=pd.Index(naive_dates, name="date"))
                naive_df.to_parquet(os.path.join(naive_dir, "part.1.parquet"))
                self.assertEqual(
                    get_max_date_s3(con, os.path.join(naive_dir, "part.*.parquet")),
                    datetime(2024, 1, 1, 0, 1, tzinfo=timezone.utc),
                )

                # 3. Integer nanosecond date Parquet file
                int_dir = os.path.join(tmpdir, "int_ns")
                os.makedirs(int_dir)
                pq.write_table(
                    pa.table({"date": pa.array([1704067200_000_000_000], type=pa.int64())}),
                    os.path.join(int_dir, "part.1.parquet"),
                )
                self.assertEqual(
                    get_max_date_s3(con, os.path.join(int_dir, "part.*.parquet")),
                    datetime(2024, 1, 1, 0, 0, tzinfo=timezone.utc),
                )

                # 4. Empty 0-row Parquet file with UTC date schema -> None
                empty_dir = os.path.join(tmpdir, "empty")
                os.makedirs(empty_dir)
                pq.write_table(
                    pa.table({"date": pa.array([], type=pa.timestamp("us", tz="UTC"))}),
                    os.path.join(empty_dir, "part.1.parquet"),
                )
                self.assertIsNone(get_max_date_s3(con, os.path.join(empty_dir, "part.*.parquet")))

                # 5. Missing path glob: raise_on_error=False -> None; True -> raises duckdb.Error
                missing_glob = os.path.join(tmpdir, "missing", "part.*.parquet")
                self.assertIsNone(get_max_date_s3(con, missing_glob, raise_on_error=False))
                with self.assertRaises(duckdb.Error):
                    get_max_date_s3(con, missing_glob, raise_on_error=True)
        finally:
            con.close()

    def test_delete_s3_prefix_paginates_and_deletes(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_prefix

        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [
            {"Contents": [{"Key": f"{prefix}part.0.parquet"}, {"Key": f"{prefix}part.1.parquet"}]},
            {"Contents": [{"Key": f"{prefix}part.2.parquet"}]},
        ]
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator
        mock_s3.delete_objects.return_value = {"Errors": []}

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3):
            deleted = delete_s3_prefix("bkt", prefix)

        self.assertEqual(deleted, 3)
        mock_s3.delete_objects.assert_called_once()
        sent_keys = [obj["Key"] for obj in mock_s3.delete_objects.call_args.kwargs["Delete"]["Objects"]]
        self.assertEqual(
            sent_keys,
            [f"{prefix}part.0.parquet", f"{prefix}part.1.parquet", f"{prefix}part.2.parquet"],
        )

        # Empty prefix -> returns 0 and never calls delete_objects
        mock_s3_empty = MagicMock()
        mock_paginator_empty = MagicMock()
        mock_paginator_empty.paginate.return_value = [{"Contents": []}]
        mock_s3_empty.get_paginator.return_value = mock_paginator_empty

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3_empty):
            deleted_empty = delete_s3_prefix("bkt", prefix)

        self.assertEqual(deleted_empty, 0)
        mock_s3_empty.delete_objects.assert_not_called()

    def test_get_max_date_s3_single_quote_in_path(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.s3_utils import get_max_date_s3

        con = duckdb.connect()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                quoted_dir = os.path.join(tmpdir, "groai_o'brien")
                os.makedirs(quoted_dir)
                utc_dates = pd.date_range("2024-01-01 00:00", periods=2, freq="1min", tz="UTC")
                df = pd.DataFrame({"open": [1.0, 2.0]}, index=pd.Index(utc_dates, name="date"))
                df.to_parquet(os.path.join(quoted_dir, "part.1.parquet"))

                glob = os.path.join(quoted_dir, "part.*.parquet")
                self.assertEqual(
                    get_max_date_s3(con, glob, raise_on_error=True),
                    datetime(2024, 1, 1, 0, 1, tzinfo=timezone.utc),
                )
        finally:
            con.close()

    def test_count_rows_s3_single_quote_path_and_quoted_distinct_col(self):
        import duckdb
        import pyarrow as pa
        import pyarrow.parquet as pq

        from groai_fi_datastore_shared.Binance.cli.s3_utils import count_rows_s3

        con = duckdb.connect()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                # 1. Normal path with double-quote in distinct_col name
                plain_dir = os.path.join(tmpdir, "plain")
                os.makedirs(plain_dir)
                utc_dates = pd.date_range("2024-01-01 00:00", periods=2, freq="1min", tz="UTC")
                table = pa.table(
                    {
                        "date": pa.array(utc_dates, type=pa.timestamp("us", tz="UTC")),
                        'weird"col': pa.array(["same", "same"], type=pa.string()),
                    }
                )
                pq.write_table(table, os.path.join(plain_dir, "part.1.parquet"))
                plain_glob = os.path.join(plain_dir, "part.*.parquet")
                self.assertEqual(count_rows_s3(con, plain_glob, raise_on_error=True), 2)
                self.assertEqual(
                    count_rows_s3(con, plain_glob, distinct_col='weird"col', raise_on_error=True),
                    1,
                )

                # 2. Single-quote in path + double-quote in distinct_col
                quoted_dir = os.path.join(tmpdir, "groai_o'brien")
                os.makedirs(quoted_dir)
                pq.write_table(table, os.path.join(quoted_dir, "part.1.parquet"))
                quoted_glob = os.path.join(quoted_dir, "part.*.parquet")

                self.assertEqual(count_rows_s3(con, quoted_glob, raise_on_error=True), 2)
                self.assertEqual(
                    count_rows_s3(con, quoted_glob, distinct_col="date", raise_on_error=True),
                    2,
                )
                self.assertEqual(
                    count_rows_s3(con, quoted_glob, distinct_col='weird"col', raise_on_error=True),
                    1,
                )
        finally:
            con.close()


class TestDownloadPriceBinanceS3Unit(unittest.TestCase):
    """Offline unit tests for download_price_binance_s3 shaping, orchestration, and CLI."""

    def test_shape_df_handles_string_and_naive_datetime_dates(self):
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            _shape_df,
        )

        raw_str = pd.DataFrame({
            "date": ["2024-01-01 00:00:00", "2024-01-01 00:01:00"],
            "open": [100.0, 101.0],
            "high": [102.0, 103.0],
            "low": [99.0, 100.0],
            "close": [100.5, 101.5],
            "volume": [10.0, 20.0],
        })
        shaped_str = _shape_df(raw_str, symbol="BTCUSDT", exchange="Binance")
        self.assertEqual(shaped_str.index.name, "date")
        self.assertIsInstance(shaped_str.index, pd.DatetimeIndex)
        self.assertEqual(str(shaped_str.index.tz), "UTC")
        self.assertEqual(list(shaped_str["yymm"]), ["2401", "2401"])
        self.assertNotIn("exchange", shaped_str.columns)
        self.assertNotIn("symbol", shaped_str.columns)

        raw_naive = raw_str.copy()
        raw_naive["date"] = pd.to_datetime(raw_naive["date"])
        self.assertIsNone(raw_naive["date"].dt.tz)
        shaped_naive = _shape_df(raw_naive, symbol="BTCUSDT", exchange="Binance")
        self.assertEqual(shaped_naive.index.name, "date")
        self.assertEqual(str(shaped_naive.index.tz), "UTC")

    def test_run_for_symbol_cold_start_resume_noop_and_empty(self):
        from groai_fi_datastore_shared.Binance import schema
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            run_for_symbol,
        )

        dates = pd.date_range("2024-01-01", periods=2, freq="1min", tz="UTC")
        raw_klines = pd.DataFrame({
            "date": (dates.astype("int64") // 10**6).tolist(),
            "open": [100.0, 101.0],
            "high": [102.0, 103.0],
            "low": [99.0, 100.0],
            "close": [100.5, 101.5],
            "volume": [10.0, 20.0],
        })

        # 1. Cold start (part_count == 0 -> does not open DuckDB)
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.count_parts_s3", return_value=0),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.duckdb.connect") as mock_connect,
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.download_data_from_binance_1minute", return_value=raw_klines),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.write_parquet_to_s3") as mock_write,
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.time.time", return_value=1704067200),
        ):
            rows = run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="bkt",
                price_root="prices_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1),
                exchange="Binance",
            )
        self.assertEqual(rows, 2)
        mock_connect.assert_not_called()
        mock_write.assert_called_once()
        written_df, written_path = mock_write.call_args.args
        self.assertEqual(
            written_path,
            "s3://bkt/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.1704067200.parquet",
        )
        self.assertEqual(written_df.index.name, "date")
        self.assertEqual(str(written_df.index.tz), "UTC")

        # 2. Resume from existing_max (part_count > 0, raise_on_error=True, con.close() called)
        existing_max = datetime(2024, 1, 1, 0, 5, tzinfo=timezone.utc)
        expected_from = (existing_max + timedelta(minutes=1)).strftime(schema.datetimefmt)
        mock_con_resume = MagicMock()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.count_parts_s3", return_value=1),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.duckdb.connect"),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.configure_duckdb_s3", return_value=mock_con_resume),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.get_max_date_s3", return_value=existing_max) as mock_max,
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.download_data_from_binance_1minute", return_value=raw_klines) as mock_dl,
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.write_parquet_to_s3"),
        ):
            rows_resumed = run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="bkt",
                price_root="prices_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1),
                exchange="Binance",
            )
        self.assertEqual(rows_resumed, 2)
        self.assertIs(mock_max.call_args.kwargs.get("raise_on_error"), True)
        mock_con_resume.close.assert_called_once()
        self.assertEqual(mock_dl.call_args.kwargs["from_date"], expected_from)

        # 3. Already up to date -> 0 rows, no download or write, con.close() called
        future_max = datetime.now(tz=timezone.utc) + timedelta(hours=1)
        mock_con_noop = MagicMock()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.duckdb.connect"),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.configure_duckdb_s3", return_value=mock_con_noop),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.get_max_date_s3", return_value=future_max),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.download_data_from_binance_1minute") as mock_dl,
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.write_parquet_to_s3") as mock_write,
        ):
            rows_noop = run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="bkt",
                price_root="prices_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1),
                exchange="Binance",
            )
        self.assertEqual(rows_noop, 0)
        mock_con_noop.close.assert_called_once()
        mock_dl.assert_not_called()
        mock_write.assert_not_called()

        # 4. Empty API response -> 0 rows, no write
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.count_parts_s3", return_value=0),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.duckdb.connect") as mock_connect,
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.download_data_from_binance_1minute", return_value=pd.DataFrame()),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.write_parquet_to_s3") as mock_write,
        ):
            rows_empty = run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="bkt",
                price_root="prices_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1),
                exchange="Binance",
            )
        self.assertEqual(rows_empty, 0)
        mock_connect.assert_not_called()
        mock_write.assert_not_called()

    def test_run_for_symbol_fails_fast_when_parts_exist_and_max_date_fails_or_none(self):
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            run_for_symbol,
        )

        # Case A: parts exist and get_max_date_s3 raises -> propagates, closes con, no API call
        mock_con_err = MagicMock()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.duckdb.connect"),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.configure_duckdb_s3", return_value=mock_con_err),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.get_max_date_s3", side_effect=RuntimeError("S3 503")),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.download_data_from_binance_1minute") as mock_dl,
            self.assertRaisesRegex(RuntimeError, "S3 503"),
        ):
            run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="bkt",
                price_root="prices_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1),
                exchange="Binance",
            )
        mock_con_err.close.assert_called_once()
        mock_dl.assert_not_called()

        # Case B: parts exist and get_max_date_s3 returns None -> refuses cold-start fallback
        mock_con_none = MagicMock()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.count_parts_s3", return_value=2),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.duckdb.connect"),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.configure_duckdb_s3", return_value=mock_con_none),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.get_max_date_s3", return_value=None),
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.download_data_from_binance_1minute") as mock_dl,
            self.assertRaisesRegex(RuntimeError, "refusing cold-start fallback"),
        ):
            run_for_symbol(
                symbol="BTCUSDT",
                tframe="1m",
                bucket="bkt",
                price_root="prices_v3.parquet",
                start_date_fallback=datetime(2024, 1, 1),
                exchange="Binance",
            )
        mock_con_none.close.assert_called_once()
        mock_dl.assert_not_called()

    def test_cli_run_exit_codes(self):
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import run

        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        with (
            patch.dict(os.environ, env_no_bucket, clear=True),
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--symbol", "BTCUSDT"])
        self.assertEqual(ctx.exception.code, 1)

        with self.assertRaises(SystemExit) as ctx:
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2024-01-01"])
        self.assertEqual(ctx.exception.code, 1)

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.run_for_symbol", return_value=12) as mock_run,
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2024/01/01"])
        self.assertEqual(ctx.exception.code, 0)
        mock_run.assert_called_once()

        with (
            patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.run_for_symbol", side_effect=RuntimeError("boom")),
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2024/01/01"])
        self.assertEqual(ctx.exception.code, 1)


class TestSpotUnclosedCandleProtection(unittest.TestCase):
    """Offline tests verifying Spot 1m downloaders clamp batch endTime and exclude unclosed candles."""

    @staticmethod
    def _make_raw_klines(start_dt: datetime, end_dt_inclusive: datetime) -> list[list]:
        rows: list[list] = []
        cur = start_dt
        price = 100.0
        while cur <= end_dt_inclusive:
            open_ms = int(cur.timestamp() * 1000)
            close_ms = open_ms + 59_999
            rows.append([
                open_ms,
                f"{price:.2f}",
                f"{price + 1.0:.2f}",
                f"{price - 1.0:.2f}",
                f"{price + 0.5:.2f}",
                "12.34",
                close_ms,
                "1234.0",
                10,
                "6.0",
                "600.0",
                "0",
            ])
            cur += timedelta(minutes=1)
            price += 1.0
        return rows

    def test_download_1m_clamps_batch_endtime_to_to_date_and_drops_unclosed(self):
        import logging

        from groai_fi_datastore_shared.Binance import BinanceMarketDataDownloader, schema

        logger = logging.getLogger("test.spot.unclosed")
        logger.addHandler(logging.NullHandler())

        def make_fake_client(all_rows: list[list]):
            calls: list[tuple[int, int]] = []

            class _FakeClient:
                def get_klines(self, symbol, interval, startTime, endTime):
                    calls.append((int(startTime), int(endTime)))
                    return [r for r in all_rows if int(startTime) <= int(r[0]) <= int(endTime)]

            return _FakeClient(), calls

        # Case A: range < step=8h -> endTime must clamp to to_millis and exclude unclosed 00:03
        all_rows_a = self._make_raw_klines(
            datetime(2026, 11, 29, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 11, 29, 0, 3, tzinfo=timezone.utc),
        )
        client_a, calls_a = make_fake_client(all_rows_a)
        to_ms_a = int(datetime(2026, 11, 29, 0, 3, 19, tzinfo=timezone.utc).timestamp() * 1000)
        with patch.object(BinanceMarketDataDownloader, "_get_client", return_value=client_a):
            df_a = BinanceMarketDataDownloader.download_data_from_binance_1minute(
                symbol="BTCUSDT",
                kline_tframe="1m",
                from_date="2026-11-29 00:00:00",
                to_date="2026-11-29 00:03:19",
                logger=logger,
                step=8,
                pause=0,
            )
        self.assertEqual(len(calls_a), 1)
        self.assertEqual(calls_a[0][1], to_ms_a)
        self.assertEqual(
            df_a["date"].tolist(),
            [
                pd.Timestamp("2026-11-29 00:00:00"),
                pd.Timestamp("2026-11-29 00:01:00"),
                pd.Timestamp("2026-11-29 00:02:00"),
            ],
        )

        # Case B: multi-batch range > step=8h (8h + 19s) -> batch 2 clamps to to_millis, no overshoot
        all_rows_b = self._make_raw_klines(
            datetime(2026, 11, 28, 16, 3, tzinfo=timezone.utc),
            datetime(2026, 11, 29, 0, 3, tzinfo=timezone.utc),
        )
        client_b, calls_b = make_fake_client(all_rows_b)
        b1_end_ms = int(datetime(2026, 11, 29, 0, 3, 0, tzinfo=timezone.utc).timestamp() * 1000)
        to_ms_b = int(datetime(2026, 11, 29, 0, 3, 19, tzinfo=timezone.utc).timestamp() * 1000)
        with patch.object(BinanceMarketDataDownloader, "_get_client", return_value=client_b):
            df_b = BinanceMarketDataDownloader.download_data_from_binance_1minute(
                symbol="BTCUSDT",
                kline_tframe="1m",
                from_date="2026-11-28 16:03:00",
                to_date="2026-11-29 00:03:19",
                logger=logger,
                step=8,
                pause=0,
            )
        self.assertEqual(calls_b[0][1], b1_end_ms)
        self.assertTrue(all(end <= to_ms_b for _, end in calls_b))
        self.assertEqual(len(df_b), 480)
        self.assertTrue(df_b["date"].is_unique)
        self.assertEqual(df_b["date"].max(), pd.Timestamp("2026-11-29 00:02:00"))

        # Case C: multi-batch spanning 8h 7m -> boundary 00:03 included once, 00:04..00:09 included, 00:10 excluded
        all_rows_c = self._make_raw_klines(
            datetime(2026, 11, 28, 16, 3, tzinfo=timezone.utc),
            datetime(2026, 11, 29, 0, 10, tzinfo=timezone.utc),
        )
        client_c, calls_c = make_fake_client(all_rows_c)
        to_ms_c = int(datetime(2026, 11, 29, 0, 10, 0, tzinfo=timezone.utc).timestamp() * 1000)
        with patch.object(BinanceMarketDataDownloader, "_get_client", return_value=client_c):
            df_c = BinanceMarketDataDownloader.download_data_from_binance_1minute(
                symbol="BTCUSDT",
                kline_tframe="1m",
                from_date="2026-11-28 16:03:00",
                to_date="2026-11-29 00:10:00",
                logger=logger,
                step=8,
                pause=0,
            )
        self.assertEqual(len(calls_c), 2)
        self.assertEqual(calls_c[1][1], to_ms_c)
        self.assertEqual(len(df_c), 487)
        self.assertTrue(df_c["date"].is_unique)
        self.assertEqual(df_c["date"].min(), pd.Timestamp("2026-11-28 16:03:00"))
        self.assertEqual(df_c["date"].max(), pd.Timestamp("2026-11-29 00:09:00"))

        # Case D: include_unclosed=True retains 00:03
        client_d, _ = make_fake_client(all_rows_a)
        with patch.object(BinanceMarketDataDownloader, "_get_client", return_value=client_d):
            df_d = BinanceMarketDataDownloader.download_data_from_binance_1minute(
                symbol="BTCUSDT",
                kline_tframe="1m",
                from_date="2026-11-29 00:00:00",
                to_date="2026-11-29 00:03:19",
                logger=logger,
                step=8,
                pause=0,
                include_unclosed=True,
            )
        self.assertEqual(len(df_d), 4)
        self.assertEqual(df_d["date"].max(), pd.Timestamp("2026-11-29 00:03:00"))

        # Case E: from_date >= to_date returns empty typed DataFrame with zero API calls
        client_e, calls_e = make_fake_client(all_rows_a)
        with patch.object(BinanceMarketDataDownloader, "_get_client", return_value=client_e):
            df_e = BinanceMarketDataDownloader.download_data_from_binance_1minute(
                symbol="BTCUSDT",
                kline_tframe="1m",
                from_date="2026-11-29 00:03:19",
                to_date="2026-11-29 00:03:19",
                logger=logger,
                step=8,
                pause=0,
            )
        self.assertTrue(df_e.empty)
        self.assertEqual(list(df_e.columns), schema.binance_columns)
        self.assertEqual(calls_e, [])

    def test_run_for_symbol_excludes_unclosed_and_resumes_cleanly_on_next_tick(self):
        from groai_fi_datastore_shared.Binance import BinanceMarketDataDownloader
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            run_for_symbol,
        )

        raw_rows = self._make_raw_klines(
            datetime(2026, 11, 28, 16, 3, tzinfo=timezone.utc),
            datetime(2026, 11, 29, 0, 4, tzinfo=timezone.utc),
        )
        observed_end_times: list[int] = []

        class _FakeClient:
            def get_klines(self, symbol, interval, startTime, endTime):
                observed_end_times.append(int(endTime))
                return [r for r in raw_rows if int(startTime) <= int(r[0]) <= int(endTime)]

        def run_tick(existing_max: datetime, now_dt: datetime):
            mock_con = MagicMock()
            with (
                patch.object(BinanceMarketDataDownloader, "_get_client", return_value=_FakeClient()),
                patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.count_parts_s3", return_value=1),
                patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.duckdb.connect"),
                patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.configure_duckdb_s3", return_value=mock_con),
                patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.get_max_date_s3", return_value=existing_max),
                patch("groai_fi_datastore_shared.Binance.cli.download_price_binance_s3.write_parquet_to_s3") as mock_write,
            ):
                rows = run_for_symbol(
                    symbol="BTCUSDT",
                    tframe="1m",
                    bucket="bkt",
                    price_root="prices_v3.parquet",
                    start_date_fallback=datetime(2026, 11, 28),
                    exchange="Binance",
                    now=now_dt,
                )
            return rows, mock_write

        # Tick 1: existing_max=16:02, now=00:03:19 -> writes 16:03..00:02 (480 rows), drops unclosed 00:03
        tick1_now = datetime(2026, 11, 29, 0, 3, 19, tzinfo=timezone.utc)
        rows1, write1 = run_tick(datetime(2026, 11, 28, 16, 2, tzinfo=timezone.utc), tick1_now)
        self.assertEqual(rows1, 480)
        self.assertTrue(all(et <= int(tick1_now.timestamp() * 1000) for et in observed_end_times))
        written_df1 = write1.call_args.args[0]
        self.assertEqual(written_df1.index.max(), pd.Timestamp("2026-11-29 00:02:00+00:00"))

        # Tick 2: mid-minute retry at 00:03:45 -> only 00:03 open -> 0 rows, no S3 write
        rows2, write2 = run_tick(
            datetime(2026, 11, 29, 0, 2, tzinfo=timezone.utc),
            datetime(2026, 11, 29, 0, 3, 45, tzinfo=timezone.utc),
        )
        self.assertEqual(rows2, 0)
        write2.assert_not_called()

        # Tick 3: after minute closes at 00:04:05 -> writes closed 00:03 (1 row), drops unclosed 00:04
        rows3, write3 = run_tick(
            datetime(2026, 11, 29, 0, 2, tzinfo=timezone.utc),
            datetime(2026, 11, 29, 0, 4, 5, tzinfo=timezone.utc),
        )
        self.assertEqual(rows3, 1)
        written_df3 = write3.call_args.args[0]
        self.assertEqual(list(written_df3.index), [pd.Timestamp("2026-11-29 00:03:00+00:00")])

    def test_catchup_price_binance_uses_utc_now_without_plus_one_minute(self):
        import logging

        from groai_fi_datastore_shared.Binance import BinanceMarketDataDownloader

        raw_rows = self._make_raw_klines(
            datetime(2026, 11, 29, 0, 0, tzinfo=timezone.utc),
            datetime(2026, 11, 29, 0, 3, tzinfo=timezone.utc),
        )

        class _FakeClient:
            def get_klines(self, symbol, interval, startTime, endTime=None, limit=None):
                if startTime == 0 and limit == 1:
                    return [raw_rows[0]]
                return [r for r in raw_rows if int(startTime) <= int(r[0]) <= int(endTime)]

        class _FrozenDatetime(datetime):
            @classmethod
            def now(cls, tz=None):
                base = datetime(2026, 11, 29, 0, 3, 19, tzinfo=timezone.utc)
                return base if tz is None else base.astimezone(tz)

            @classmethod
            def today(cls):
                return datetime(2026, 11, 29, 0, 3, 19)

        tmpdir = tempfile.mkdtemp(prefix="groai_test_spot_unclosed_")
        logger = logging.getLogger("test.spot.catchup")
        logger.addHandler(logging.NullHandler())
        try:
            with (
                patch.object(BinanceMarketDataDownloader, "datetime", _FrozenDatetime),
                patch.object(BinanceMarketDataDownloader, "_get_client", return_value=_FakeClient()),
                patch("groai_fi_datastore_shared.Binance.helper.time.sleep"),
                patch("groai_fi_datastore_shared.Binance.helper.save_price_parquet") as mock_save,
                patch.object(
                    BinanceMarketDataDownloader,
                    "download_data_from_binance_1minute",
                    wraps=BinanceMarketDataDownloader.download_data_from_binance_1minute,
                ) as spy_dl,
            ):
                result = BinanceMarketDataDownloader.catchup_price_binance(
                    symbol="BTCUSDT",
                    kline_tframe="1m",
                    default_download_start_date=datetime(2026, 11, 29, 0, 0),
                    price_root_dir=tmpdir,
                    logger=logger,
                    verbose=False,
                )
            self.assertEqual(spy_dl.call_args.args[3], "2026-11-29 00:03:19")
            self.assertIsNotNone(result)
            self.assertEqual(len(result), 3)
            self.assertEqual(result["date"].max(), pd.Timestamp("2026-11-29 00:02:00"))
            mock_save.assert_called_once()
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)


class TestBackfillFixS3Unit(unittest.TestCase):
    """Offline unit tests for backfill_fix_s3 Spot-only guard and DuckDB SQL quoting."""

    _NON_SPOT_ROOTS = (
        "usdm_perp_1m_v3.parquet",
        "usdm_perp_funding_v3.parquet",
        "usdm_prices_v3.parquet",
        "funding_rates_v3.parquet",
    )

    def test_run_for_symbol_rejects_non_spot_targets(self):
        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import run_for_symbol

        invalid_targets = [
            ("BinanceUSDM", "prices_v3.parquet"),
            ("binanceusdm", "prices_v3.parquet"),
            *(( "Binance", root) for root in self._NON_SPOT_ROOTS),
        ]
        for exchange, price_root in invalid_targets:
            mock_con = MagicMock()
            with (
                self.subTest(exchange=exchange, price_root=price_root),
                self.assertRaisesRegex(ValueError, "Spot-only"),
            ):
                run_for_symbol(
                    symbol="BTCUSDT",
                    bucket="bkt",
                    price_root=price_root,
                    exchange=exchange,
                    con=mock_con,
                )
            mock_con.execute.assert_not_called()

    def test_cli_run_rejects_non_spot_targets_before_duckdb_and_bucket_check(self):
        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import run

        env_no_bucket = {k: v for k, v in os.environ.items() if k != "S3_BUCKET_NAME"}
        cases = [
            # Without --bucket or S3_BUCKET_NAME: Spot-only guard must fire BEFORE bucket check
            ["binance-backfill-fix-s3", "--exchange", "BinanceUSDM"],
            ["binance-backfill-fix-s3", "--exchange", "binanceusdm", "--bucket", "bkt"],
            *[
                ["binance-backfill-fix-s3", "--bucket", "bkt", "--exchange", "Binance", "--price-root", root]
                for root in self._NON_SPOT_ROOTS
            ],
        ]
        for argv in cases:
            captured = StringIO()
            with (
                self.subTest(argv=argv),
                patch.dict(os.environ, env_no_bucket, clear=True),
                patch("sys.argv", argv),
                patch("sys.stdout", captured),
                patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.duckdb.connect") as mock_connect,
                patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.configure_duckdb_s3") as mock_cfg,
                patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.run_for_symbol") as mock_run_sym,
                self.assertRaises(SystemExit) as ctx,
            ):
                run()
            self.assertEqual(ctx.exception.code, 1)
            self.assertIn("Spot-only", captured.getvalue())
            mock_connect.assert_not_called()
            mock_cfg.assert_not_called()
            mock_run_sym.assert_not_called()

        # Also verify direct argv invocation works without patching sys.argv
        captured_direct = StringIO()
        with (
            patch.dict(os.environ, env_no_bucket, clear=True),
            patch("sys.stdout", captured_direct),
            patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.duckdb.connect") as mock_connect,
            patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.configure_duckdb_s3") as mock_cfg,
            patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.run_for_symbol") as mock_run_sym,
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--exchange", "BinanceUSDM"])
        self.assertEqual(ctx.exception.code, 1)
        self.assertIn("Spot-only", captured_direct.getvalue())
        mock_connect.assert_not_called()
        mock_cfg.assert_not_called()
        mock_run_sym.assert_not_called()

    def test_run_for_symbol_handles_single_quote_in_s3_glob(self):
        import duckdb
        import pyarrow as pa
        import pyarrow.parquet as pq

        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import run_for_symbol
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        con = duckdb.connect()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                quoted_dir = os.path.join(tmpdir, "groai_o'brien")
                os.makedirs(quoted_dir)
                part1_path = os.path.join(quoted_dir, "part.1.parquet")
                merged_path = os.path.join(quoted_dir, "part.00000.parquet")

                dates = pd.to_datetime(
                    ["2024-01-01 00:00:00", "2024-01-01 00:00:00"], utc=True
                )
                legacy_df = pd.DataFrame(
                    {
                        "date": dates,
                        "yymm": ["2401", "2401"],
                        "open": [100.0, 100.0],
                        "high": [101.0, 101.0],
                        "low": [99.0, 99.0],
                        "close": [100.5, 100.5],
                        "volume": [10.0, 10.0],
                        "exchange": ["Binance", "Binance"],
                        "symbol": ["BTCUSDT", "BTCUSDT"],
                    }
                )
                pq.write_table(pa.Table.from_pandas(legacy_df, preserve_index=False), part1_path)

                expected_prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"

                def fake_copy(_bucket, src_key, dst_key):
                    self.assertTrue(src_key.startswith(expected_prefix))
                    self.assertTrue(dst_key.startswith(expected_prefix))
                    shutil.copy2(
                        Path(quoted_dir) / Path(src_key).name,
                        Path(quoted_dir) / Path(dst_key).name,
                    )

                def fake_delete(_bucket, keys, expected_prefix=None):
                    self.assertEqual(
                        expected_prefix,
                        "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/",
                    )
                    for k in keys:
                        (Path(quoted_dir) / Path(k).name).unlink()
                    return len(keys)

                with (
                    patch(
                        "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_prefix",
                        return_value=quoted_dir,
                    ),
                    patch(
                        "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_glob",
                        return_value=os.path.join(quoted_dir, "part.*.parquet"),
                    ),
                    patch(
                        "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.write_parquet_to_s3",
                        side_effect=lambda df, p: write_parquet_v3_local(df, Path(p)),
                    ),
                    patch(
                        "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.list_part_keys",
                        return_value=[part1_path],
                    ),
                    patch(
                        "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.copy_s3_object",
                        side_effect=fake_copy,
                    ),
                    patch(
                        "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.delete_s3_keys",
                        side_effect=fake_delete,
                    ),
                ):
                    ok = run_for_symbol(
                        symbol="BTCUSDT",
                        bucket="bkt",
                        price_root="prices_v3.parquet",
                        exchange="Binance",
                        con=con,
                    )

                self.assertTrue(ok)
                self.assertTrue(os.path.exists(merged_path))
                self.assertFalse(os.path.exists(part1_path))
                self.assertEqual(list(Path(quoted_dir).glob(".staging.part.*.parquet")), [])
                schema = pq.read_schema(merged_path)
                field_names = [f.name for f in schema]
                self.assertNotIn("exchange", field_names)
                self.assertNotIn("symbol", field_names)
                self.assertIn("date", schema.pandas_metadata.get("index_columns", []))
                self.assertEqual(pq.read_table(merged_path).num_rows, 1)
        finally:
            con.close()


class TestMergeParquetS3QuotingUnit(unittest.TestCase):
    """Offline unit tests for merge_parquet_prices_s3 SQL quoting and docstrings."""

    def test_merge_handles_single_quote_path_and_double_quoted_column_name(self):
        import pyarrow as pa
        import pyarrow.parquet as pq

        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            quoted_dir = os.path.join(tmpdir, "groai_o'brien")
            os.makedirs(quoted_dir)
            part1_path = os.path.join(quoted_dir, "part.1.parquet")
            part2_path = os.path.join(quoted_dir, "part.2.parquet")
            merged_path = os.path.join(quoted_dir, "part.00000.parquet")

            dates1 = pd.date_range("2024-01-01 00:00", periods=1, freq="1min", tz="UTC")
            dates2 = pd.date_range("2024-01-01 00:01", periods=1, freq="1min", tz="UTC")
            t1 = pa.table(
                {
                    "date": pa.array(dates1, type=pa.timestamp("us", tz="UTC")),
                    "yymm": pa.array(["2401"], type=pa.string()),
                    "close": pa.array([100.0], type=pa.float64()),
                    'weird"col': pa.array(["first"], type=pa.string()),
                }
            )
            t2 = pa.table(
                {
                    "date": pa.array(dates2, type=pa.timestamp("us", tz="UTC")),
                    "yymm": pa.array(["2401"], type=pa.string()),
                    "close": pa.array([101.0], type=pa.float64()),
                    'weird"col': pa.array(["second"], type=pa.string()),
                }
            )
            pq.write_table(t1, part1_path)
            pq.write_table(t2, part2_path)

            def fake_list_part_keys(_bkt, _pr, _ex, _sym, exclude=None):
                return [
                    str(p)
                    for p in sorted(Path(quoted_dir).glob("part.*.parquet"))
                    if p.name != exclude
                ]

            expected_prefix = "usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/"

            def fake_copy(_bkt, src_key, dst_key):
                self.assertTrue(src_key.startswith(expected_prefix))
                self.assertTrue(dst_key.startswith(expected_prefix))
                shutil.copy2(
                    Path(quoted_dir) / Path(src_key).name,
                    Path(quoted_dir) / Path(dst_key).name,
                )

            def fake_delete(_bkt, keys, expected_prefix=None):
                self.assertEqual(
                    expected_prefix,
                    "usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/",
                )
                for k in keys:
                    (Path(quoted_dir) / Path(k).name).unlink()
                return len(keys)

            with (
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.configure_duckdb_s3",
                    side_effect=lambda con: con,
                ),
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_parts_s3",
                    side_effect=lambda *_args: len(list(Path(quoted_dir).glob("part.*.parquet"))),
                ),
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_prefix",
                    return_value=quoted_dir,
                ),
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.get_s3_glob",
                    return_value=os.path.join(quoted_dir, "part.*.parquet"),
                ),
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.list_part_keys",
                    side_effect=fake_list_part_keys,
                ),
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.copy_s3_object",
                    side_effect=fake_copy,
                ),
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.delete_s3_keys",
                    side_effect=fake_delete,
                ),
                patch(
                    "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.write_parquet_to_s3",
                    side_effect=lambda df, p: write_parquet_v3_local(df, Path(p)),
                ),
            ):
                ok = run_for_symbol(
                    symbol="BTCUSDT",
                    bucket="bkt",
                    price_root="usdm_perp_1m_v3.parquet",
                    exchange="BinanceUSDM",
                )

            self.assertTrue(ok)
            self.assertTrue(os.path.exists(merged_path))
            self.assertEqual(list(Path(quoted_dir).glob(".staging.part.*.parquet")), [])
            merged_df = pq.read_table(merged_path).to_pandas()
            self.assertEqual(len(merged_df), 2)
            self.assertIn('weird"col', merged_df.columns)
            self.assertEqual(list(merged_df['weird"col']), ["first", "second"])

    def test_docstring_does_not_claim_duckdb_copy(self):
        from groai_fi_datastore_shared.Binance.cli import merge_parquet_prices_s3

        doc = merge_parquet_prices_s3.__doc__ or ""
        self.assertNotIn("DuckDB COPY", doc)
        self.assertNotIn("COPY to write", doc)
        self.assertIn("write_parquet_to_s3", doc)


class TestS3UtilsValidationAndGuards(unittest.TestCase):
    """Offline unit tests for Issue #9 S3 single-symbol guardrails and copy_s3_object."""

    def test_validate_s3_segment_valid_and_invalid(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import validate_s3_segment

        for valid in ("Binance", "BinanceUSDM", "BTCUSDT", "1000SHIBUSDT", "BTCUSDT_260626", "prices_v3.parquet"):
            self.assertEqual(validate_s3_segment(valid, "segment"), valid)

        for invalid in (
            "",
            " ",
            " BTCUSDT",
            "BTCUSDT ",
            "BTC/USDT",
            "BTC\\USDT",
            "..",
            ".",
            "a..b",
            "BTC*",
            "BTC?",
            "BTC\x00USDT",
            "BTC$USDT",
            "exchange=Binance",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                validate_s3_segment(invalid, "segment")

    def test_validate_s3_root_valid_and_invalid(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import validate_s3_root

        for valid in (
            "prices_v3.parquet",
            "usdm_perp_1m_v3.parquet",
            "usdm_perp_funding_v3.parquet",
            "prices_v3_test.parquet",
            "env/prices_v3.parquet",
        ):
            self.assertEqual(validate_s3_root(valid), valid)

        for invalid in (
            "",
            " ",
            "/",
            "/prices_v3.parquet",
            "prices_v3.parquet/",
            "a//b",
            "a/./b",
            "a/../b",
            "prices_*",
            "prices_?",
            "prices\\v3",
            "prices\x00",
            "exchange=Binance",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                validate_s3_root(invalid)

    def test_validate_symbol_scoped_prefix_valid_and_invalid(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            validate_symbol_scoped_prefix,
        )

        for valid in (
            "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/",
            "env/usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=ETHUSDT/",
        ):
            self.assertEqual(validate_symbol_scoped_prefix(valid), valid)

        for invalid in (
            "",
            "/",
            "p/",
            "prices_v3.parquet/",
            "prices_v3.parquet/exchange=Binance/",
            "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT",
            "prices_v3.parquet/exchange=Binance/symbol=../",
            "prices_v3.parquet/exchange=Binance/symbol=BTC*/",
            "/prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/",
            "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/extra/",
            "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/exchange=Other/symbol=ETHUSDT/",
        ):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                validate_symbol_scoped_prefix(invalid)

    def test_validate_symbol_scoped_keys_and_batch_isolation(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            validate_symbol_scoped_keys,
        )

        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        self.assertEqual(validate_symbol_scoped_keys([]), [])
        self.assertEqual(validate_symbol_scoped_keys([], expected_prefix=prefix), [])
        with self.assertRaises(ValueError):
            validate_symbol_scoped_keys([], expected_prefix="prices_v3.parquet/")

        valid_keys = [
            f"{prefix}part.00000.parquet",
            f"{prefix}.staging.part.1704067200000.parquet",
            f"{prefix}.write.lock",
        ]
        self.assertEqual(validate_symbol_scoped_keys(valid_keys, expected_prefix=prefix), valid_keys)

        for bad_keys, exp in (
            (["prices_v3.parquet/part.0.parquet"], None),
            (["prices_v3.parquet/exchange=Binance/part.0.parquet"], None),
            ([prefix], None),
            ([f"{prefix}../ETHUSDT/part.0.parquet"], None),
            ([f"{prefix}part.*.parquet"], None),
            ([f"{prefix}part.1.parquet", "prices_v3.parquet/exchange=Binance/symbol=ETHUSDT/part.2.parquet"], None),
            ([f"{prefix}part.1.parquet", "usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/part.2.parquet"], None),
            (["prices_v3.parquet/exchange=Binance/symbol=ETHUSDT/part.1.parquet"], prefix),
        ):
            with self.subTest(bad_keys=bad_keys, exp=exp), self.assertRaises(ValueError):
                validate_symbol_scoped_keys(bad_keys, expected_prefix=exp)

    def test_path_and_discovery_helpers_reject_invalid_segments_before_boto3(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            count_parts_s3,
            get_s3_glob,
            get_s3_prefix,
            list_part_keys,
            list_s3_symbols,
        )

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mock_boto3:
            for fn, args in (
                (get_s3_prefix, ("bkt", "/bad", "Binance", "BTCUSDT")),
                (get_s3_prefix, ("bkt", "prices_v3.parquet", "Binance/Bad", "BTCUSDT")),
                (get_s3_glob, ("bkt", "prices_v3.parquet", "Binance", "../ETHUSDT")),
                (list_s3_symbols, ("bkt", "prices_v3.parquet/", "Binance")),
                (list_s3_symbols, ("bkt", "prices_v3.parquet", "Binance*")),
                (count_parts_s3, ("bkt", "prices_v3.parquet", "Binance", "")),
                (list_part_keys, ("bkt", "prices_v3.parquet", "Binance", "BTC?")),
            ):
                with self.subTest(fn=fn.__name__, args=args), self.assertRaises(ValueError):
                    fn(*args)
            mock_boto3.assert_not_called()

    def test_delete_s3_prefix_rejects_unsafe_prefixes_with_zero_boto3_calls(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_prefix

        unsafe_prefixes = (
            "",
            "/",
            "p/",
            "prices_v3.parquet/",
            "prices_v3.parquet/exchange=Binance/",
            "prices_v3.parquet/exchange=Binance/symbol=../",
            "prices_v3.parquet/exchange=Binance/symbol=BTC*/",
            "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT",
        )
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mock_boto3:
            for prefix in unsafe_prefixes:
                with self.subTest(prefix=prefix), self.assertRaises(ValueError):
                    delete_s3_prefix("bkt", prefix)
            mock_boto3.assert_not_called()

    def test_delete_s3_keys_rejects_unsafe_keys_with_zero_boto3_calls(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_keys

        btc_prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        eth_prefix = "prices_v3.parquet/exchange=Binance/symbol=ETHUSDT/"
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mock_boto3:
            for keys, exp in (
                (["prices_v3.parquet/part.1.parquet"], None),
                (["prices_v3.parquet/exchange=Binance/part.1.parquet"], None),
                ([f"{btc_prefix}../ETHUSDT/part.1.parquet"], None),
                ([f"{btc_prefix}part.1.parquet", f"{eth_prefix}part.2.parquet"], None),
                ([f"{eth_prefix}part.1.parquet"], btc_prefix),
            ):
                with self.subTest(keys=keys, exp=exp), self.assertRaises(ValueError):
                    delete_s3_keys("bkt", keys, expected_prefix=exp)
            mock_boto3.assert_not_called()

    def test_copy_s3_object_validates_same_symbol_prefix(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import copy_s3_object

        btc_prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        eth_prefix = "prices_v3.parquet/exchange=Binance/symbol=ETHUSDT/"
        src = f"{btc_prefix}.staging.part.1704067200000.parquet"
        dst = f"{btc_prefix}part.00000.parquet"

        mock_s3 = MagicMock()
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3):
            copy_s3_object("bkt", src, dst)
        mock_s3.copy_object.assert_called_once_with(
            Bucket="bkt",
            CopySource={"Bucket": "bkt", "Key": src},
            Key=dst,
        )

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mock_boto3:
            for bad_src, bad_dst in (
                (src, f"{eth_prefix}part.00000.parquet"),
                ("prices_v3.parquet/part.1.parquet", dst),
                (f"{btc_prefix}../BTCUSDT/part.1.parquet", dst),
            ):
                with self.subTest(bad_src=bad_src, bad_dst=bad_dst), self.assertRaises(ValueError):
                    copy_s3_object("bkt", bad_src, bad_dst)
            mock_boto3.assert_not_called()

    def test_count_parts_and_list_part_keys_ignore_staging_objects(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            count_parts_s3,
            list_part_keys,
        )

        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        fake_page = {
            "Contents": [
                {"Key": f"{prefix}part.00000.parquet"},
                {"Key": f"{prefix}.staging.part.1704067200000.parquet"},
                {"Key": f"{prefix}part.1704067200000.parquet"},
                {"Key": f"{prefix}.write.lock"},
            ]
        }
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [fake_page]
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3):
            self.assertEqual(count_parts_s3("bkt", "prices_v3.parquet", "Binance", "BTCUSDT"), 2)
            keys = list_part_keys("bkt", "prices_v3.parquet", "Binance", "BTCUSDT", exclude="part.00000.parquet")
        self.assertEqual(keys, [f"{prefix}part.1704067200000.parquet"])

    def test_zero_byte_symbol_directory_marker_allowed_only_with_matching_expected_prefix(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            delete_s3_prefix,
            validate_symbol_scoped_keys,
        )

        btc_prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        eth_prefix = "prices_v3.parquet/exchange=Binance/symbol=ETHUSDT/"

        # Exact symbol directory marker is permitted when expected_prefix explicitly matches
        keys_with_marker = [btc_prefix, f"{btc_prefix}part.00000.parquet"]
        self.assertEqual(
            validate_symbol_scoped_keys(keys_with_marker, expected_prefix=btc_prefix),
            keys_with_marker,
        )

        # Still rejected when expected_prefix is None, mismatched, or not symbol-scoped
        for bad_keys, exp in (
            ([btc_prefix], None),
            ([btc_prefix], eth_prefix),
            (["prices_v3.parquet/"], "prices_v3.parquet/"),
            (["prices_v3.parquet/exchange=Binance/"], "prices_v3.parquet/exchange=Binance/"),
        ):
            with self.subTest(bad_keys=bad_keys, exp=exp), self.assertRaises(ValueError):
                validate_symbol_scoped_keys(bad_keys, expected_prefix=exp)

        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [
            {"Contents": [{"Key": btc_prefix}, {"Key": f"{btc_prefix}part.00000.parquet"}]}
        ]
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator
        mock_s3.delete_objects.return_value = {"Errors": []}

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3):
            deleted = delete_s3_prefix("bkt", btc_prefix)

        self.assertEqual(deleted, 2)
        deleted_objs = mock_s3.delete_objects.call_args.kwargs["Delete"]["Objects"]
        self.assertEqual(
            deleted_objs,
            [{"Key": btc_prefix}, {"Key": f"{btc_prefix}part.00000.parquet"}],
        )


class TestRemoveSymbolS3DateRangeAndDryRun(unittest.TestCase):
    """Offline unit tests for remove_symbol_s3 validation, --dry-run, and UTC date-range removal."""

    def _assert_v3_compliant_file(self, path: Path, expected_cols: list[str]) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        schema = pq.read_schema(path)
        names = [f.name for f in schema]
        self.assertNotIn("exchange", names)
        self.assertNotIn("symbol", names)
        self.assertIn("date", names)
        self.assertEqual(schema.field("date").type, pa.timestamp("us", tz="UTC"))
        self.assertIn("date", schema.pandas_metadata.get("index_columns", []))
        self.assertTrue(pa.types.is_dictionary(schema.field("yymm").type))
        data_cols = [n for n in names if n != "date"]
        self.assertEqual(data_cols, expected_cols)

    def test_cli_upfront_validation_exits_one_with_zero_s3_or_duckdb_calls(self):
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        invalid_argvs = (
            ["--symbol", "../BTC", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTC*", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTC USDT", "--bucket", "bkt", "--yes"],
            ["--symbol", "", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTCUSDT", "--exchange", "Binance/USDM", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTCUSDT", "--exchange", "*", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTCUSDT", "--price-root", "/prices_v3.parquet", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTCUSDT", "--price-root", "prices_v3.parquet/", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTCUSDT", "--price-root", "../bad", "--bucket", "bkt", "--yes"],
            ["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2026-13-45"],
            ["--symbol", "BTCUSDT", "--bucket", "bkt", "--end-date", "not-a-date"],
            ["--symbol", "BTCUSDT", "--bucket", "bkt", "--start-date", "2026/01/05", "--end-date", "2026/01/02"],
            [
                "--symbol",
                "BTCUSDT",
                "--bucket",
                "bkt",
                "--start-date",
                "2026-01-02T12:00:00Z",
                "--end-date",
                "2026-01-02T11:59:59Z",
            ],
        )

        with (
            patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client") as mock_rm_boto,
            patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mock_s3_boto,
            patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.duckdb.connect") as mock_duck,
        ):
            for argv in invalid_argvs:
                with self.subTest(argv=argv), self.assertRaises(SystemExit) as ctx:
                    run(argv)
                self.assertEqual(ctx.exception.code, 1)
            mock_rm_boto.assert_not_called()
            mock_s3_boto.assert_not_called()
            mock_duck.assert_not_called()

    def test_whole_symbol_dry_run_previews_and_skips_deletion(self):
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        keys = ["prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"]
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [{"Contents": [{"Key": k} for k in keys]}]
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator

        captured = StringIO()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client", return_value=mock_s3),
            patch("sys.stdout", captured),
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--dry-run"])

        self.assertEqual(ctx.exception.code, 0)
        self.assertIn("DRY RUN", captured.getvalue())
        mock_s3.delete_objects.assert_not_called()

    def test_date_range_dry_run_via_cli_performs_zero_writes_or_deletes(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        dates = pd.to_datetime(
            ["2026-01-01T23:59:00Z", "2026-01-02T00:00:00Z", "2026-01-03T12:00:00Z", "2026-01-04T00:00:00Z"],
            utc=True,
        )
        df = pd.DataFrame(
            {
                "yymm": ["2601"] * 4,
                "open": [100.0, 101.0, 102.0, 103.0],
                "high": [101.0, 102.0, 103.0, 104.0],
                "low": [99.0, 100.0, 101.0, 102.0],
                "close": [100.5, 101.5, 102.5, 103.5],
                "volume": [10.0, 11.0, 12.0, 13.0],
            },
            index=pd.Index(dates, name="date"),
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            sym_dir = Path(tmpdir)
            part1 = sym_dir / "part.1.parquet"
            write_parquet_v3_local(df, part1)
            prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
            captured = StringIO()
            local_con = duckdb.connect()

            with (
                patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.duckdb.connect", return_value=local_con),
                patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.configure_duckdb_s3", side_effect=lambda c: c),
                patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3") as mock_write,
                patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys") as mock_delete,
                patch("sys.stdout", captured),
                self.assertRaises(SystemExit) as ctx,
            ):
                run([
                    "--symbol",
                    "BTCUSDT",
                    "--bucket",
                    "bkt",
                    "--start-date",
                    "2026/01/02",
                    "--end-date",
                    "2026/01/03",
                    "--dry-run",
                ])

            self.assertEqual(ctx.exception.code, 0)
            mock_write.assert_not_called()
            mock_delete.assert_not_called()
            out = captured.getvalue()
            self.assertIn("original_rows:         4", out)
            self.assertIn("removed_rows:          2", out)
            self.assertIn("kept_rows:             2", out)
            self.assertIn("DRY RUN", out)

    def test_date_range_inclusive_bounds_open_ended_zero_match_and_full_match(self):
        import duckdb
        import pyarrow.parquet as pq

        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import (
            _parse_utc_bound,
            remove_date_range_for_symbol,
        )

        # Subcase 1: Both bounds YYYY/MM/DD (start 00:00:00Z, end 23:59:59.999999Z)
        with tempfile.TemporaryDirectory() as tmpdir:
            sym_dir = Path(tmpdir)
            dates = pd.DatetimeIndex(
                [
                    datetime(2026, 1, 1, 23, 59, 0, tzinfo=timezone.utc),
                    datetime(2026, 1, 2, 0, 0, 0, tzinfo=timezone.utc),
                    datetime(2026, 1, 3, 23, 59, 59, 999999, tzinfo=timezone.utc),
                    datetime(2026, 1, 4, 0, 0, 0, tzinfo=timezone.utc),
                ]
            )
            df = pd.DataFrame(
                {
                    "yymm": ["2601"] * 4,
                    "open": [1.0, 2.0, 3.0, 4.0],
                    "high": [1.0, 2.0, 3.0, 4.0],
                    "low": [1.0, 2.0, 3.0, 4.0],
                    "close": [1.0, 2.0, 3.0, 4.0],
                    "volume": [10.0, 20.0, 30.0, 40.0],
                },
                index=pd.Index(dates, name="date"),
            )
            write_parquet_v3_local(df, sym_dir / "part.1.parquet")
            prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
            copied_calls = []
            deleted_calls = []

            def fake_copy(_bucket, src_key, dst_key):
                self.assertTrue(src_key.startswith(prefix))
                self.assertTrue(Path(src_key).name.startswith(".staging.part."))
                self.assertTrue(dst_key.startswith(prefix))
                copied_calls.append((src_key, dst_key))
                shutil.copy2(sym_dir / Path(src_key).name, sym_dir / Path(dst_key).name)

            def fake_delete(_bucket, keys, expected_prefix=None):
                deleted_calls.append((list(keys), expected_prefix))
                for k in keys:
                    (sym_dir / Path(k).name).unlink()
                return len(keys)

            con = duckdb.connect()
            try:
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=fake_copy),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=fake_delete),
                ):
                    res = remove_date_range_for_symbol(
                        bucket="bkt",
                        price_root="prices_v3.parquet",
                        exchange="Binance",
                        symbol="BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/03", is_end=True),
                        assume_yes=True,
                        con=con,
                    )
            finally:
                con.close()

            self.assertEqual(res["original_rows"], 4)
            self.assertEqual(res["removed_rows"], 2)
            self.assertEqual(res["kept_rows"], 2)
            self.assertEqual(res["kept_rows"] + res["removed_rows"], res["original_rows"])
            self.assertEqual(res["deleted_keys"], 1)
            self.assertEqual(len(copied_calls), 1)
            self.assertEqual(len(deleted_calls), 1)
            self.assertEqual(deleted_calls[0][1], prefix)
            self.assertEqual(deleted_calls[0][0], [f"{prefix}part.1.parquet", copied_calls[0][0]])
            self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
            remaining = list(sym_dir.glob("part.*.parquet"))
            self.assertEqual(len(remaining), 1)
            self._assert_v3_compliant_file(remaining[0], ["yymm", "open", "high", "low", "close", "volume"])
            kept_df = pq.read_table(remaining[0]).to_pandas()
            self.assertEqual(list(kept_df["close"]), [1.0, 4.0])

        # Subcase 2: ISO-8601 timestamp bounds, --start-date only, --end-date only, and 0 matching rows
        for label, start_raw, end_raw, expected_closes in (
            ("iso_exact", "2026-01-02T00:01:00Z", "2026-01-02T00:02:00Z", [1.0, 4.0]),
            ("start_only", "2026-01-02T00:02:00Z", None, [1.0, 2.0]),
            ("end_only", None, "2026-01-02T00:01:00Z", [3.0, 4.0]),
            ("zero_match", "2026-01-05T00:00:00Z", "2026-01-06T00:00:00Z", [1.0, 2.0, 3.0, 4.0]),
        ):
            with self.subTest(label=label), tempfile.TemporaryDirectory() as tmpdir:
                sym_dir = Path(tmpdir)
                dates = pd.to_datetime(
                    [
                        "2026-01-02T00:00:00Z",
                        "2026-01-02T00:01:00Z",
                        "2026-01-02T00:02:00Z",
                        "2026-01-02T00:03:00Z",
                    ],
                    utc=True,
                )
                df = pd.DataFrame(
                    {
                        "yymm": ["2601"] * 4,
                        "open": [1.0, 2.0, 3.0, 4.0],
                        "high": [1.0, 2.0, 3.0, 4.0],
                        "low": [1.0, 2.0, 3.0, 4.0],
                        "close": [1.0, 2.0, 3.0, 4.0],
                        "volume": [10.0, 20.0, 30.0, 40.0],
                    },
                    index=pd.Index(dates, name="date"),
                )
                write_parquet_v3_local(df, sym_dir / "part.1.parquet")
                prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
                deleted_calls = []

                def fake_copy_sub(_bucket, src_key, dst_key, d=sym_dir):
                    shutil.copy2(d / Path(src_key).name, d / Path(dst_key).name)

                def fake_del(_bucket, keys, expected_prefix=None, d=sym_dir, calls=deleted_calls):
                    calls.append((list(keys), expected_prefix))
                    for k in keys:
                        (d / Path(k).name).unlink()
                    return len(keys)

                con = duckdb.connect()
                try:
                    with (
                        patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                        patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                        patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                        patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))) as mock_write,
                        patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=fake_copy_sub),
                        patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=fake_del) as mock_del,
                    ):
                        res = remove_date_range_for_symbol(
                            bucket="bkt",
                            price_root="prices_v3.parquet",
                            exchange="Binance",
                            symbol="BTCUSDT",
                            start_dt=_parse_utc_bound(start_raw, is_end=False) if start_raw else None,
                            end_dt=_parse_utc_bound(end_raw, is_end=True) if end_raw else None,
                            assume_yes=True,
                            con=con,
                        )
                finally:
                    con.close()

                if label == "zero_match":
                    self.assertEqual(res["removed_rows"], 0)
                    mock_write.assert_not_called()
                    mock_del.assert_not_called()
                else:
                    self.assertEqual(res["kept_rows"], len(expected_closes))
                    self.assertEqual(res["kept_rows"] + res["removed_rows"], res["original_rows"])
                self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
                remaining = list(sym_dir.glob("part.*.parquet"))
                self.assertEqual(len(remaining), 1)
                self.assertEqual(list(pq.read_table(remaining[0]).to_pandas()["close"]), expected_closes)

        # Subcase 3: 100% match -> explicit warning on prompt abort; with assume_yes deletes ONLY snapshotted part keys
        with tempfile.TemporaryDirectory() as tmpdir:
            sym_dir = Path(tmpdir)
            dates = pd.to_datetime(["2026-01-02T00:00:00Z", "2026-01-02T00:01:00Z"], utc=True)
            df = pd.DataFrame(
                {
                    "yymm": ["2601", "2601"],
                    "open": [1.0, 2.0],
                    "high": [1.0, 2.0],
                    "low": [1.0, 2.0],
                    "close": [1.0, 2.0],
                    "volume": [10.0, 20.0],
                },
                index=pd.Index(dates, name="date"),
            )
            write_parquet_v3_local(df, sym_dir / "part.1.parquet")
            (sym_dir / ".write.lock").write_text("keep-non-part-object")
            prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
            captured = StringIO()
            con = duckdb.connect()
            try:
                # First: interactive abort checks 100%-deletion warning
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3") as mock_write,
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys") as mock_del,
                    patch("builtins.input", return_value="WRONG"),
                    patch("sys.stdout", captured),
                ):
                    abort_res = remove_date_range_for_symbol(
                        bucket="bkt",
                        price_root="prices_v3.parquet",
                        exchange="Binance",
                        symbol="BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/01", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/03", is_end=True),
                        assume_yes=False,
                        con=con,
                    )
                self.assertTrue(abort_res["aborted"])
                self.assertIn("100% of rows", captured.getvalue())
                mock_write.assert_not_called()
                mock_del.assert_not_called()

                # Second: assume_yes=True deletes ONLY snapshotted part.*.parquet keys
                deleted_calls = []

                def fake_del_full(_bucket, keys, expected_prefix=None):
                    deleted_calls.append((list(keys), expected_prefix))
                    for k in keys:
                        (sym_dir / Path(k).name).unlink()
                    return len(keys)

                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3") as mock_write,
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=fake_del_full),
                ):
                    full_res = remove_date_range_for_symbol(
                        bucket="bkt",
                        price_root="prices_v3.parquet",
                        exchange="Binance",
                        symbol="BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/01", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/03", is_end=True),
                        assume_yes=True,
                        con=con,
                    )
            finally:
                con.close()

            self.assertEqual(full_res["kept_rows"], 0)
            self.assertEqual(full_res["removed_rows"], 2)
            self.assertEqual(full_res["deleted_keys"], 1)
            mock_write.assert_not_called()
            self.assertEqual(deleted_calls, [([f"{prefix}part.1.parquet"], prefix)])
            self.assertFalse((sym_dir / "part.1.parquet").exists())
            self.assertTrue((sym_dir / ".write.lock").exists())

    def test_date_range_preserves_spot_usdm_and_funding_schemas(self):
        import duckdb
        import numpy as np
        import pyarrow as pa
        import pyarrow.parquet as pq

        from groai_fi_datastore_shared.Binance.BinanceFuturesDownloader import (
            _shape_funding_rate_df,
            _shape_usdm_klines_df,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import (
            _parse_utc_bound,
            remove_date_range_for_symbol,
        )

        def _local_copy(d: Path, src_key: str, dst_key: str) -> None:
            shutil.copy2(d / Path(src_key).name, d / Path(dst_key).name)

        def _local_del(d: Path, keys: list[str]) -> int:
            for k in keys:
                (d / Path(k).name).unlink()
            return len(keys)

        # 1. Legacy Spot file with exchange/symbol columns stripped on rewrite
        with tempfile.TemporaryDirectory() as tmpdir:
            sym_dir = Path(tmpdir)
            dates = pd.to_datetime(["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"], utc=True)
            leg_df = pd.DataFrame({
                "date": dates,
                "yymm": ["2601", "2601"],
                "open": [10.0, 20.0],
                "high": [11.0, 21.0],
                "low": [9.0, 19.0],
                "close": [10.5, 20.5],
                "volume": [100.0, 200.0],
                "exchange": ["Binance", "Binance"],
                "symbol": ["BTCUSDT", "BTCUSDT"],
            })
            pq.write_table(pa.Table.from_pandas(leg_df, preserve_index=False), sym_dir / "part.1.parquet")
            prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
            con = duckdb.connect()
            try:
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=lambda _b, src, dst, d=sym_dir: _local_copy(d, src, dst)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=lambda _b, keys, expected_prefix=None, d=sym_dir: _local_del(d, keys)),
                ):
                    remove_date_range_for_symbol(
                        bucket="bkt",
                        price_root="prices_v3.parquet",
                        exchange="Binance",
                        symbol="BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True,
                        con=con,
                    )
            finally:
                con.close()
            self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
            remaining = list(sym_dir.glob("part.*.parquet"))
            self.assertEqual(len(remaining), 1)
            self._assert_v3_compliant_file(remaining[0], ["yymm", "open", "high", "low", "close", "volume"])

        # 2. USD-M extended klines (INT64 number_of_trades preserved)
        with tempfile.TemporaryDirectory() as tmpdir:
            sym_dir = Path(tmpdir)
            t0 = int(datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
            t1 = int(datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
            df_usdm = _shape_usdm_klines_df([
                [t0, "100.0", "101.0", "99.0", "100.5", "10.0", t0 + 59_999, "1005.0", 42, "5.0", "502.5", "0"],
                [t1, "101.0", "102.0", "100.0", "101.5", "11.0", t1 + 59_999, "1116.5", 55, "6.0", "609.0", "0"],
            ])
            write_parquet_v3_local(df_usdm, sym_dir / "part.1.parquet")
            prefix = "usdm_perp_1m_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/"
            con = duckdb.connect()
            try:
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=lambda _b, src, dst, d=sym_dir: _local_copy(d, src, dst)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=lambda _b, keys, expected_prefix=None, d=sym_dir: _local_del(d, keys)),
                ):
                    remove_date_range_for_symbol(
                        bucket="bkt",
                        price_root="usdm_perp_1m_v3.parquet",
                        exchange="BinanceUSDM",
                        symbol="BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True,
                        con=con,
                    )
            finally:
                con.close()
            self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
            remaining = list(sym_dir.glob("part.*.parquet"))
            self.assertEqual(len(remaining), 1)
            expected_usdm_cols = [
                "yymm",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "quote_asset_volume",
                "number_of_trades",
                "taker_buy_base_asset_volume",
                "taker_buy_quote_asset_volume",
            ]
            self._assert_v3_compliant_file(remaining[0], expected_usdm_cols)
            kept_usdm = pq.read_table(remaining[0]).to_pandas()
            self.assertEqual(str(kept_usdm["number_of_trades"].dtype), "int64")
            self.assertEqual(list(kept_usdm["number_of_trades"]), [42])

        # 3. Funding rates (nullable NaN mark_price preserved)
        with tempfile.TemporaryDirectory() as tmpdir:
            sym_dir = Path(tmpdir)
            t0 = int(datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
            t1 = int(datetime(2026, 1, 2, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
            df_fund = _shape_funding_rate_df([
                {"symbol": "BTCUSDT", "fundingTime": t0, "fundingRate": "0.0001", "markPrice": ""},
                {"symbol": "BTCUSDT", "fundingTime": t1, "fundingRate": "0.0002", "markPrice": "42000.0"},
            ])
            write_parquet_v3_local(df_fund, sym_dir / "part.1.parquet")
            prefix = "usdm_perp_funding_v3.parquet/exchange=BinanceUSDM/symbol=BTCUSDT/"
            con = duckdb.connect()
            try:
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=lambda _b, src, dst, d=sym_dir: _local_copy(d, src, dst)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=lambda _b, keys, expected_prefix=None, d=sym_dir: _local_del(d, keys)),
                ):
                    remove_date_range_for_symbol(
                        bucket="bkt",
                        price_root="usdm_perp_funding_v3.parquet",
                        exchange="BinanceUSDM",
                        symbol="BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True,
                        con=con,
                    )
            finally:
                con.close()
            self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
            remaining = list(sym_dir.glob("part.*.parquet"))
            self.assertEqual(len(remaining), 1)
            self._assert_v3_compliant_file(remaining[0], ["yymm", "funding_rate", "mark_price"])
            kept_fund = pq.read_table(remaining[0]).to_pandas()
            self.assertTrue(np.isnan(kept_fund.iloc[0]["mark_price"]))

    def test_date_range_post_write_validation_failure_keeps_old_parts(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import (
            _parse_utc_bound,
            remove_date_range_for_symbol,
        )

        with tempfile.TemporaryDirectory() as tmpdir:
            sym_dir = Path(tmpdir)
            dates = pd.to_datetime(["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"], utc=True)
            df = pd.DataFrame(
                {
                    "yymm": ["2601", "2601"],
                    "open": [1.0, 2.0],
                    "high": [1.0, 2.0],
                    "low": [1.0, 2.0],
                    "close": [1.0, 2.0],
                    "volume": [10.0, 20.0],
                },
                index=pd.Index(dates, name="date"),
            )
            part1 = sym_dir / "part.1.parquet"
            write_parquet_v3_local(df, part1)
            prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
            deleted_calls = []

            def fake_copy(_bucket, src_key, dst_key):
                shutil.copy2(sym_dir / Path(src_key).name, sym_dir / Path(dst_key).name)

            def fake_del(_bucket, keys, expected_prefix=None):
                deleted_calls.append((list(keys), expected_prefix))
                for k in keys:
                    (sym_dir / Path(k).name).unlink(missing_ok=True)
                return len(keys)

            con = duckdb.connect()
            try:
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=fake_copy),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.count_rows_s3", return_value=0),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=fake_del),
                    self.assertRaisesRegex(RuntimeError, "validation FAILED"),
                ):
                    remove_date_range_for_symbol(
                        bucket="bkt",
                        price_root="prices_v3.parquet",
                        exchange="Binance",
                        symbol="BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True,
                        con=con,
                    )
            finally:
                con.close()

            self.assertEqual(len(deleted_calls), 1)
            cleaned_keys, cleaned_prefix = deleted_calls[0]
            self.assertEqual(cleaned_prefix, prefix)
            self.assertNotIn(f"{prefix}part.1.parquet", cleaned_keys)
            self.assertTrue(any(Path(k).name.startswith(".staging.part.") for k in cleaned_keys))
            self.assertTrue(any(Path(k).name.startswith("part.") for k in cleaned_keys))
            self.assertEqual([p.name for p in sorted(sym_dir.glob("*.parquet"))], ["part.1.parquet"])

    def test_parse_utc_bound_python39_strict_iso_and_fractional_seconds(self):
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import (
            _parse_utc_bound,
            run,
        )

        # Malformed date-only + Z/offset or trailing dot must raise ValueError across Python 3.9+
        for bad in (
            "2026-01-01Z",
            "2026-01-01z",
            "2026-01-01+00:00",
            "2026/01/01Z",
            "2026-01-01T00:00.5Z",
            "2026-01-01T00:00:00.",
            "2026-01-01T00:00:00.1234567Z",
        ):
            for is_end in (False, True):
                with self.subTest(bad=bad, is_end=is_end), self.assertRaises(ValueError):
                    _parse_utc_bound(bad, is_end=is_end)

        with (
            patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client") as mock_rm_boto,
            patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mock_s3_boto,
            patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.duckdb.connect") as mock_duck,
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--symbol", "BTCUSDT", "--bucket", "bkt", "--end-date", "2026-01-01Z"])
        self.assertEqual(ctx.exception.code, 1)
        mock_rm_boto.assert_not_called()
        mock_s3_boto.assert_not_called()
        mock_duck.assert_not_called()

        # Sub-second ISO-8601 fractional seconds & HH:MM without seconds must parse cleanly on Python 3.9+
        self.assertEqual(
            _parse_utc_bound("2026-01-01T00:00:00.5Z", is_end=True),
            datetime(2026, 1, 1, 0, 0, 0, 500000, tzinfo=timezone.utc),
        )
        self.assertEqual(
            _parse_utc_bound("2026-01-01T00:00:00.1234Z", is_end=False),
            datetime(2026, 1, 1, 0, 0, 0, 123400, tzinfo=timezone.utc),
        )
        self.assertEqual(
            _parse_utc_bound("2026-01-01T00:01Z", is_end=False),
            datetime(2026, 1, 1, 0, 1, 0, tzinfo=timezone.utc),
        )
        self.assertEqual(
            _parse_utc_bound("2026-01-01 02:00:00+02:00", is_end=True),
            datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
        )

    def test_date_range_staging_and_promotion_failure_leaves_no_live_corrupt_parts(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import (
            _parse_utc_bound,
            remove_date_range_for_symbol,
        )

        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        dates = pd.to_datetime(["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"], utc=True)
        df = pd.DataFrame(
            {
                "yymm": ["2601", "2601"],
                "open": [1.0, 2.0],
                "high": [1.0, 2.0],
                "low": [1.0, 2.0],
                "close": [1.0, 2.0],
                "volume": [10.0, 20.0],
            },
            index=pd.Index(dates, name="date"),
        )

        def _setup_dir(tmpdir: str) -> tuple[Path, list[tuple[list[str], str | None]]]:
            sym_dir = Path(tmpdir)
            write_parquet_v3_local(df, sym_dir / "part.1.parquet")
            deleted_calls: list[tuple[list[str], str | None]] = []
            return sym_dir, deleted_calls

        def _fake_del(sym_dir: Path, deleted_calls: list[tuple[list[str], str | None]]):
            def _inner(_bucket, keys, expected_prefix=None):
                deleted_calls.append((list(keys), expected_prefix))
                for k in keys:
                    (sym_dir / Path(k).name).unlink(missing_ok=True)
                return len(keys)
            return _inner

        con = duckdb.connect()
        try:
            # 1. Corrupt/truncated staging file -> fails before copy_s3_object, staging deleted, zero leaked parts
            with tempfile.TemporaryDirectory() as tmpdir:
                sym_dir, deleted_calls = _setup_dir(tmpdir)
                mock_copy = MagicMock()
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda _d, p: Path(p).write_bytes(b"corrupt")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", mock_copy),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=_fake_del(sym_dir, deleted_calls)),
                    self.assertRaisesRegex(RuntimeError, "validation FAILED"),
                ):
                    remove_date_range_for_symbol(
                        "bkt", "prices_v3.parquet", "Binance", "BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True, con=con,
                    )
                mock_copy.assert_not_called()
                self.assertEqual([p.name for p in sym_dir.glob("*.parquet")], ["part.1.parquet"])
                self.assertEqual(len(deleted_calls), 1)
                self.assertTrue(Path(deleted_calls[0][0][0]).name.startswith(".staging.part."))

            # 2. Staging bounds mismatch (same row count, shifted timestamp) -> fails before copy_s3_object
            with tempfile.TemporaryDirectory() as tmpdir:
                sym_dir, deleted_calls = _setup_dir(tmpdir)
                shifted_df = df.iloc[:1].copy()
                shifted_df.index = pd.DatetimeIndex(
                    [datetime(2025, 12, 31, 0, 0, tzinfo=timezone.utc)], name="date"
                )
                mock_copy = MagicMock()
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda _d, p: write_parquet_v3_local(shifted_df, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", mock_copy),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=_fake_del(sym_dir, deleted_calls)),
                    self.assertRaisesRegex(RuntimeError, "validation FAILED"),
                ):
                    remove_date_range_for_symbol(
                        "bkt", "prices_v3.parquet", "Binance", "BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True, con=con,
                    )
                mock_copy.assert_not_called()
                self.assertEqual([p.name for p in sym_dir.glob("*.parquet")], ["part.1.parquet"])

            # 3. copy_s3_object raises -> cleans up staging
            with tempfile.TemporaryDirectory() as tmpdir:
                sym_dir, deleted_calls = _setup_dir(tmpdir)
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=OSError("S3 copy 503")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=_fake_del(sym_dir, deleted_calls)),
                    self.assertRaisesRegex(OSError, "S3 copy 503"),
                ):
                    remove_date_range_for_symbol(
                        "bkt", "prices_v3.parquet", "Binance", "BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True, con=con,
                    )
                self.assertEqual([p.name for p in sym_dir.glob("*.parquet")], ["part.1.parquet"])
                self.assertEqual(len(deleted_calls), 1)
                self.assertTrue(Path(deleted_calls[0][0][0]).name.startswith(".staging.part."))

            # 4. Post-promotion count_rows_s3 raises -> deletes BOTH new_key & staging_key, leaving part.1.parquet intact
            with tempfile.TemporaryDirectory() as tmpdir:
                sym_dir, deleted_calls = _setup_dir(tmpdir)
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.copy_s3_object", side_effect=lambda _b, src, dst, d=sym_dir: shutil.copy2(d / Path(src).name, d / Path(dst).name)),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.count_rows_s3", side_effect=RuntimeError("S3 read corrupt")),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.delete_s3_keys", side_effect=_fake_del(sym_dir, deleted_calls)),
                    self.assertRaisesRegex(RuntimeError, "validation FAILED"),
                ):
                    remove_date_range_for_symbol(
                        "bkt", "prices_v3.parquet", "Binance", "BTCUSDT",
                        start_dt=_parse_utc_bound("2026/01/02", is_end=False),
                        end_dt=_parse_utc_bound("2026/01/02", is_end=True),
                        assume_yes=True, con=con,
                    )
                self.assertEqual([p.name for p in sym_dir.glob("*.parquet")], ["part.1.parquet"])
                self.assertEqual(len(deleted_calls), 1)
                self.assertEqual(len(deleted_calls[0][0]), 2)
                self.assertNotIn(f"{prefix}part.1.parquet", deleted_calls[0][0])
        finally:
            con.close()

    def test_whole_symbol_bucket_prevalidation_folder_marker_and_partial_delete_exit_code(self):
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        # 1. Invalid bucket in both whole-symbol and date-range mode exits 1 before boto3 or DuckDB
        for extra in ([], ["--start-date", "2026/01/01"]):
            for bad_bucket in ("bad/bucket", "bad bucket"):
                with (
                    self.subTest(bad_bucket=bad_bucket, extra=extra),
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client") as mock_rm_boto,
                    patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mock_s3_boto,
                    patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3.duckdb.connect") as mock_duck,
                    self.assertRaises(SystemExit) as ctx,
                ):
                    run(["--symbol", "BTCUSDT", "--bucket", bad_bucket, "--yes", *extra])
                self.assertEqual(ctx.exception.code, 1)
                mock_rm_boto.assert_not_called()
                mock_s3_boto.assert_not_called()
                mock_duck.assert_not_called()

        # 2. Whole-symbol deletion with 0-byte directory marker + part object succeeds cleanly
        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        keys_with_marker = [prefix, f"{prefix}part.00000.parquet"]
        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [{"Contents": [{"Key": k} for k in keys_with_marker]}]
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator
        mock_s3.delete_objects.return_value = {"Errors": []}

        with (
            patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client", return_value=mock_s3),
            patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3),
        ):
            run(["--symbol", "BTCUSDT", "--bucket", "test-bucket", "--yes"])
        self.assertEqual(
            mock_s3.delete_objects.call_args.kwargs["Delete"]["Objects"],
            [{"Key": k} for k in keys_with_marker],
        )

        # 3. Partial batch failure (deleted < len(keys)) must exit 1 instead of printing success
        mock_s3.delete_objects.return_value = {
            "Errors": [{"Key": f"{prefix}part.00000.parquet", "Message": "AccessDenied"}]
        }
        captured = StringIO()
        with (
            patch("groai_fi_datastore_shared.Binance.cli.remove_symbol_s3._boto3_client", return_value=mock_s3),
            patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3),
            patch("sys.stdout", captured),
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--symbol", "BTCUSDT", "--bucket", "test-bucket", "--yes"])
        self.assertEqual(ctx.exception.code, 1)
        out = captured.getvalue()
        self.assertIn("incomplete", out)
        self.assertNotIn("✓ Deleted", out)


class TestStagingPromotionAndBackfillSnapshotUnit(unittest.TestCase):
    """Offline unit tests for backfill_fix_s3 staging validation & pre-read snapshot safety."""

    def _make_spot_df(self, ts_str: str, close: float) -> pd.DataFrame:
        dates = pd.to_datetime([ts_str], utc=True)
        return pd.DataFrame(
            {
                "yymm": ["2601"],
                "open": [close],
                "high": [close],
                "low": [close],
                "close": [close],
                "volume": [10.0],
            },
            index=pd.Index(dates, name="date"),
        )

    def test_backfill_cli_rejects_invalid_symbol_before_duckdb(self):
        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import run

        with (
            patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.duckdb.connect") as mock_duck,
            patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.configure_duckdb_s3") as mock_cfg,
            self.assertRaises(SystemExit) as ctx,
        ):
            run(["--symbols", "../BAD", "--bucket", "bkt"])
        self.assertEqual(ctx.exception.code, 1)
        mock_duck.assert_not_called()
        mock_cfg.assert_not_called()

    def test_backfill_staging_failure_preserves_canonical_and_old_parts(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import run_for_symbol
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        con = duckdb.connect()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                sym_dir = Path(tmpdir)
                canonical = sym_dir / "part.00000.parquet"
                part1 = sym_dir / "part.1.parquet"
                write_parquet_v3_local(self._make_spot_df("2026-01-01T00:00:00Z", 100.0), canonical)
                write_parquet_v3_local(self._make_spot_df("2026-01-01T00:01:00Z", 101.0), part1)
                orig_canonical_bytes = canonical.read_bytes()
                prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"

                # Subcase A: pre-write count mismatch aborts before write_parquet_to_s3 and copy_s3_object
                mock_write = MagicMock()
                mock_copy = MagicMock()

                class _FakeCountMismatchCon:
                    def execute(self, sql):
                        if "COUNT(DISTINCT date)" in sql:
                            res = MagicMock()
                            res.fetchone.return_value = (999,)
                            return res
                        return con.execute(sql)

                with (
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.count_rows_s3", return_value=2),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.write_parquet_to_s3", mock_write),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.copy_s3_object", mock_copy),
                    self.assertRaisesRegex(RuntimeError, "before write"),
                ):
                    run_for_symbol("BTCUSDT", "bkt", "prices_v3.parquet", "Binance", con=_FakeCountMismatchCon())

                mock_write.assert_not_called()
                mock_copy.assert_not_called()
                self.assertEqual(canonical.read_bytes(), orig_canonical_bytes)
                self.assertTrue(part1.exists())

                deleted_batches = []

                def fake_delete(_bucket, keys, expected_prefix=None):
                    deleted_batches.append((list(keys), expected_prefix))
                    for k in keys:
                        (sym_dir / Path(k).name).unlink(missing_ok=True)
                    return len(keys)

                # Subcase B: staging count mismatch -> copy_s3_object NOT called, canonical & part1 untouched
                with (
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d.iloc[:1], Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.copy_s3_object", mock_copy),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.delete_s3_keys", side_effect=fake_delete),
                    self.assertRaisesRegex(RuntimeError, "validation FAILED"),
                ):
                    run_for_symbol("BTCUSDT", "bkt", "prices_v3.parquet", "Binance", con=con)

                mock_copy.assert_not_called()
                self.assertEqual(canonical.read_bytes(), orig_canonical_bytes)
                self.assertTrue(part1.exists())
                self.assertEqual(len(deleted_batches), 1)
                self.assertTrue(Path(deleted_batches[0][0][0]).name.startswith(".staging.part."))
                self.assertEqual(deleted_batches[0][1], prefix)
                self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
        finally:
            con.close()

    def test_backfill_snapshots_old_keys_before_reading_to_protect_concurrent_parts(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import run_for_symbol
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        con = duckdb.connect()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                sym_dir = Path(tmpdir)
                part1 = sym_dir / "part.1.parquet"
                concurrent_part = sym_dir / "part.9999999999999.parquet"
                write_parquet_v3_local(self._make_spot_df("2026-01-01T00:00:00Z", 100.0), part1)

                prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
                call_order = []
                deleted_keys_seen = []

                def fake_list_parts(_bkt, _pr, _ex, _sym, exclude=None):
                    call_order.append("list_part_keys")
                    return [
                        f"{prefix}{p.name}"
                        for p in sorted(sym_dir.glob("part.*.parquet"))
                        if p.name != exclude
                    ]

                def fake_write(df, path):
                    call_order.append("write_parquet_to_s3")
                    write_parquet_v3_local(df, Path(path))
                    # Simulate concurrent uploader landing a new part during backfill write
                    write_parquet_v3_local(
                        self._make_spot_df("2026-01-01T00:05:00Z", 105.0),
                        concurrent_part,
                    )

                def fake_copy(_bkt, src_key, dst_key):
                    call_order.append("copy_s3_object")
                    shutil.copy2(sym_dir / Path(src_key).name, sym_dir / Path(dst_key).name)

                def fake_delete(_bkt, keys, expected_prefix=None):
                    call_order.append("delete_s3_keys")
                    self.assertEqual(expected_prefix, prefix)
                    deleted_keys_seen.extend(keys)
                    for k in keys:
                        (sym_dir / Path(k).name).unlink()
                    return len(keys)

                with (
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.list_part_keys", side_effect=fake_list_parts),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.write_parquet_to_s3", side_effect=fake_write),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.copy_s3_object", side_effect=fake_copy),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.delete_s3_keys", side_effect=fake_delete),
                ):
                    ok = run_for_symbol("BTCUSDT", "bkt", "prices_v3.parquet", "Binance", con=con)

                self.assertTrue(ok)
                self.assertEqual(call_order[0], "list_part_keys")
                self.assertIn(f"{prefix}part.1.parquet", deleted_keys_seen)
                self.assertNotIn(f"{prefix}part.9999999999999.parquet", deleted_keys_seen)
                self.assertFalse(part1.exists())
                self.assertTrue(concurrent_part.exists())
                self.assertTrue((sym_dir / "part.00000.parquet").exists())
        finally:
            con.close()

    def test_backfill_staging_bounds_mismatch_aborts_before_promote_and_cleans_staging(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import run_for_symbol
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        con = duckdb.connect()
        try:
            with tempfile.TemporaryDirectory() as tmpdir:
                sym_dir = Path(tmpdir)
                canonical = sym_dir / "part.00000.parquet"
                part1 = sym_dir / "part.1.parquet"
                write_parquet_v3_local(self._make_spot_df("2026-01-01T00:00:00Z", 100.0), canonical)
                write_parquet_v3_local(self._make_spot_df("2026-01-01T00:01:00Z", 101.0), part1)
                orig_canonical_bytes = canonical.read_bytes()
                prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
                deleted_batches = []
                mock_copy = MagicMock()

                shifted_df = pd.concat([
                    self._make_spot_df("2025-12-31T00:00:00Z", 100.0),
                    self._make_spot_df("2025-12-31T00:01:00Z", 101.0),
                ])

                def fake_del(_bucket, keys, expected_prefix=None):
                    deleted_batches.append((list(keys), expected_prefix))
                    for k in keys:
                        (sym_dir / Path(k).name).unlink(missing_ok=True)
                    return len(keys)

                with (
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_prefix", return_value=str(sym_dir)),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.write_parquet_to_s3", side_effect=lambda _d, p: write_parquet_v3_local(shifted_df, Path(p))),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.copy_s3_object", mock_copy),
                    patch("groai_fi_datastore_shared.Binance.cli.backfill_fix_s3.delete_s3_keys", side_effect=fake_del),
                    self.assertRaisesRegex(RuntimeError, "validation FAILED"),
                ):
                    run_for_symbol("BTCUSDT", "bkt", "prices_v3.parquet", "Binance", con=con)

                mock_copy.assert_not_called()
                self.assertEqual(canonical.read_bytes(), orig_canonical_bytes)
                self.assertTrue(part1.exists())
                self.assertEqual(len(deleted_batches), 1)
                self.assertTrue(Path(deleted_batches[0][0][0]).name.startswith(".staging.part."))
                self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
        finally:
            con.close()

    def test_merge_and_backfill_clean_up_staging_when_copy_or_post_verify_raises(self):
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.backfill_fix_s3 import (
            run_for_symbol as run_backfill,
        )
        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol as run_merge,
        )
        from groai_fi_datastore_shared.Binance.cli.parquet_v3_utils import (
            write_parquet_v3_local,
        )

        prefix = "prices_v3.parquet/exchange=Binance/symbol=BTCUSDT/"
        df1 = self._make_spot_df("2026-01-01T00:00:00Z", 100.0)
        df2 = self._make_spot_df("2026-01-01T00:01:00Z", 101.0)

        for target in ("merge", "backfill"):
            for exc_stage in ("copy", "post_count"):
                with self.subTest(target=target, exc_stage=exc_stage), tempfile.TemporaryDirectory() as tmpdir:
                    sym_dir = Path(tmpdir)
                    canonical = sym_dir / "part.00000.parquet"
                    part1 = sym_dir / "part.1.parquet"
                    write_parquet_v3_local(df1, canonical)
                    write_parquet_v3_local(df2, part1)
                    orig_canonical = canonical.read_bytes()
                    deleted_batches = []

                    def fake_del(_bucket, keys, expected_prefix=None, d=sym_dir, batches=deleted_batches):
                        batches.append((list(keys), expected_prefix))
                        for k in keys:
                            (d / Path(k).name).unlink(missing_ok=True)
                        return len(keys)

                    def fake_copy(_bucket, src_key, dst_key, d=sym_dir, stage=exc_stage):
                        if stage == "copy":
                            raise OSError("copy 503")
                        shutil.copy2(d / Path(src_key).name, d / Path(dst_key).name)

                    mod = (
                        "groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3"
                        if target == "merge"
                        else "groai_fi_datastore_shared.Binance.cli.backfill_fix_s3"
                    )
                    patches = [
                        patch(f"{mod}.get_s3_prefix", return_value=str(sym_dir)),
                        patch(f"{mod}.get_s3_glob", return_value=str(sym_dir / "part.*.parquet")),
                        patch(f"{mod}.list_part_keys", return_value=[f"{prefix}part.1.parquet"]),
                        patch(f"{mod}.write_parquet_to_s3", side_effect=lambda d, p: write_parquet_v3_local(d, Path(p))),
                        patch(f"{mod}.copy_s3_object", side_effect=fake_copy),
                        patch(f"{mod}.delete_s3_keys", side_effect=fake_del),
                    ]
                    if target == "merge":
                        patches.append(patch(f"{mod}.configure_duckdb_s3", side_effect=lambda c: c))
                        patches.append(patch(f"{mod}.count_parts_s3", return_value=2))
                        if exc_stage == "post_count":
                            patches.append(patch(f"{mod}.count_rows_s3", side_effect=[2, RuntimeError("verify 503")]))
                    else:
                        if exc_stage == "post_count":
                            patches.append(patch(f"{mod}.count_rows_s3", side_effect=[2, RuntimeError("verify 503")]))

                    con = duckdb.connect()
                    try:
                        with contextlib.ExitStack() as stack:
                            for p in patches:
                                stack.enter_context(p)
                            expected_exc = OSError if exc_stage == "copy" else RuntimeError
                            with self.assertRaises(expected_exc):
                                if target == "merge":
                                    run_merge("BTCUSDT", "bkt", "prices_v3.parquet", "Binance")
                                else:
                                    run_backfill("BTCUSDT", "bkt", "prices_v3.parquet", "Binance", con=con)
                    finally:
                        con.close()

                    self.assertEqual(len(deleted_batches), 1)
                    self.assertEqual(len(deleted_batches[0][0]), 1)
                    self.assertTrue(Path(deleted_batches[0][0][0]).name.startswith(".staging.part."))
                    self.assertEqual(list(sym_dir.glob(".staging.part.*.parquet")), [])
                    self.assertTrue(part1.exists())
                    self.assertTrue(canonical.exists())
                    if exc_stage == "copy":
                        self.assertEqual(canonical.read_bytes(), orig_canonical)


# ─────────────────────────────────────────────────────────────────────────────
# Integration tests — require live S3 + Binance API
# ─────────────────────────────────────────────────────────────────────────────

@pytest.mark.integration
class TestDownloadPriceBinanceS3(unittest.TestCase):
    """
    Integration test for download_price_binance_s3.

    Requires environment variables:
        S3_ENDPOINT_URL, S3_BUCKET_NAME, S3_ACCESS_KEY_ID, S3_SECRET_ACCESS_KEY
        BINANCE_API_KEY, BINANCE_API_SECRET

    Downloads a small slice of recent BCHUSDT data and verifies the parquet
    lands on S3, then cleans up the test prefix.

    Run with: pytest -m integration
    """

    SYMBOL     = "BCHUSDT"
    EXCHANGE   = "Binance"
    PRICE_ROOT = "prices_v3_test.parquet"   # separate root to avoid polluting real data

    @classmethod
    def setUpClass(cls):
        cls.bucket = os.environ.get("S3_BUCKET_NAME", "")
        if not cls.bucket:
            pytest.skip("S3_BUCKET_NAME not set — skipping S3 integration tests")

    def tearDown(self):
        """Clean up test prefix after each test."""
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_prefix
        prefix = f"{self.PRICE_ROOT}/exchange={self.EXCHANGE}/symbol={self.SYMBOL}/"
        with contextlib.suppress(Exception):
            delete_s3_prefix(self.bucket, prefix)  # best-effort cleanup

    def test_download_creates_part_file(self):
        """Fresh download should create at least one part file on S3."""
        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.s3_utils import count_parts_s3

        start = datetime.now(tz=timezone.utc) - timedelta(days=2)
        rows = run_for_symbol(
            symbol=self.SYMBOL,
            tframe="1m",
            bucket=self.bucket,
            price_root=self.PRICE_ROOT,
            start_date_fallback=start,
            exchange=self.EXCHANGE,
        )

        self.assertGreater(rows, 0, "Should have downloaded at least 1 row")

        part_count = count_parts_s3(self.bucket, self.PRICE_ROOT, self.EXCHANGE, self.SYMBOL)
        self.assertGreaterEqual(part_count, 1, "Should have at least 1 part file on S3")

        print(f"✓ Downloaded {rows} rows into {part_count} part file(s)")

    def test_idempotent_download_does_not_duplicate(self):
        """Running download twice should not duplicate rows."""
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.download_price_binance_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            configure_duckdb_s3,
            count_rows_s3,
            get_s3_glob,
        )

        start = datetime.now(tz=timezone.utc) - timedelta(days=2)

        run_for_symbol(
            symbol=self.SYMBOL, tframe="1m", bucket=self.bucket,
            price_root=self.PRICE_ROOT, start_date_fallback=start,
            exchange=self.EXCHANGE,
        )

        con  = configure_duckdb_s3(duckdb.connect())
        glob = get_s3_glob(self.bucket, self.PRICE_ROOT, self.EXCHANGE, self.SYMBOL)
        rows_after_first = count_rows_s3(con, glob)

        # Second call — should return 0 new rows (already up to date)
        rows2 = run_for_symbol(
            symbol=self.SYMBOL, tframe="1m", bucket=self.bucket,
            price_root=self.PRICE_ROOT, start_date_fallback=start,
            exchange=self.EXCHANGE,
        )
        self.assertEqual(rows2, 0, "Should download 0 rows if already up to date")

        rows_after_second = count_rows_s3(con, glob)
        self.assertEqual(rows_after_first, rows_after_second,
                         "Row count should not change after redundant download")

        print(f"✓ Idempotent: {rows_after_first} rows before == {rows_after_second} rows after")


@pytest.mark.integration
class TestMergeParquetS3(unittest.TestCase):
    """
    Integration test for merge_parquet_prices_s3.

    Uploads two synthetic part files to S3, runs the merge, then validates
    the result and cleans up.
    """

    SYMBOL     = "TESTUSDT"   # synthetic symbol — never touches real data
    EXCHANGE   = "Binance"
    PRICE_ROOT = "prices_v3_test.parquet"

    @classmethod
    def setUpClass(cls):
        cls.bucket = os.environ.get("S3_BUCKET_NAME", "")
        if not cls.bucket:
            pytest.skip("S3_BUCKET_NAME not set — skipping S3 integration tests")

    def _upload_synthetic_parts(self, n_parts: int = 3):
        """Upload n spec-compliant synthetic part files and return total row count."""
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            get_s3_prefix,
            write_parquet_to_s3,
        )
        total_rows = 0

        for i in range(n_parts):
            base_ts = 1_700_000_000 + i * 3600
            dates   = pd.date_range(
                start=datetime.fromtimestamp(base_ts, tz=timezone.utc),
                periods=60, freq="1min"
            )
            # Build spec-compliant DataFrame: date as index, no exchange/symbol columns
            df = pd.DataFrame({
                "yymm":   dates.strftime("%y%m"),
                "open":   100.0, "high": 101.0, "low": 99.0,
                "close":  100.5, "volume": 1000.0,
            }, index=pd.Index(dates, name="date"))

            prefix = get_s3_prefix(self.bucket, self.PRICE_ROOT, self.EXCHANGE, self.SYMBOL)
            dest   = f"{prefix}/part.{base_ts}.parquet"
            write_parquet_to_s3(df, dest)
            total_rows += len(df)
            print(f"  Uploaded part {i+1}: {len(df)} rows → {dest}")

        return total_rows

    def tearDown(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_prefix
        prefix = f"{self.PRICE_ROOT}/exchange={self.EXCHANGE}/symbol={self.SYMBOL}/"
        with contextlib.suppress(Exception):
            delete_s3_prefix(self.bucket, prefix)

    def test_merge_consolidates_parts_and_validates_row_count(self):
        """Merge should produce one part.00000.parquet and preserve every row."""
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
            run_for_symbol,
        )
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            configure_duckdb_s3,
            count_parts_s3,
            count_rows_s3,
            get_s3_glob,
        )

        expected_rows = self._upload_synthetic_parts(n_parts=3)
        print(f"Pre-merge: {expected_rows} rows in 3 parts")

        success = run_for_symbol(
            symbol=self.SYMBOL,
            bucket=self.bucket,
            price_root=self.PRICE_ROOT,
            exchange=self.EXCHANGE,
            no_delete_parts=False,
        )
        self.assertTrue(success, "Merge should succeed")

        # After merge: exactly 1 part file
        part_count = count_parts_s3(self.bucket, self.PRICE_ROOT, self.EXCHANGE, self.SYMBOL)
        self.assertEqual(part_count, 1, "Merge should leave exactly 1 part file")

        # Row count must be preserved (deduplication may reduce slightly if synthetic data overlaps)
        con  = configure_duckdb_s3(duckdb.connect())
        glob = get_s3_glob(self.bucket, self.PRICE_ROOT, self.EXCHANGE, self.SYMBOL)
        merged_rows = count_rows_s3(con, glob)
        self.assertEqual(merged_rows, expected_rows,
                         f"Merged row count {merged_rows} should equal pre-merge {expected_rows}")

        print(f"✓ Merged: {merged_rows} rows in 1 file")

    def test_merge_raises_on_validation_failure(self):
        """If row counts mismatch, merge should raise RuntimeError and leave old parts intact."""
        self._upload_synthetic_parts(n_parts=2)

        # Patch count_rows_s3 to return a wrong post-merge count, simulating corruption
        with patch("groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3.count_rows_s3",
                   side_effect=[120, 119]):   # pre=120, post=119 (mismatch)
            from groai_fi_datastore_shared.Binance.cli.merge_parquet_prices_s3 import (
                run_for_symbol,
            )
            with self.assertRaises(RuntimeError) as ctx:
                run_for_symbol(
                    symbol=self.SYMBOL,
                    bucket=self.bucket,
                    price_root=self.PRICE_ROOT,
                    exchange=self.EXCHANGE,
                )
            self.assertIn("validation FAILED", str(ctx.exception))
            print(f"✓ RuntimeError raised as expected: {ctx.exception}")


@pytest.mark.integration
class TestListSymbolsS3Integration(unittest.TestCase):
    """Integration test for binance-list-symbols-s3 against a live bucket."""

    PRICE_ROOT = "prices_v3_test.parquet"
    EXCHANGE   = "Binance"

    @classmethod
    def setUpClass(cls):
        cls.bucket = os.environ.get("S3_BUCKET_NAME", "")
        if not cls.bucket:
            pytest.skip("S3_BUCKET_NAME not set — skipping S3 integration tests")

    def test_list_after_upload_shows_symbol(self):
        """After uploading a synthetic part, the symbol should appear in the listing."""
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            configure_duckdb_s3,
            delete_s3_prefix,
            get_s3_prefix,
            list_s3_symbols,
        )

        symbol = "LISTTEST"
        try:
            con    = configure_duckdb_s3(duckdb.connect())
            prefix = get_s3_prefix(self.bucket, self.PRICE_ROOT, self.EXCHANGE, symbol)
            dates  = pd.date_range("2024-01-01", periods=10, freq="1min", tz="UTC")
            df     = pd.DataFrame({"date": dates, "close": 100.0})
            dest   = f"{prefix}/part.00000.parquet"
            con.register("df_test", df)
            con.execute(f"COPY df_test TO '{dest}' (FORMAT PARQUET, COMPRESSION SNAPPY)")

            symbols = list_s3_symbols(self.bucket, self.PRICE_ROOT, self.EXCHANGE)
            self.assertIn(symbol, symbols,
                          f"Uploaded symbol '{symbol}' should appear in list_s3_symbols result")
            print(f"✓ Found {symbol} in listing: {symbols}")
        finally:
            prefix_str = f"{self.PRICE_ROOT}/exchange={self.EXCHANGE}/symbol={symbol}/"
            with contextlib.suppress(Exception):
                delete_s3_prefix(self.bucket, prefix_str)


@pytest.mark.integration
class TestRemoveSymbolS3Integration(unittest.TestCase):
    """Integration test for binance-remove-symbol-s3 against a live bucket."""

    PRICE_ROOT = "prices_v3_test.parquet"
    EXCHANGE   = "Binance"

    @classmethod
    def setUpClass(cls):
        cls.bucket = os.environ.get("S3_BUCKET_NAME", "")
        if not cls.bucket:
            pytest.skip("S3_BUCKET_NAME not set — skipping S3 integration tests")

    def test_remove_deletes_prefix(self):
        """After removal, the symbol should not appear in listing."""
        import duckdb

        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run
        from groai_fi_datastore_shared.Binance.cli.s3_utils import (
            configure_duckdb_s3,
            delete_s3_prefix,
            get_s3_prefix,
            list_s3_symbols,
        )

        symbol = "REMOVETEST"
        try:
            con    = configure_duckdb_s3(duckdb.connect())
            prefix = get_s3_prefix(self.bucket, self.PRICE_ROOT, self.EXCHANGE, symbol)
            dates  = pd.date_range("2024-01-01", periods=10, freq="1min", tz="UTC")
            df     = pd.DataFrame({"date": dates, "close": 100.0})
            dest   = f"{prefix}/part.00000.parquet"
            con.register("df_rm", df)
            con.execute(f"COPY df_rm TO '{dest}' (FORMAT PARQUET, COMPRESSION SNAPPY)")

            # Verify it's there before removing
            symbols_before = list_s3_symbols(self.bucket, self.PRICE_ROOT, self.EXCHANGE)
            self.assertIn(symbol, symbols_before, "Symbol should be present before removal")

            with patch("sys.argv", ["binance-remove-symbol-s3",
                                    "--symbol", symbol,
                                    "--bucket", self.bucket,
                                    "--price-root", self.PRICE_ROOT,
                                    "--yes"]):
                run()

            symbols_after = list_s3_symbols(self.bucket, self.PRICE_ROOT, self.EXCHANGE)
            self.assertNotIn(symbol, symbols_after,
                             "Symbol should NOT be present after removal")
            print(f"✓ {symbol} removed from S3 listing")
        finally:
            prefix_str = f"{self.PRICE_ROOT}/exchange={self.EXCHANGE}/symbol={symbol}/"
            with contextlib.suppress(Exception):
                delete_s3_prefix(self.bucket, prefix_str)


if __name__ == "__main__":
    unittest.main(verbosity=2)
