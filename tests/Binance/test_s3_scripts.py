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
        keys = ["prefix/part.1.parquet", "prefix/part.2.parquet"]
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mk:
            mk.return_value = self._make_mock_s3()
            result = delete_s3_keys("bkt", keys)
        self.assertEqual(result, 2)

    def test_partial_failures_counted_correctly(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_keys
        keys = ["prefix/part.1.parquet", "prefix/part.2.parquet", "prefix/part.3.parquet"]
        # Simulate one key failing
        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client") as mk:
            mk.return_value = self._make_mock_s3(error_keys=["prefix/part.2.parquet"])
            result = delete_s3_keys("bkt", keys)
        self.assertEqual(result, 2)  # 3 attempted - 1 error = 2 deleted

    def test_large_batch_split_into_chunks_of_1000(self):
        from groai_fi_datastore_shared.Binance.cli.s3_utils import delete_s3_keys
        keys = [f"prefix/part.{i}.parquet" for i in range(2500)]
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

        keys = ["prices/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"]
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

    def test_abort_on_wrong_confirmation(self):
        """Without --yes and wrong confirmation answer, nothing should be deleted."""
        from groai_fi_datastore_shared.Binance.cli.remove_symbol_s3 import run

        keys = ["prices/exchange=Binance/symbol=BTCUSDT/part.00000.parquet"]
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

        mock_paginator = MagicMock()
        mock_paginator.paginate.return_value = [
            {"Contents": [{"Key": "p/a"}, {"Key": "p/b"}]},
            {"Contents": [{"Key": "p/c"}]},
        ]
        mock_s3 = MagicMock()
        mock_s3.get_paginator.return_value = mock_paginator
        mock_s3.delete_objects.return_value = {"Errors": []}

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3):
            deleted = delete_s3_prefix("bkt", "p/")

        self.assertEqual(deleted, 3)
        mock_s3.delete_objects.assert_called_once()
        sent_keys = [obj["Key"] for obj in mock_s3.delete_objects.call_args.kwargs["Delete"]["Objects"]]
        self.assertEqual(sent_keys, ["p/a", "p/b", "p/c"])

        # Empty prefix -> returns 0 and never calls delete_objects
        mock_s3_empty = MagicMock()
        mock_paginator_empty = MagicMock()
        mock_paginator_empty.paginate.return_value = [{"Contents": []}]
        mock_s3_empty.get_paginator.return_value = mock_paginator_empty

        with patch("groai_fi_datastore_shared.Binance.cli.s3_utils._boto3_client", return_value=mock_s3_empty):
            deleted_empty = delete_s3_prefix("bkt", "p/")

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

                def fake_delete(_bucket, keys):
                    for k in keys:
                        Path(k).unlink()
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

            def fake_delete(_bkt, keys):
                for k in keys:
                    Path(k).unlink()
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
