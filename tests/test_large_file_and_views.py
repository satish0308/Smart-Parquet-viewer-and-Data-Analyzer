"""Tests for large file handling, ParquetEngine path persistence, DuckDB file views, and Windows path normalization."""

import os
from pathlib import Path
import pytest
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

from core.engine import ParquetEngine
from core.query import SQLQueryEngine
from main import DataStudioApp, normalize_file_path


@pytest.fixture
def temp_parquet_file(tmp_path):
    """Create a temporary parquet file with multiple columns and rows."""
    p = str(tmp_path / "test_data.parquet")
    df = pl.DataFrame({
        "id": list(range(500)),
        "category": [f"cat_{i % 5}" for i in range(500)],
        "score": [float(i * 1.5) for i in range(500)],
    })
    df.write_parquet(p)
    return p


@pytest.fixture
def temp_csv_file(tmp_path):
    """Create a temporary csv file."""
    p = str(tmp_path / "test_data.csv")
    df = pl.DataFrame({
        "user_id": list(range(200)),
        "region": ["East", "West", "North", "South"] * 50,
        "amount": [10.5 * i for i in range(200)],
    })
    df.write_csv(p)
    return p


def test_parquet_engine_path_persistence(temp_parquet_file):
    """Verify that ParquetEngine persists file_path so load_chunk works without re-passing file_path."""
    engine = ParquetEngine()
    meta = engine.extract_metadata(temp_parquet_file)
    assert meta.num_rows == 500
    assert meta.num_columns == 3
    assert engine.file_path == str(Path(temp_parquet_file).resolve())

    # load_lazy without args should use persisted file_path
    lf = engine.load_lazy()
    assert lf is not None

    # load_chunk without args should use persisted file_path
    chunk = engine.load_chunk(offset=0, limit=50)
    assert chunk.data.shape == (50, 3)
    assert chunk.total_rows == 500

    # load_sample without args should work
    sample = engine.load_sample(n_rows=20)
    assert len(sample) == 20


def test_sql_query_engine_file_views(temp_parquet_file, temp_csv_file):
    """Verify that register_file_view creates native views and get_table_info returns correct metadata."""
    query_engine = SQLQueryEngine()

    # 1. Register parquet view
    query_engine.register_file_view("tbl_parquet", temp_parquet_file, total_rows=500)
    tables = query_engine.get_tables()
    assert "tbl_parquet" in tables

    info = query_engine.get_table_info("tbl_parquet")
    assert info["rows"] == 500
    assert info["columns"] == 3

    # Run SQL on parquet view
    res = query_engine.execute("SELECT count(*) as cnt FROM tbl_parquet")
    assert res["cnt"][0] == 500

    filtered = query_engine.execute("SELECT category, avg(score) as avg_score FROM tbl_parquet GROUP BY category ORDER BY category")
    assert len(filtered) == 5

    # 2. Register csv view
    query_engine.register_file_view("tbl_csv", temp_csv_file, total_rows=200)
    csv_info = query_engine.get_table_info("tbl_csv")
    assert csv_info["rows"] == 200

    csv_res = query_engine.execute("SELECT count(*) as cnt FROM tbl_csv")
    assert csv_res["cnt"][0] == 200

    # 3. Join parquet and csv
    join_res = query_engine.execute(
        "SELECT p.id, p.category, c.region FROM tbl_parquet p JOIN tbl_csv c ON p.id = c.user_id LIMIT 10"
    )
    assert len(join_res) == 10

    # 4. Unregister
    query_engine.unregister_table("tbl_parquet")
    assert "tbl_parquet" not in query_engine.get_tables()


def test_normalize_file_path():
    """Verify that Windows drive paths are cleanly converted to WSL /mnt/ format."""
    win1 = r"C:\Users\satish\Desktop\test.parquet"
    assert normalize_file_path(win1) == "/mnt/c/Users/satish/Desktop/test.parquet"

    win2 = "D:/datasets/sales.csv"
    assert normalize_file_path(win2) == "/mnt/d/datasets/sales.csv"

    win_quoted = r'"C:\Data\fact.snappy.parquet"'
    assert normalize_file_path(win_quoted) == "/mnt/c/Data/fact.snappy.parquet"

    linux_path = "/home/user/data.parquet"
    assert normalize_file_path(linux_path) == "/home/user/data.parquet"


def test_datastudioapp_large_file_flow(temp_parquet_file):
    """Verify that DataStudioApp correctly loads datasets, sets sizes, and registers DuckDB views."""
    app = DataStudioApp()
    app.load_dataset_file(temp_parquet_file, custom_table_name="my_custom_table")

    assert "my_custom_table" in app.datasets
    d = app.datasets["my_custom_table"]
    assert d["display_name"] == "my_custom_table"
    assert d["rows"] == 500
    assert d["cols"] == 3
    assert "B" in d["size_str"] or "KB" in d["size_str"]

    # Verify query execution through app session
    res = app.session.query_engine.execute("SELECT count(*) as c FROM my_custom_table")
    assert res["c"][0] == 500


def test_real_11gb_desktop_file_if_available():
    """Verify that the user's specific 11.27 GB desktop file loads cleanly if present."""
    large_path = "/mnt/c/Users/satish.hiremath/Desktop/part-00000-210b975a-5f31-4f24-a54e-c9d164e4f6be-c000.snappy.parquet"
    if not os.path.exists(large_path):
        pytest.skip("Desktop large file not present on this machine")

    app = DataStudioApp()
    app.load_dataset_file(large_path, custom_table_name="huge_dataset")

    d = app.datasets["huge_dataset"]
    assert d["rows"] == 465203298
    assert d["cols"] == 23
    assert d["groups"] == 84
    assert d["size_str"] == "10.50 GB"
    assert d["df"].shape == (1000, 23)

    # Fast query on 465M rows
    res = app.session.query_engine.execute("SELECT count(*) as total FROM huge_dataset")
    assert res["total"][0] == 465203298

    # Verify column statistics rollup
    meta = d["metadata"]
    stock_col = next(c for c in meta.schema if c.name == "dat_stock_date")
    assert stock_col.min_val is not None
    assert stock_col.max_val is not None
    assert stock_col.null_count == 0

    # Verify fast sampled data quality audit on 465M rows without freezing
    from core.quality import DataQualityAuditor
    auditor = DataQualityAuditor(app.session.query_engine)
    report = auditor.audit_table("huge_dataset")
    assert report.is_sampled is True
    assert report.total_rows == 465203298
    assert report.audit_duration_ms < 60000  # Must finish in reasonable time on WSL 9P virtual mount
    assert report.overall_score > 0
