"""Tests for multi-file dataset loading (combining multiple files into a single unified table)."""

import os
from pathlib import Path
import pytest
import polars as pl

from core.engine import ParquetEngine
from core.query import SQLQueryEngine
from main import DataStudioApp, GLOBAL_DATASETS


@pytest.fixture(autouse=True)
def clean_datasets():
    """Ensure clean dataset state for each test."""
    GLOBAL_DATASETS.clear()
    yield
    GLOBAL_DATASETS.clear()


@pytest.fixture
def parquet_partitions(tmp_path):
    """Create 3 partition parquet files with identical schemas."""
    paths = []
    for i in range(3):
        p = str(tmp_path / f"part-0000{i}.parquet")
        df = pl.DataFrame({
            "id": list(range(i * 100, (i + 1) * 100)),
            "region": ["North", "South", "East", "West"] * 25,
            "metric": [float(x * 2.5) for x in range(100)],
        })
        df.write_parquet(p)
        paths.append(p)
    return paths


@pytest.fixture
def csv_partitions(tmp_path):
    """Create 2 partition CSV files with identical schemas."""
    paths = []
    for i in range(2):
        p = str(tmp_path / f"sales_chunk_{i}.csv")
        df = pl.DataFrame({
            "order_id": list(range(i * 50, (i + 1) * 50)),
            "category": ["Electronics", "Clothing"] * 25,
            "amount": [15.0 * x for x in range(50)],
        })
        df.write_csv(p)
        paths.append(p)
    return paths


def test_parquet_engine_multi_file_metadata_and_loading(parquet_partitions):
    """Verify ParquetEngine extracts combined metadata and loads chunks across multiple files."""
    engine = ParquetEngine()
    meta = engine.extract_multi_file_metadata(parquet_partitions)

    assert meta.num_rows == 300
    assert meta.num_columns == 3
    assert meta.num_row_groups >= 3
    assert meta.file_size_bytes > 0

    # Test load_lazy across multiple files
    lf = engine.load_lazy(parquet_partitions)
    assert lf is not None
    assert lf.collect().height == 300

    # Test load_chunk
    chunk = engine.load_chunk(offset=50, limit=100, file_path=parquet_partitions)
    assert chunk.data.shape == (100, 3)
    assert chunk.total_rows == 300

    # Test load_sample
    sample = engine.load_sample(n_rows=25, file_path=parquet_partitions)
    assert len(sample) == 25


def test_sql_query_engine_multi_file_parquet_view(parquet_partitions):
    """Verify SQLQueryEngine creates a single unified DuckDB view from a list of parquet files."""
    query_engine = SQLQueryEngine()
    query_engine.register_file_view("combined_sales", parquet_partitions, total_rows=300)

    tables = query_engine.get_tables()
    assert "combined_sales" in tables

    # Row count verification
    res = query_engine.execute("SELECT count(*) as total_cnt FROM combined_sales")
    assert res["total_cnt"][0] == 300

    # Aggregations across files
    agg = query_engine.execute("SELECT region, count(*) as cnt FROM combined_sales GROUP BY region ORDER BY region")
    assert len(agg) == 4
    for cnt in agg["cnt"]:
        assert cnt == 75


def test_sql_query_engine_multi_file_csv_view(csv_partitions):
    """Verify SQLQueryEngine creates a single unified DuckDB view from a list of CSV files."""
    query_engine = SQLQueryEngine()
    query_engine.register_file_view("combined_csv", csv_partitions, total_rows=100)

    tables = query_engine.get_tables()
    assert "combined_csv" in tables

    res = query_engine.execute("SELECT count(*) as total_cnt FROM combined_csv")
    assert res["total_cnt"][0] == 100

    res_cat = query_engine.execute("SELECT category, count(*) as cnt FROM combined_csv GROUP BY category")
    assert len(res_cat) == 2
    for cnt in res_cat["cnt"]:
        assert cnt == 50


def test_datastudioapp_load_dataset_files(parquet_partitions):
    """Verify DataStudioApp.load_dataset_files merges multiple files into a single unified table."""
    app = DataStudioApp()
    app.load_dataset_files(parquet_partitions, custom_table_name="unified_partitions")

    # Verify only ONE table was created instead of multiple tables
    assert "unified_partitions" in app.datasets
    assert len(app.datasets) == 1

    d = app.datasets["unified_partitions"]
    assert d["is_multi_file"] is True
    assert d["rows"] == 300
    assert d["cols"] == 3
    assert len(d["file_paths"]) == 3
    assert "3 files" in d["file_name"]

    # Verify DuckDB query on active dataset and parquet_data alias
    q1 = app.session.query_engine.execute("SELECT count(*) as c FROM unified_partitions")
    assert q1["c"][0] == 300

    q2 = app.session.query_engine.execute("SELECT count(*) as c FROM parquet_data")
    assert q2["c"][0] == 300


def test_datastudioapp_load_dataset_files_csv(csv_partitions):
    """Verify DataStudioApp.load_dataset_files merges CSV partitions into a single unified table."""
    app = DataStudioApp()
    app.load_dataset_files(csv_partitions, custom_table_name="unified_csv_orders")

    assert "unified_csv_orders" in app.datasets
    assert len(app.datasets) == 1

    d = app.datasets["unified_csv_orders"]
    assert d["is_multi_file"] is True
    assert d["rows"] == 100
    assert d["cols"] == 3
    assert len(d["file_paths"]) == 2

    q = app.session.query_engine.execute("SELECT count(*) as c FROM unified_csv_orders")
    assert q["c"][0] == 100


def test_multi_file_mismatched_schema_union(tmp_path):
    """Verify that multi-file datasets with schema differences (e.g. DROPCODE missing in some files)

    are unified gracefully via union_by_name without schema mismatch errors.
    """
    f1 = str(tmp_path / "part_with_dropcode.parquet")
    f2 = str(tmp_path / "part_with_extra.parquet")

    # File 1 has DROPCODE
    df1 = pl.DataFrame({
        "VARIANTMATERIALCODE": ["V1", "V2"],
        "DROPCODE": ["DROP_A", "DROP_B"],
        "SEASONID": [2024, 2024],
    })
    df1.write_parquet(f1)

    # File 2 lacks DROPCODE, but has EXTRA_COL
    df2 = pl.DataFrame({
        "VARIANTMATERIALCODE": ["V3", "V4"],
        "SEASONID": [2025, 2025],
        "EXTRA_COL": ["EXTRA_X", "EXTRA_Y"],
    })
    df2.write_parquet(f2)

    files = [f1, f2]

    # 1. ParquetEngine metadata and loading
    engine = ParquetEngine()
    meta = engine.extract_multi_file_metadata(files)
    assert meta.num_rows == 4
    # All 4 unique columns unioned: VARIANTMATERIALCODE, DROPCODE, SEASONID, EXTRA_COL
    col_names = [c.name for c in meta.schema]
    assert "DROPCODE" in col_names
    assert "EXTRA_COL" in col_names
    assert meta.num_columns == 4

    lf = engine.load_lazy(files)
    res_df = lf.collect()
    assert res_df.shape == (4, 4)
    assert "DROPCODE" in res_df.columns
    assert "EXTRA_COL" in res_df.columns

    # 2. SQLQueryEngine DuckDB view with union_by_name
    query_engine = SQLQueryEngine()
    query_engine.register_file_view("schema_union_tbl", files, total_rows=4)

    # Query without schema mismatch error
    duck_res = query_engine.execute("SELECT VARIANTMATERIALCODE, DROPCODE, EXTRA_COL FROM schema_union_tbl ORDER BY VARIANTMATERIALCODE")
    assert len(duck_res) == 4
    assert duck_res["DROPCODE"][0] == "DROP_A"
    assert duck_res["DROPCODE"][2] is None
    assert duck_res["EXTRA_COL"][0] is None
    assert duck_res["EXTRA_COL"][2] == "EXTRA_X"

    # 3. DataStudioApp integration
    app = DataStudioApp()
    app.load_dataset_files(files, custom_table_name="unified_schema_mismatch")
    assert "unified_schema_mismatch" in app.datasets
    d = app.datasets["unified_schema_mismatch"]
    assert d["rows"] == 4
    assert d["cols"] == 4

    # DuckDB query via app
    app_query = app.session.query_engine.execute("SELECT count(*) as c FROM unified_schema_mismatch WHERE DROPCODE IS NOT NULL")
    assert app_query["c"][0] == 2


def test_ragged_csv_null_padding_and_ignore_errors(tmp_path):
    """Verify that CSV files with ragged/truncated rows (e.g. 2 columns instead of 6)

    are parsed gracefully with null_padding=true and ignore_errors=true without formula query errors.
    """
    csv_file = str(tmp_path / "ragged_shipments.csv")
    with open(csv_file, "w", encoding="utf-8") as f:
        f.write("shipment_id,tracking_code,dest_zip,weight,cost,status\n")
        f.write("1001,TRK001,10001,5.5,12.50,DELIVERED\n")
        # Line with missing columns: 2 columns instead of 6 (similar to: 1841,25100814KK0)
        f.write("1841,25100814KK0\n")
        f.write("1002,TRK002,90210,3.2,9.99,IN_TRANSIT\n")

    # 1. SQLQueryEngine DuckDB execution with null_padding=true & ignore_errors=true
    query_engine = SQLQueryEngine()
    query_engine.register_file_view("shipments", csv_file, total_rows=3)

    res_count = query_engine.execute("SELECT count(*) as total_rows FROM shipments")
    assert res_count["total_rows"][0] == 3

    res_row = query_engine.execute("SELECT shipment_id, tracking_code, dest_zip, status FROM shipments WHERE shipment_id = 1841")
    assert len(res_row) == 1
    assert res_row["tracking_code"][0] == "25100814KK0"
    assert res_row["dest_zip"][0] is None
    assert res_row["status"][0] is None

    # 2. ParquetEngine lazy & chunk loading
    engine = ParquetEngine()
    meta = engine.extract_metadata(csv_file)
    assert meta.num_rows == 3
    assert meta.num_columns == 6

    chunk = engine.load_chunk(offset=0, limit=10, file_path=csv_file)
    assert chunk.data.shape == (3, 6)
    assert chunk.data["tracking_code"][1] == "25100814KK0"
    assert chunk.data["dest_zip"][1] is None

    # 3. DataStudioApp integration
    app = DataStudioApp()
    app.load_dataset_file(csv_file, custom_table_name="shipments_app")
    assert "shipments_app" in app.datasets
    assert app.datasets["shipments_app"]["rows"] == 3

    q_app = app.session.query_engine.execute("SELECT count(*) as c FROM shipments_app WHERE status IS NOT NULL")
    assert q_app["c"][0] == 2
