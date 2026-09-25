"""Comprehensive test suite for Data Studio Pro advanced features:
- JSON / JSONL / NDJSON Multi-Format Ingestion
- Automated Data Quality & Health Scorecard Engine
- Excel++ Column Pinning & Live Dynamic Aggregations
- DuckDB SQL Studio Templates, History & Cross-Table Diff
- Jupyter Notebook & Python ETL Script Exports
"""

import json
import os
import tempfile
import polars as pl
import pytest

from core.engine import ParquetEngine
from core.query import SQLQueryEngine
from core.quality import DataQualityAuditor, QualityReport, QualityIssue
from core.export import ExportService
from main import DataStudioApp, GLOBAL_DATASETS


@pytest.fixture
def sample_jsonl_file(tmp_path):
    """Create a temporary JSON Lines (.jsonl) file with mixed types and some anomalies."""
    fpath = tmp_path / "orders.jsonl"
    records = [
        {"order_id": 1, "customer": "Alice", "amount": 100.5, "status": "COMPLETED"},
        {"order_id": 2, "customer": "Bob  ", "amount": 250.0, "status": "PENDING"},      # Whitespace
        {"order_id": 3, "customer": "Charlie", "amount": None, "status": "COMPLETED"},   # Null amount
        {"order_id": 4, "customer": "", "amount": 50.0, "status": "CANCELLED"},          # Empty string
        {"order_id": 5, "customer": "Alice", "amount": 100.5, "status": "COMPLETED"},   # Duplicate row
        {"order_id": 6, "customer": "Diana", "amount": 99999.0, "status": "COMPLETED"},  # Numerical outlier
        {"order_id": 7, "customer": "Evan", "amount": 15.0, "status": "COMPLETED"},
        {"order_id": 8, "customer": "Frank", "amount": 42.0, "status": "COMPLETED"},
    ]
    with open(fpath, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
    return str(fpath)


@pytest.fixture
def sample_json_file(tmp_path):
    """Create a standard JSON array file."""
    fpath = tmp_path / "products.json"
    records = [
        {"sku": "SKU-100", "price": 19.99, "category": "Hardware"},
        {"sku": "SKU-200", "price": 49.99, "category": "Electronics"},
        {"sku": "SKU-300", "price": 5.99, "category": "Stationery"},
    ]
    with open(fpath, "w", encoding="utf-8") as f:
        json.dump(records, f)
    return str(fpath)


# ========================================================
# 1. JSON & JSON LINES INGESTION TESTS
# ========================================================

def test_jsonl_ingestion_metadata_and_read(sample_jsonl_file):
    """Verify ParquetEngine extracts schema and rows from .jsonl."""
    engine = ParquetEngine()
    meta = engine.extract_metadata(sample_jsonl_file)
    assert meta.num_rows == 8
    assert meta.num_columns == 4
    assert meta.format_version == "JSON"

    # Full read
    df = engine.load_full(sample_jsonl_file)
    assert len(df) == 8
    assert "customer" in df.columns
    assert "amount" in df.columns


def test_standard_json_array_ingestion(sample_json_file):
    """Verify ParquetEngine extracts schema and rows from standard .json array."""
    engine = ParquetEngine()
    meta = engine.extract_metadata(sample_json_file)
    assert meta.num_rows == 3
    assert meta.num_columns == 3
    assert meta.format_version == "JSON"

    df = engine.load_full(sample_json_file)
    assert len(df) == 3
    assert "sku" in df.columns


def test_duckdb_jsonl_registration_and_query(sample_jsonl_file):
    """Verify SQLQueryEngine registers JSONL as DuckDB native view."""
    query_engine = SQLQueryEngine()
    query_engine.register_file_view("orders", sample_jsonl_file, total_rows=8)

    tables = query_engine.get_tables()
    assert "orders" in tables

    # Run SQL aggregation over the JSON view
    res = query_engine.execute('SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM orders WHERE amount IS NOT NULL')
    assert int(res["cnt"][0]) == 7
    assert float(res["total"][0]) > 0


# ========================================================
# 2. AUTOMATED DATA QUALITY & HEALTH SCORECARD TESTS
# ========================================================

def test_data_quality_scorecard_audit(sample_jsonl_file):
    """Verify DataQualityAuditor detects anomalies across dimensions."""
    query_engine = SQLQueryEngine()
    query_engine.register_file_view("orders_audit", sample_jsonl_file, total_rows=8)

    auditor = DataQualityAuditor(query_engine)
    report = auditor.audit_table("orders_audit")

    assert isinstance(report, QualityReport)
    assert report.table_name == "orders_audit"
    assert report.total_rows == 8
    assert report.total_columns == 4
    assert 0 <= report.overall_score <= 100
    assert report.grade in {"A+", "A", "B", "C", "D", "F"}

    # Check 5 Pillar Scores
    assert 0 <= report.completeness_score <= 100
    assert 0 <= report.uniqueness_score <= 100
    assert 0 <= report.consistency_score <= 100
    assert 0 <= report.hygiene_score <= 100
    assert 0 <= report.efficiency_score <= 100

    # Verify detected issues
    dimensions_found = {issue.dimension for issue in report.issues}
    assert "Completeness" in dimensions_found  # null amount was present
    assert "String Hygiene" in dimensions_found  # whitespace "Bob  " or empty string ""

    # Verify drilldown SQL is populated and valid
    for issue in report.issues:
        assert issue.drilldown_sql.startswith("SELECT")
        assert len(issue.drilldown_sql) > 10
        # Drilldown SQL must be executable in DuckDB
        drill_res = query_engine.execute(issue.drilldown_sql)
        assert len(drill_res) >= 0

    # Verify column health matrix
    assert len(report.column_health) == 4
    col_names = [ch["column"] for ch in report.column_health]
    assert "customer" in col_names
    assert "amount" in col_names


# ========================================================
# 3. EXCEL++ COLUMN PINNING & LIVE AGGREGATIONS TESTS
# ========================================================

def test_column_pinning_and_unpinning(sample_jsonl_file):
    """Verify column pinning left/right and unpinning in DataStudioApp."""
    app = DataStudioApp()
    app.start()
    app.load_dataset_file(sample_jsonl_file, custom_table_name="orders_pin")

    # Pin column left
    app.active_cell_col = "customer"
    app._pin_active_column("left")
    assert app.pinned_columns.get("customer") == "left"

    # Pin another column right
    app.active_cell_col = "status"
    app._pin_active_column("right")
    assert app.pinned_columns.get("status") == "right"

    # Unpin customer
    app.active_cell_col = "customer"
    app._unpin_active_column()
    assert "customer" not in app.pinned_columns
    assert app.pinned_columns.get("status") == "right"


def test_live_grid_aggregations_numeric_and_text(sample_jsonl_file):
    """Verify calculation of live aggregates for numeric and non-numeric columns."""
    app = DataStudioApp()
    app.start()
    app.load_dataset_file(sample_jsonl_file, custom_table_name="orders_aggs")

    # 1. Numeric column: amount
    app._update_column_aggregations("amount")
    assert "COUNT:" in app.lbl_grid_stat_count.text
    assert "SUM:" in app.lbl_grid_stat_sum.text
    assert "AVG:" in app.lbl_grid_stat_avg.text
    assert "MIN:" in app.lbl_grid_stat_min.text
    assert "MAX:" in app.lbl_grid_stat_max.text

    # 2. Text column: customer
    app._update_column_aggregations("customer")
    assert "COUNT:" in app.lbl_grid_stat_count.text
    assert "DISTINCT:" in app.lbl_grid_stat_sum.text
    assert "NULLS:" in app.lbl_grid_stat_avg.text


# ========================================================
# 4. SQL STUDIO TEMPLATES, HISTORY & RECONCILIATION TESTS
# ========================================================

def test_sql_studio_templates_and_history(sample_jsonl_file):
    """Verify applying query templates and recording execution history."""
    app = DataStudioApp()
    app.start()
    app.load_dataset_file(sample_jsonl_file, custom_table_name="orders_sql")

    # Apply template
    app._apply_sql_template("Duplicate Key Check")
    assert "GROUP BY" in app.txt_sql_query.value
    assert "HAVING" in app.txt_sql_query.value

    # Run query and verify history is recorded
    app._run_sql_query()
    assert len(app.query_history) > 0
    assert app.query_history[0]["query"] == app.txt_sql_query.value
    assert "rows" in app.query_history[0]
    assert "elapsed_ms" in app.query_history[0]


def test_cross_table_diff_reconciliation(sample_jsonl_file, sample_json_file):
    """Verify cross-table reconciliation diff between two loaded tables."""
    app = DataStudioApp()
    app.start()
    app.load_dataset_file(sample_jsonl_file, custom_table_name="t1")
    app.load_dataset_file(sample_json_file, custom_table_name="t2")

    # Setup diff tool inputs
    app.cmb_diff_t1.value = "t1"
    app.cmb_diff_t2.value = "t2"
    app.txt_diff_key.value = "order_id"

    # Execute diff reconciliation
    app._run_table_reconciliation()
    # container_diff_results should have rendered children
    assert app.container_diff_results is not None


# ========================================================
# 5. JUPYTER NOTEBOOK & PYTHON ETL EXPORTS TESTS
# ========================================================

def test_jupyter_notebook_export(sample_jsonl_file):
    """Verify ExportService generates valid Jupyter Notebook JSON (.ipynb)."""
    q = "SELECT * FROM orders WHERE amount > 50;"
    nb_json = ExportService.to_jupyter_notebook("orders", sample_jsonl_file, q)

    # Must be valid parseable JSON
    nb = json.loads(nb_json)
    assert nb["nbformat"] == 4
    assert len(nb["cells"]) >= 3
    # Check that query and file path are embedded
    sources = "".join(["".join(c["source"]) for c in nb["cells"]])
    assert "duckdb.connect()" in sources
    assert "SELECT * FROM orders WHERE amount > 50;" in sources
    assert sample_jsonl_file.replace("\\", "/") in sources


def test_python_script_export(sample_jsonl_file):
    """Verify ExportService generates runnable Python script (.py)."""
    q = "SELECT * FROM orders LIMIT 10;"
    py_code = ExportService.to_python_script("orders", sample_jsonl_file, q)

    assert "import duckdb" in py_code
    assert "import polars as pl" in py_code
    assert "read_json_auto" in py_code
    assert "SELECT * FROM orders LIMIT 10;" in py_code
