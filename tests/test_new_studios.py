"""Tests for Next-Gen Studio Features: Wrangler, Diff, PII Governance, Geo/Time-Series, & Scale Manager."""

import os
from pathlib import Path
import tempfile
import polars as pl
import pytest

from core.query import SQLQueryEngine
from core.wrangler import WranglerEngine, TransformStep, TransformAction
from core.diff import DatasetDiffer
from core.governance import PIIGovernanceEngine, PIIType, MaskMethod
from core.geo_timeseries import GeoTimeSeriesStudio
from services.flight_server import ScaleRAMManager, FlightServiceManager


@pytest.fixture
def sample_engine():
    """Provides SQLQueryEngine with sample tables for testing."""
    engine = SQLQueryEngine()
    
    df1 = pl.DataFrame({
        "customer_id": [101, 102, 103, 104, 105],
        "name": [" Alice ", "Bob", " Charlie", "David ", "Eve"],
        "email": ["alice@work.com", "bob@gmail.com", "charlie@test.org", "david@domain.co", "eve@corp.net"],
        "phone": ["+1-555-123-4567", "555-987-6543", "(555) 234-5678", "555-345-6789", "555-456-7890"],
        "score": [85.5, 92.0, None, 78.0, 95.0],
        "category": ["A", "B", "A", "C", "B"],
        "created_date": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04", "2026-01-05"],
        "lat": [40.7128, 34.0522, 41.8781, 29.7604, 33.4484],
        "lon": [-74.0060, -118.2437, -87.6298, -95.3698, -112.0740],
    })
    
    df2 = pl.DataFrame({
        "customer_id": [101, 102, 103, 106],
        "name": ["Alice", "Bob Updated", "Charlie", "Frank"],
        "email": ["alice@work.com", "bob_new@gmail.com", "charlie@test.org", "frank@corp.com"],
        "phone": ["+1-555-123-4567", "555-000-0000", "(555) 234-5678", "555-777-8888"],
        "score": [85.5, 99.0, 80.0, 88.0],
        "category": ["A", "B", "A", "D"],
        "created_date": ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-06"],
        "lat": [40.7128, 34.0522, 41.8781, 37.7749],
        "lon": [-74.0060, -118.2437, -87.6298, -122.4194],
    })

    engine.register_table("customers_v1", df1)
    engine.register_table("customers_v2", df2)
    return engine, df1, df2


# ==============================================================================
# 1. WRANGLER STUDIO TESTS
# ==============================================================================
def test_wrangler_steps_execution(sample_engine):
    _, df1, _ = sample_engine
    wrangler = WranglerEngine()

    steps = [
        # Trim strings
        TransformStep(id="1", action=TransformAction.TRIM_STRINGS, params={"cols": ["name"]}),
        # Fill nulls
        TransformStep(id="2", action=TransformAction.FILL_NULL, params={"col": "score", "strategy": "zero"}),
        # Rename column
        TransformStep(id="3", action=TransformAction.RENAME, params={"old_col": "category", "new_col": "segment"}),
        # Calculated column via Polars formula
        TransformStep(id="4", action=TransformAction.CALCULATED_COL, params={"new_col": "double_score", "expr": "col('score') * 2"}),
        # Filter
        TransformStep(id="5", action=TransformAction.FILTER, params={"col": "score", "op": ">", "value": 80}),
    ]

    res_df, err = wrangler.apply_pipeline(df1, steps)
    assert err is None
    assert "segment" in res_df.columns
    assert "double_score" in res_df.columns
    assert res_df["name"][0] == "Alice"
    assert res_df["score"].null_count() == 0
    assert all(res_df["score"] > 80)


def test_wrangler_code_generation(sample_engine):
    _, df1, _ = sample_engine
    wrangler = WranglerEngine()

    steps = [
        TransformStep(id="1", action=TransformAction.RENAME, params={"old_col": "name", "new_col": "full_name"}),
        TransformStep(id="2", action=TransformAction.CAST, params={"col": "customer_id", "dtype": "String"}),
        TransformStep(id="3", action=TransformAction.CALCULATED_COL, params={"new_col": "bonus", "expr": "col('score') + 10"}),
    ]

    polars_code = wrangler.generate_polars_code("customers", steps)
    assert "import polars as pl" in polars_code
    assert "df.rename" in polars_code
    assert "df.with_columns" in polars_code

    sql_code = wrangler.generate_sql_code("customers", steps)
    assert "WITH" in sql_code
    assert "step_1 AS (" in sql_code

    dbt_code = wrangler.generate_dbt_model("customers", steps)
    assert "{{ ref('customers') }}" in dbt_code


# ==============================================================================
# 2. DATASET DIFF & COMPARISON TESTS
# ==============================================================================
def test_dataset_differ_report(sample_engine):
    engine, _, _ = sample_engine
    differ = DatasetDiffer(engine)

    report = differ.diff_tables("customers_v1", "customers_v2", key_column="customer_id")

    assert report.rows_a == 5
    assert report.rows_b == 4
    assert report.row_delta == -1
    assert report.key_column == "customer_id"

    # In v2: key 106 is added, keys 104 and 105 are deleted
    assert report.added_keys_count == 1
    assert report.deleted_keys_count == 2
    # In both: key 102 was modified (score changed 92->99, email changed, etc.)
    assert report.modified_rows_count >= 1
    assert len(report.sample_changes) > 0
    assert "SELECT" in report.drilldown_sql_added
    assert "SELECT" in report.drilldown_sql_deleted
    assert "SELECT" in report.drilldown_sql_modified


# ==============================================================================
# 3. PII GOVERNANCE & PRIVACY MASKING TESTS
# ==============================================================================
def test_pii_detection_and_masking(sample_engine):
    engine, df1, _ = sample_engine
    gov = PIIGovernanceEngine(engine)

    report = gov.scan_table("customers_v1")
    assert report.total_rows == 5
    assert report.pii_columns_count >= 2  # email and phone

    detected_types = {f.column: f.detected_type for f in report.findings}
    assert detected_types["email"] == PIIType.EMAIL
    assert detected_types["phone"] == PIIType.PHONE

    # Apply masking
    mask_rules = {
        "email": MaskMethod.REDACT_ASTERISK,
        "phone": MaskMethod.PARTIAL_LAST_4,
        "customer_id": MaskMethod.HASH_SHA256,
    }
    masked_df = gov.mask_dataframe(df1, mask_rules)

    # Check masked values
    assert "@" in masked_df["email"][0]
    assert masked_df["email"][0].startswith("a***@")
    assert masked_df["phone"][0].endswith("4567")
    assert len(masked_df["customer_id"][0]) == 16  # SHA-256 slice hex


# ==============================================================================
# 4. GEOSPATIAL & TIME-SERIES TESTS
# ==============================================================================
def test_geo_spatial_detection(sample_engine):
    _, df1, _ = sample_engine
    spatial = GeoTimeSeriesStudio.detect_spatial_columns(df1)
    assert spatial.is_spatial is True
    assert spatial.lat_col == "lat"
    assert spatial.lon_col == "lon"

    fig = GeoTimeSeriesStudio.create_geo_map(df1, lat_col="lat", lon_col="lon", color_col="score")
    assert fig is not None


def test_time_series_resample_and_decompose():
    dates = [f"2026-01-{i:02d}" for i in range(1, 21)]
    values = [10.0 + (i % 3) * 5.0 for i in range(1, 21)]
    # Add an anomaly
    values[10] = 150.0

    df_ts = pl.DataFrame({
        "timestamp": dates,
        "revenue": values,
    })

    fig, res_df, anomalies = GeoTimeSeriesStudio.resample_and_decompose(
        df_ts,
        time_col="timestamp",
        metric_col="revenue",
        rollup_interval="1d",
        rolling_window=3,
        anomaly_threshold=2.0,
    )
    assert fig is not None
    assert "moving_avg" in res_df.columns
    assert "is_anomaly" in res_df.columns
    assert anomalies >= 1


# ==============================================================================
# 5. SCALE RAM MANAGER & FLIGHT SERVER TESTS
# ==============================================================================
def test_scale_ram_manager(sample_engine):
    engine, _, _ = sample_engine
    mgr = ScaleRAMManager(engine)

    stats = mgr.get_memory_stats()
    assert "threads" in stats

    res = mgr.configure_memory(max_memory_gb=2.0, threads=4)
    assert "max_memory" in res or "max_memory_error" in res


def test_flight_service_manager_snippet(sample_engine):
    engine, _, _ = sample_engine
    flight_mgr = FlightServiceManager(engine)
    snippet = flight_mgr.get_client_snippet(flight_mgr.get_endpoint(), "customers_v1")
    assert "pyarrow.flight" in snippet
    assert "customers_v1" in snippet


# ==============================================================================
# 6. APP UI INTEGRATION TESTS FOR NEXT-GEN STUDIOS
# ==============================================================================
def test_datastudio_new_studios_ui_flow(tmp_path):
    from main import DataStudioApp

    # Write a test parquet file
    test_parquet = tmp_path / "test_budget.parquet"
    df = pl.DataFrame({
        "Department": ["Engineering", "Marketing", "Sales", "Finance", "HR"],
        "Quarter": ["Q1", "Q1", "Q1", "Q1", "Q1"],
        "Budget_USD": [150000.0, 80000.0, 120000.0, 60000.0, 45000.0],
        "Actual_USD": [142000.0, 85000.0, 118000.0, 59000.0, 41000.0],
        "Headcount": [25, 12, 18, 8, 6],
    })
    df.write_parquet(test_parquet)

    app = DataStudioApp()
    app.start()

    # Load test parquet
    app.load_dataset_file(str(test_parquet))
    tbl = next(k for k in app.datasets.keys() if "budget" in k)
    app.set_active_dataset(tbl)

    # 1. Wrangler Studio Flow
    app.navigate_to("wrangler")
    assert "wrangler" in app.pages
    assert app.lbl_wrangler_table is not None
    assert app.lbl_wrangler_table.text == tbl

    # Add a step
    app.cmb_wrangler_action.value = "Calculated Column (Polars Formula)"
    app._on_wrangler_action_change()
    app.wrangler_param_new.value = "tax_amt"
    app.wrangler_param_expr.value = "col('Budget_USD') * 0.1"
    app._add_wrangler_step()
    assert len(app.wrangler_steps) == 1

    app._execute_wrangler_pipeline()
    assert app._last_wrangled_df is not None
    assert "tax_amt" in app._last_wrangled_df.columns
    assert "import polars as pl" in app.txt_wrangler_polars.content
    assert "SELECT" in app.txt_wrangler_sql.content
    assert "{{ ref(" in app.txt_wrangler_dbt.content

    # 2. Diff Studio Flow
    app.navigate_to("diff")
    assert "diff" in app.pages
    assert app.cmb_diff_table_a is not None
    assert tbl in app.cmb_diff_table_a.options

    # 3. PII Studio Flow
    app.navigate_to("pii")
    assert "pii" in app.pages
    assert app.cmb_pii_table is not None
    app._execute_pii_scan()
    assert app._last_pii_report is not None

    # 4. Geo & Time-Series Flow
    app.navigate_to("geotime")
    assert "geotime" in app.pages
    assert app.cmb_geo_lat is not None
    assert app.cmb_ts_time is not None

    # 5. Telemetry & Scale Flow
    app.navigate_to("telemetry")
    assert "telemetry" in app.pages
    assert app.cmb_ram_limit is not None
    app.cmb_ram_limit.value = "2 GB"
    app._apply_ram_settings()

