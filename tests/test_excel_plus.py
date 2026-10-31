"""
Comprehensive Test Suite for Excel++ High-Performance Data Studio Features:
- Multi-format ingestion (Parquet, CSV, Excel)
- Workbook Sheet Tabs
- Interactive SQL Formula Bar (fx)
- Bidirectional Column Projection & Drawer Sync
- High-Performance Virtualized AG Grid with Floating Filters
- Clipboard Copy Operations (Cell, Row TSV, Row JSON, Headers, SQL)
- Standalone Pop-Out Window Route (/sheet/{table_name})
"""

import os
import json
import shutil
import pytest
import polars as pl
from pathlib import Path
from main import DataStudioApp, GLOBAL_DATASETS, sheet_view
from core.engine import ParquetEngine


@pytest.fixture(scope="session", autouse=True)
def setup_test_sample_data():
    """Create synthetic mock test datasets for test suite and clean up automatically."""
    sample_dir = Path("sample_data")
    sample_dir.mkdir(parents=True, exist_ok=True)

    # 1. Mock budget.xlsx using openpyxl
    import openpyxl
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Department", "Quarter", "Budget_USD", "Actual_USD", "Headcount"])
    ws.append(["Engineering", "Q1", 150000, 142000, 25])
    ws.append(["Marketing", "Q1", 80000, 85000, 12])
    ws.append(["Sales", "Q1", 120000, 118000, 18])
    ws.append(["Finance", "Q1", 60000, 59000, 8])
    ws.append(["HR", "Q1", 45000, 41000, 6])
    wb.save(sample_dir / "budget.xlsx")

    # 2. Mock inventory.parquet
    df_inv = pl.DataFrame({
        "VARIANTMATERIALCODE": ["26202120CP0011780", "26200528TJ00148", "26302442MC00140"],
        "STORE_ID": ["STORE_023", "STORE_022", "STORE_016"],
        "STOCK_ON_HAND": [109, 379, 322],
        "REORDER_POINT": [47, 45, 92],
        "UNIT_COST": [124.54, 57.55, 115.64],
        "IS_ACTIVE": [True, True, True],
    })
    df_inv.write_parquet(sample_dir / "inventory.parquet")

    # 3. Mock daily_sales.csv
    df_sales = pl.DataFrame({
        "VARIANTMATERIALCODE": ["26201305CP0041080", "26302320MT001450", "26200182KK001350"],
        "SALE_DATE": ["2026-03-02", "2026-03-03", "2026-03-02"],
        "STORE_ID": ["STORE_015", "STORE_007", "STORE_024"],
        "QUANTITY_SOLD": [13, 9, 14],
        "UNIT_PRICE": [81.79, 171.28, 18.22],
        "DISCOUNT_PCT": [0.0, 0.2, 0.0],
        "NET_REVENUE": [1063.27, 1233.22, 255.08],
    })
    df_sales.write_csv(sample_dir / "daily_sales.csv")

    # 4. Mock stores.parquet
    df_stores = pl.DataFrame({
        "STORE_ID": ["STORE_001", "STORE_002", "STORE_003"],
        "STORE_NAME": ["Retail Flagship 1", "Retail Flagship 2", "Retail Flagship 3"],
        "REGION": ["South", "Central", "West"],
        "CITY": ["Chicago", "Chicago", "Chicago"],
        "SQUARE_FEET": [11571, 39543, 12136],
    })
    df_stores.write_parquet(sample_dir / "stores.parquet")

    yield

    # Clean up mock files after tests complete to avoid keeping any data files on disk
    if sample_dir.exists():
        shutil.rmtree(sample_dir, ignore_errors=True)


def test_excel_ingestion_and_metadata():
    """Verify that ParquetEngine reads .xlsx and .xls accurately."""
    xlsx_path = "sample_data/budget.xlsx"
    assert os.path.exists(xlsx_path), "sample_data/budget.xlsx must exist"


    engine = ParquetEngine()
    meta = engine.extract_metadata(xlsx_path)
    assert meta.num_rows == 5
    assert meta.num_columns == 5
    assert "Department" in [c.name for c in meta.schema]

    df = engine.load_full(xlsx_path)
    assert len(df) == 5
    assert "Budget_USD" in df.columns


def test_data_studio_multi_format_loading_and_tabs():
    """Test DataStudioApp loading Parquet, CSV, and Excel without duplication."""
    app = DataStudioApp()
    app.start()

    # Clear previous datasets
    app._clear_all_datasets()
    assert len(app.datasets) == 0

    # 1. Load Parquet
    app.load_dataset_file("sample_data/inventory.parquet")
    assert len(app.datasets) == 1
    assert app.active_table in app.datasets
    assert app.datasets[app.active_table]['format'] == 'Parquet'

    # 2. Load CSV
    app.load_dataset_file("sample_data/daily_sales.csv")
    assert len(app.datasets) == 2

    # 3. Load Excel
    app.load_dataset_file("sample_data/budget.xlsx")
    assert len(app.datasets) == 3

    # Verify formats
    formats = {d['format'] for d in app.datasets.values()}
    assert formats == {'Parquet', 'CSV', 'Excel'}

    # 4. Deduplication: Load Excel again
    app.load_dataset_file("sample_data/budget.xlsx")
    assert len(app.datasets) == 3, "Re-loading budget.xlsx must not duplicate dataset!"


def test_formula_bar_and_bidirectional_column_sync():
    """Test top formula bar query execution and bidirectional sync with right drawer."""
    app = DataStudioApp()
    app.start()

    # Load budget.xlsx
    app.load_dataset_file("sample_data/budget.xlsx")
    tbl = None
    for k, d in app.datasets.items():
        if d['format'] == 'Excel':
            tbl = k
            break
    assert tbl is not None
    app.set_active_dataset(tbl)

    # Check initial formula
    assert app.txt_formula_bar.value == f"SELECT * FROM {tbl} LIMIT 1000;"
    assert len(app.selected_columns) == 5

    # 1. Test running formula query
    app._run_formula_query()
    assert app.grid_explorer is not None
    assert len(app.grid_explorer.options['rowData']) == 5
    assert len(app.grid_explorer.options['columnDefs']) == 5

    # 2. Project a subset of columns from right drawer
    app._select_numeric_columns()
    assert len(app.selected_columns) == 3  # Budget_USD, Actual_USD, Headcount
    app._apply_columns_to_formula()

    # Verify formula updated
    assert "Department" not in app.txt_formula_bar.value
    assert "Budget_USD" in app.txt_formula_bar.value
    assert len(app.grid_explorer.options['columnDefs']) == 3

    # 3. Test typing custom SQL into formula bar
    app.txt_formula_bar.value = f'SELECT "Department", "Actual_USD" FROM {tbl} WHERE "Actual_USD" > 80000;'
    app._run_formula_query()
    assert len(app.grid_explorer.options['columnDefs']) == 2
    assert len(app.grid_explorer.options['rowData']) == 3
    # Verify drawer synchronized to the 2 columns in the query result
    assert app.selected_columns == {"Department", "Actual_USD"}


def test_aggrid_floating_filters_and_options():
    """Verify AG Grid options, floating filters, and text selection."""
    app = DataStudioApp()
    app.start()

    app.load_dataset_file("sample_data/budget.xlsx")
    tbl = next(k for k, d in app.datasets.items() if d['format'] == 'Excel')
    app.set_active_dataset(tbl)
    app._render_grid_contents()

    options = app.grid_explorer.options
    assert options['defaultColDef']['floatingFilter'] is True
    assert options['defaultColDef']['sortable'] is True
    assert options['defaultColDef']['resizable'] is True
    assert options['enableCellTextSelection'] is True

    # Check columnDefs filters
    col_defs = options['columnDefs']
    dept_col = next(c for c in col_defs if c['field'] == 'Department')
    assert dept_col['filter'] == 'agTextColumnFilter'
    assert dept_col['floatingFilter'] is True

    budget_col = next(c for c in col_defs if c['field'] == 'Budget_USD')
    assert budget_col['filter'] == 'agNumberColumnFilter'
    assert budget_col['floatingFilter'] is True


def test_clipboard_copy_operations():
    """Verify cell and row clipboard formatting."""
    app = DataStudioApp()
    app.start()

    app.load_dataset_file("sample_data/budget.xlsx")
    tbl = next(k for k, d in app.datasets.items() if d['format'] == 'Excel')
    app.set_active_dataset(tbl)

    # Simulate cell click event
    class DummyEvent:
        args = {
            'value': 'Engineering',
            'colId': 'Department',
            'rowIndex': 0,
            'data': {
                'Department': 'Engineering',
                'Quarter': 'Q1',
                'Budget_USD': 150000,
                'Actual_USD': 142000,
                'Headcount': 25
            }
        }

    app._on_cell_clicked(DummyEvent())
    assert app.active_cell_value == 'Engineering'
    assert app.active_cell_col == 'Department'
    assert app.active_row_data['Headcount'] == 25

    # Test copy methods execute cleanly without throwing
    app._copy_active_cell()
    app._copy_context_column_name()
    app._copy_active_row_tsv()
    app._copy_active_row_csv()
    app._copy_active_row_json()
    app._copy_column_names()
    app._copy_formula_query()

    # Test context menu filter & sort actions
    app._filter_by_cell_value()
    assert 'WHERE "Department" = \'Engineering\'' in app.txt_formula_bar.value
    assert len(app.grid_explorer.options['rowData']) == 1

    app._exclude_cell_value()
    assert 'WHERE "Department" != \'Engineering\'' in app.txt_formula_bar.value
    assert len(app.grid_explorer.options['rowData']) == 4

    app._sort_by_column(ascending=True)
    assert 'ORDER BY "Department" ASC' in app.txt_formula_bar.value

    app._sort_by_column(ascending=False)
    assert 'ORDER BY "Department" DESC' in app.txt_formula_bar.value

    app._reset_formula_query()
    assert app.txt_formula_bar.value == f"SELECT * FROM {tbl} LIMIT 1000;"



def test_standalone_window_route():
    """Verify the standalone /sheet/{table_name} route loads without error."""
    app = DataStudioApp()
    app.start()

    app.load_dataset_file("sample_data/budget.xlsx")
    tbl = next(iter(GLOBAL_DATASETS.keys()))

    # Invoke sheet_view for valid table
    sheet_view(tbl)

    # Invoke sheet_view for non-existent table (should render not found message, not crash)
    sheet_view("non_existent_table")


def test_special_character_column_query_normalization():
    """Verify that queries with special column names like Item.[L2], backticks, and brackets work."""
    from core.query import SQLQueryEngine
    engine = SQLQueryEngine()
    df = pl.DataFrame({
        "Item.[L2]": ["Widgets", "Gadgets", "Widgets"],
        "Sales.[Qty]": [10, 20, 30]
    })
    tbl_name = "fact_downloadresult9306099b41e44489a8984bc0e299e67b"
    engine.register_table(tbl_name, df)

    # 1. Backtick query (exact user bug scenario)
    q1 = f"SELECT DISTINCT `Item.[L2]` FROM {tbl_name}"
    res1 = engine.execute(q1)
    assert len(res1) == 2
    assert "Item.[L2]" in res1.columns

    # 2. Bracket query (SQL Server / Access style)
    q2 = f"SELECT DISTINCT [Item.[L2]] FROM {tbl_name}"
    res2 = engine.execute(q2)
    assert len(res2) == 2

    # 3. Unquoted query with dot and brackets in column name
    q3 = f"SELECT DISTINCT Item.[L2] FROM {tbl_name}"
    res3 = engine.execute(q3)
    assert len(res3) == 2

    # Invoke sheet_view for non-existent table (should render not found message, not crash)
    sheet_view("non_existent_table")


def test_custom_table_alias_and_rename():
    """Verify loading with custom alias and interactive table renaming in memory and DuckDB."""
    GLOBAL_DATASETS.clear()
    app = DataStudioApp()
    app.start()

    # 1. Load dataset with custom table alias
    app.load_dataset_file("sample_data/budget.xlsx", custom_table_name="fin_budget_2024")
    assert "fin_budget_2024" in app.datasets
    assert app.datasets["fin_budget_2024"]["display_name"] == "fin_budget_2024"
    assert app.datasets["fin_budget_2024"]["table_name"] == "fin_budget_2024"
    assert app.active_table == "fin_budget_2024"
    assert "SELECT * FROM fin_budget_2024" in app.txt_formula_bar.value

    # Verify query works in DuckDB under custom table name
    res = app.session.query_engine.execute("SELECT * FROM fin_budget_2024;")
    assert len(res) == 5

    # 2. Test renaming table to 'budget_q1'
    renamed = app.rename_dataset("fin_budget_2024", "budget_q1")
    assert renamed is True
    assert "fin_budget_2024" not in app.datasets
    assert "budget_q1" in app.datasets
    assert app.active_table == "budget_q1"
    assert "SELECT * FROM budget_q1" in app.txt_formula_bar.value

    # Verify DuckDB table was updated and executable
    res_renamed = app.session.query_engine.execute("SELECT * FROM budget_q1;")
    assert len(res_renamed) == 5

    # Verify old table name is unregistered
    try:
        app.session.query_engine.execute("SELECT * FROM fin_budget_2024;")
        failed_as_expected = False
    except Exception:
        failed_as_expected = True
    assert failed_as_expected is True

    # 3. Test duplicate name rejection
    app.load_dataset_file("sample_data/stores.parquet", custom_table_name="stores_dim")
    assert "stores_dim" in app.datasets
    # Renaming budget_q1 to stores_dim should fail gracefully
    dupe_result = app.rename_dataset("budget_q1", "stores_dim")
    assert dupe_result is False
    assert "budget_q1" in app.datasets


def test_column_selection_drawer_none_and_text():
    """Verify drawer bulk actions: All, None, Numeric, Text work without error."""
    app = DataStudioApp()
    app.start()

    app.load_dataset_file("sample_data/budget.xlsx")
    tbl = next(k for k, d in app.datasets.items() if d['format'] == 'Excel')
    app.set_active_dataset(tbl)

    # Initially all 5 columns selected
    assert len(app.selected_columns) == 5

    # 1. Test None (Deselect all) - previously threw AttributeError: 'tuple' object has no attribute 'value'
    app._deselect_all_columns()
    assert len(app.selected_columns) == 0
    for chk in app.col_checkboxes.values():
        assert chk.value is False

    # 2. Test All (Select all)
    app._select_all_columns()
    assert len(app.selected_columns) == 5
    for chk in app.col_checkboxes.values():
        assert chk.value is True

    # 3. Test Numeric
    app._select_numeric_columns()
    assert app.selected_columns == {"Budget_USD", "Actual_USD", "Headcount"}

    # 4. Test Text
    app._select_text_columns()
    assert app.selected_columns == {"Department", "Quarter"}


def test_column_search_filter_in_drawer():
    """Verify that searching in the Column Projection drawer filters the displayed columns list."""
    app = DataStudioApp()
    app.start()

    app.load_dataset_file("sample_data/budget.xlsx")
    tbl = next(k for k, d in app.datasets.items() if d['format'] == 'Excel')
    app.set_active_dataset(tbl)

    # 1. Without search: all 5 columns displayed
    assert len(app.col_checkboxes) == 5
    assert set(app.col_checkboxes.keys()) == {"Department", "Quarter", "Budget_USD", "Actual_USD", "Headcount"}

    # 2. Filter with 'usd': only 2 columns displayed
    app._update_drawer_column_list(term="usd")
    assert len(app.col_checkboxes) == 2
    assert set(app.col_checkboxes.keys()) == {"Budget_USD", "Actual_USD"}

    # 3. Filter with non-matching term 'DAA': 0 columns displayed
    app._update_drawer_column_list(term="DAA")
    assert len(app.col_checkboxes) == 0

    # 4. Clear search: all 5 columns restored
    app._update_drawer_column_list(term="")
    assert len(app.col_checkboxes) == 5


def test_column_profiler_dropdown_populated():
    """Verify that the Column Profiler dropdown is populated with columns upon load and page navigation."""
    app = DataStudioApp()
    app.start()

    app.load_dataset_file("sample_data/budget.xlsx")
    tbl = next(k for k, d in app.datasets.items() if d['format'] == 'Excel')
    app.set_active_dataset(tbl)

    # Profiler dropdown must have options populated
    assert app.cmb_profiler_col is not None
    assert len(app.cmb_profiler_col.options) == 5
    assert "Department" in app.cmb_profiler_col.options
    assert "Budget_USD" in app.cmb_profiler_col.options
    assert app.cmb_profiler_col.value in app.cmb_profiler_col.options

    # Navigate to profiler page
    app.navigate_to("profiler")
    assert len(app.cmb_profiler_col.options) == 5

    # Run profiling on a column
    app.cmb_profiler_col.value = "Budget_USD"
    app._profile_column()
    # container_profiler_results must not be empty
    assert len(app.container_profiler_results.default_slot.children) > 0

