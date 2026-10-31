"""Data Studio Pro - Multi-Page High-Performance Analytics Engine.

Modern multi-page architecture with persistent sidebar navigation,
supporting both Parquet and CSV files with Polars, DuckDB, and zero-copy Apache Arrow.
"""

import asyncio
import json
import os
import re
import tempfile
import time
from pathlib import Path
from typing import Optional

from nicegui import app, ui, run
import polars as pl

from config import config
from core.engine import ParquetEngine, FileMetadata
from core.query import SQLQueryEngine
from core.quality import DataQualityAuditor, QualityReport
from core.profiler import ColumnProfiler
from core.viz import ChartDataBuilder
from core.export import ExportService
from core.wrangler import WranglerEngine, TransformStep, TransformAction
from core.diff import DatasetDiffer
from core.governance import PIIGovernanceEngine, PIIType, MaskMethod
from core.geo_timeseries import GeoTimeSeriesStudio
from services.flight_server import FlightServiceManager, ScaleRAMManager
from services.file_service import FileService
from services.session import SessionState
from ui.styles import STYLES


SAMPLE_PARQUET_PATH = os.environ.get("SAMPLE_PARQUET_PATH", "")
SAMPLE_DIR_PATH = os.environ.get("SAMPLE_DIR_PATH", str(Path(__file__).parent / "sample_data"))

# Global Dataset Registry shared across studio tabs and pop-out window routes
GLOBAL_DATASETS: dict[str, dict] = {}
CATALOG_PERSISTENCE_FILE = Path(__file__).parent / ".dataset_catalog.json"


def save_catalog_registry(datasets: dict):
    """Persist loaded datasets list to disk so restarts preserve tables."""
    if os.environ.get('PYTEST_CURRENT_TEST'):
        return
    try:
        data = []
        for k, d in datasets.items():
            data.append({
                'table_name': d.get('table_name', k),
                'display_name': d.get('display_name', k),
                'file_path': d.get('file_path', ''),
                'file_paths': d.get('file_paths', []),
                'file_name': d.get('file_name', ''),
                'format': d.get('format', 'Parquet'),
                'is_multi_file': d.get('is_multi_file', False),
            })
        with open(CATALOG_PERSISTENCE_FILE, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2)
    except Exception as ex:
        print(f"Failed to persist dataset catalog: {ex}")



def load_catalog_registry() -> list[dict]:
    """Load persisted dataset entries from disk."""
    if os.environ.get('PYTEST_CURRENT_TEST'):
        return []
    if not CATALOG_PERSISTENCE_FILE.exists():
        return []
    try:
        with open(CATALOG_PERSISTENCE_FILE, 'r', encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return []



def sanitize_table_name(name_or_filename: str) -> str:
    """Create a safe SQL identifier from a filename or user-provided alias."""
    raw = str(name_or_filename).strip()
    for ext in ('.snappy.parquet', '.parquet', '.csv.gz', '.csv', '.tsv', '.xlsx', '.xls', '.pq', '.jsonl', '.ndjson', '.json'):
        if raw.lower().endswith(ext):
            raw = raw[:-len(ext)]
            break
    # Strip trailing long hex/uuid hashes (16+ chars) often appended by enterprise export systems
    raw = re.sub(r'[_.-]?[0-9a-fA-F]{16,}', '', raw)
    clean = re.sub(r'[^a-zA-Z0-9_]', '_', raw).strip('_').lower()
    if not clean or clean[0].isdigit():
        clean = f"tbl_{clean}"
    return clean


def normalize_file_path(raw_path: str) -> str:
    r"""Normalize file path supporting WSL Windows drive paths (e.g. C:\... -> /mnt/c/...)."""
    if not raw_path:
        return raw_path
    clean = str(raw_path).strip().strip('"').strip("'")
    # Check for Windows drive letter e.g. C:\ or C:/ or c:\
    if len(clean) >= 2 and clean[1] == ':' and clean[0].isalpha():
        drive = clean[0].lower()
        rest = clean[2:].replace('\\', '/').lstrip('/')
        clean = f"/mnt/{drive}/{rest}"
    return clean


class DataStudioApp:
    """Production-grade Multi-Page Data Studio application supporting Parquet, CSV & Excel."""

    def __init__(self):
        self.session = SessionState()
        self.perf_start_time = 0
        self.dark_mode = None
        self.current_page = "catalog"  # active page route
        self._upload_lock = asyncio.Lock()
        self._is_updating_dataset = False

        # Multi-File Dataset Registry
        # key: table_name -> {table_name, file_name, file_path, format, metadata, df, size_str, rows, cols}
        self.datasets: dict[str, dict] = GLOBAL_DATASETS

        self.active_table: Optional[str] = next(iter(self.datasets.keys())) if self.datasets else None

        # Sidebar & Navigation refs
        self.left_drawer = None
        self.nav_items: dict[str, ui.element] = {}
        self.lbl_page_title = None

        # Top Header Bar refs
        self.lbl_status = None
        self.status_indicator = None
        self.cmb_active_dataset_select = None
        self.lbl_header_rows = None
        self.lbl_header_cols = None
        self.lbl_header_size = None

        # Excel++ Studio & Data Explorer refs
        self.grid_explorer = None
        self.container_grid_box = None
        self.container_workbook_tabs = None
        self.txt_formula_bar = None
        self.badge_formula_rows = None
        self.badge_formula_latency = None
        self.lbl_selected_cell_info = None
        self.right_drawer = None
        self.container_drawer_columns = None
        self.txt_column_search = None
        self.lbl_drawer_col_count = None
        self.btn_gear_columns = None
        self.btn_compact_toggle = None

        # Selection & projection state
        self.active_cell_value = None
        self.active_cell_col = None
        self.active_row_data: Optional[dict] = None
        self.active_row_index: int = 0
        self.selected_columns: set[str] = set()
        self.col_checkboxes: dict[str, ui.checkbox] = {}
        self.compact_mode: bool = False
        self.ctx_menu = None
        self.lbl_ctx_cell_info = None

        # Column Pinning & Live Grid Aggregations
        self.pinned_columns: dict[str, str] = {}
        self.lbl_grid_stat_cell = None
        self.lbl_grid_stat_count = None
        self.lbl_grid_stat_sum = None
        self.lbl_grid_stat_avg = None
        self.lbl_grid_stat_min = None
        self.lbl_grid_stat_max = None

        # SQL Studio History, Templates & Reconciliation Diff
        self.query_history: list[dict] = []
        self.container_sql_history = None
        self.cmb_sql_templates = None
        self.cmb_diff_t1 = None
        self.cmb_diff_t2 = None
        self.container_diff_results = None

        # Data Quality & Health Scorecard refs
        self.quality_report: Optional[QualityReport] = None
        self.container_quality_results = None

        # Page Containers
        self.pages: dict[str, ui.column] = {}

        # Data Catalog Page refs
        self.multi_uploader = None
        self.txt_upload_table_name = None
        self.chk_combine_multi_files = None
        self.chk_scan_combine = None
        self.container_dataset_cards = None
        self.txt_scan_path = None
        self.txt_scan_alias = None
        self.lbl_catalog_count = None


        # Data Explorer Page refs (legacy)
        self.datatable = None
        self.cmb_view_mode = None
        self.num_preview_rows = None
        self.txt_data_search = None
        self.lbl_explorer_dataset = None

        # SQL Studio Page refs
        self.txt_sql_query = None
        self.badge_sql_rows = None
        self.badge_sql_time = None
        self.datatable_sql = None
        self.container_sql_tables_bar = None

        # Profiler Page refs
        self.cmb_profiler_col = None
        self.lbl_profiler_table = None
        self.container_profiler_results = None

        # Visualizations Page refs
        self.lbl_viz_table = None
        self.cmb_chart_type = None
        self.cmb_chart_x = None
        self.cmb_chart_y = None
        self.cmb_chart_agg = None
        self.cmb_chart_color = None
        self.cmb_chart_barmode = None
        self.cmb_chart_orientation = None
        self.cmb_chart_palette = None
        self.cmb_chart_grid = None
        self.cmb_chart_top_n = None
        self.cmb_chart_sort = None
        self.chart_container = None
        self.chart_meta_container = None
        self.chart_table_container = None
        self._last_chart_fig = None
        self._last_chart_df = None

        # Schema Page refs
        self.table_schema = None

        # Row Groups Page refs
        self.container_row_groups = None

        # Export Page refs
        self.lbl_export_status = None

        # Telemetry & Logs refs
        self.lbl_perf_total = None
        self.lbl_perf_entries = None
        self.txt_perf_log = None

        # Next-Gen Studio Services & Refs
        self.wrangler = WranglerEngine()
        self.wrangler_steps: list[TransformStep] = []
        self.differ = DatasetDiffer(self.session.query_engine)
        self.governance = PIIGovernanceEngine(self.session.query_engine)
        self.geo_timeseries = GeoTimeSeriesStudio()
        self.flight_manager = FlightServiceManager(self.session.query_engine)
        self.ram_manager = ScaleRAMManager(self.session.query_engine)

        # Wrangler Page refs
        self.lbl_wrangler_table = None
        self.cmb_wrangler_action = None
        self.wrangler_params_container = None
        self.wrangler_steps_container = None
        self.wrangler_preview_container = None
        self.txt_wrangler_polars = None
        self.txt_wrangler_sql = None
        self.txt_wrangler_dbt = None

        # Diff Page refs
        self.cmb_diff_table_a = None
        self.cmb_diff_table_b = None
        self.cmb_diff_key = None
        self.container_diff_results = None

        # PII Page refs
        self.cmb_pii_table = None
        self.container_pii_results = None
        self._last_pii_report = None

        # Geo & Time-Series refs
        self.container_geotime_map = None
        self.container_geotime_ts = None
        self.cmb_geo_lat = None
        self.cmb_geo_lon = None
        self.cmb_geo_color = None
        self.cmb_ts_time = None
        self.cmb_ts_metric = None

        # Auto-restore persisted catalog if GLOBAL_DATASETS is empty (skip during automated tests)
        if not self.datasets and not os.environ.get('PYTEST_CURRENT_TEST'):
            persisted = load_catalog_registry()
            for entry in persisted:
                fpaths = entry.get('file_paths') or entry.get('file_path')
                tbl = entry.get('table_name')
                if isinstance(fpaths, list) and len(fpaths) > 1:
                    existing_paths = [p for p in fpaths if os.path.exists(p)]
                    if existing_paths:
                        try:
                            self.load_dataset_files(existing_paths, custom_table_name=tbl)
                        except Exception as ex:
                            print(f"Failed to auto-restore multi-file dataset '{tbl}': {ex}")
                elif isinstance(fpaths, str) and os.path.exists(fpaths):
                    try:
                        self.load_dataset_file(fpaths, custom_table_name=tbl)
                    except Exception as ex:
                        print(f"Failed to auto-restore dataset '{tbl}': {ex}")
                elif isinstance(fpaths, list) and len(fpaths) == 1 and os.path.exists(fpaths[0]):
                    try:
                        self.load_dataset_file(fpaths[0], custom_table_name=tbl)
                    except Exception as ex:
                        print(f"Failed to auto-restore dataset '{tbl}': {ex}")

        if not self.active_table and self.datasets:
            self.active_table = next(iter(self.datasets.keys()))
        self._sync_query_engine_tables()


    @property
    def current_df(self) -> Optional[pl.DataFrame]:
        """Get dataframe of current active dataset."""
        if self.active_table and self.active_table in self.datasets:
            return self.datasets[self.active_table]['df']
        return None

    @property
    def current_metadata(self) -> Optional[FileMetadata]:
        """Get metadata of current active dataset."""
        if self.active_table and self.active_table in self.datasets:
            return self.datasets[self.active_table]['metadata']
        return None

    def _sync_query_engine_tables(self):
        """Ensure all registered datasets in self.datasets are active in DuckDB query engine."""
        for tbl_name, d in list(self.datasets.items()):
            if tbl_name not in self.session.query_engine.get_tables():
                try:
                    if d.get('format') == 'Excel':
                        if d.get('df') is not None and len(d['df']) > 0:
                            self.session.query_engine.register_table(tbl_name, d['df'])
                    else:
                        file_path = d.get('file_path')
                        if file_path and os.path.exists(file_path):
                            self.session.query_engine.register_file_view(
                                tbl_name, file_path, preview_df=d.get('df'), total_rows=d.get('rows')
                            )
                        elif d.get('df') is not None and len(d['df']) > 0:
                            self.session.query_engine.register_table(tbl_name, d['df'])
                except Exception as ex:
                    print(f"Error syncing table '{tbl_name}' to DuckDB: {ex}")

        # Also ensure 'parquet_data' points to active table
        if self.active_table and self.active_table in self.datasets:
            d = self.datasets[self.active_table]
            if 'parquet_data' not in self.session.query_engine.get_tables():
                try:
                    if d.get('format') == 'Excel':
                        if d.get('df') is not None and len(d['df']) > 0:
                            self.session.query_engine.register_table('parquet_data', d['df'])
                    else:
                        file_path = d.get('file_path')
                        if file_path and os.path.exists(file_path):
                            self.session.query_engine.register_file_view(
                                'parquet_data', file_path, preview_df=d.get('df'), total_rows=d.get('rows')
                            )
                        elif d.get('df') is not None and len(d['df']) > 0:
                            self.session.query_engine.register_table('parquet_data', d['df'])
                except Exception as ex:
                    print(f"Error syncing 'parquet_data' alias to DuckDB: {ex}")


    def start(self):
        """Build and start the application layout."""
        self.perf_start_time = time.perf_counter()

        # Theme colors
        ui.colors(
            primary='#6366f1',
            secondary='#8b5cf6',
            accent='#06b6d4',
            dark='#0b0f19',
            positive='#10b981',
            negative='#f43f5e',
            info='#3b82f6',
            warning='#f59e0b',
        )

        # Inject modern Google Font and CSS styles
        ui.add_head_html(STYLES)

        # Dark mode by default
        self.dark_mode = ui.dark_mode(value=True)

        # Multi-page layout: Left Drawer + Right Drawer + Header + Main Page Body
        self._render_sidebar()
        self._render_right_drawer()
        self._render_top_header()
        self._render_page_containers()

        if self.active_table and self.active_table in self.datasets:
            self.set_active_dataset(self.active_table, silent=True)
        else:
            self._update_dropdown_columns()

        self.navigate_to("catalog")
        self._update_status('Ready', 'positive')

    # ==========================================
    # LEFT PERSISTENT NAVIGATION SIDEBAR
    # ==========================================
    def _render_sidebar(self):
        """Render modern persistent navigation sidebar."""
        with ui.left_drawer(value=True).classes('p-4 flex flex-col justify-between modern-card shadow-xl') as drawer:
            self.left_drawer = drawer

            # Top: Branding
            with ui.column().classes('w-full gap-5'):
                with ui.row().classes('items-center gap-3 px-2 py-1'):
                    with ui.element('div').classes('w-10 h-10 rounded-xl brand-gradient flex items-center justify-center shadow-lg'):
                        ui.icon('dataset', size='22px').classes('text-white')
                    with ui.column().classes('gap-0'):
                        with ui.row().classes('items-center gap-1.5'):
                            ui.label('Data Studio').classes('text-base font-extrabold tracking-tight')
                            ui.badge('PRO', color='primary').props('rounded outline').classes('text-[10px] font-bold')
                        ui.label('Parquet & CSV Engine').classes('text-[11px] text-gray-400')

                ui.separator().classes('my-1')

                # Navigation Menu Items
                with ui.column().classes('w-full gap-0.5'):
                    self._create_nav_item("catalog", "Data Catalog", "inventory_2", "Import & manage datasets")
                    self._create_nav_item("explorer", "Excel++ Studio", "table_chart", "Virtual table preview & search")
                    self._create_nav_item("wrangler", "Visual Wrangler", "auto_fix_high", "No-code pipeline & formulas")
                    self._create_nav_item("diff", "Dataset Diff", "compare", "Compare snapshots & schema drift")
                    self._create_nav_item("pii", "PII & Privacy", "security", "Detection & one-click masking")
                    self._create_nav_item("geotime", "Geo & Time-Series", "map", "Spatial maps & rolling rollups")
                    self._create_nav_item("quality", "Data Quality & Health", "verified", "Automated audits, anomalies & scores")
                    self._create_nav_item("sql", "SQL Studio", "terminal", "DuckDB queries, history & templates")
                    self._create_nav_item("visualize", "Visualizations", "insights", "Interactive Plotly charts")
                    self._create_nav_item("profiler", "Column Profiler", "bar_chart", "SIMD statistics & distributions")
                    self._create_nav_item("schema", "Schema & Types", "account_tree", "Arrow & Polars data types")
                    self._create_nav_item("row_groups", "Row Groups", "layers", "Physical storage & compression")
                    self._create_nav_item("export", "Export Center", "file_download", "Multi-format data export & notebooks")
                    self._create_nav_item("telemetry", "Telemetry & Scale", "speed", "Performance, RAM & Flight RPC")

            # Bottom: System Info
            with ui.column().classes('w-full gap-2 px-2 py-2 border-t border-gray-200 dark:border-gray-800'):
                with ui.row().classes('w-full items-center justify-between text-xs text-gray-400'):
                    ui.label('DuckDB + Polars')
                    ui.badge('v2.5 FAST', color='emerald').props('rounded outline').classes('text-[10px]')

    # ==========================================
    # RIGHT COLUMN PROJECTION DRAWER
    # ==========================================
    def _render_right_drawer(self):
        """Right slideout drawer for column visibility & projection."""
        with ui.right_drawer(value=False).classes('p-4 modern-card shadow-2xl flex flex-col gap-3 w-80 md:w-96') as drawer:
            self.right_drawer = drawer

            # Drawer Header
            with ui.row().classes('w-full items-center justify-between pb-2 border-b border-gray-200 dark:border-gray-800'):
                with ui.row().classes('items-center gap-2'):
                    ui.icon('view_column', size='20px').classes('text-indigo-500')
                    ui.label('Columns & Projection').classes('font-bold text-sm')
                    self.lbl_drawer_col_count = ui.badge('0/0', color='indigo').props('rounded outline').classes('text-[10px]')

                ui.button(icon='close', on_click=lambda: self.right_drawer.close()).props('dense flat round text-gray-400')

            # Search columns input
            self.txt_column_search = ui.input(
                placeholder='Search columns...',
                on_change=lambda e: self._update_drawer_column_list(e.value)
            ).props('dense outlined rounded clearable').classes('w-full text-xs')

            # Bulk Actions
            with ui.row().classes('w-full items-center justify-between text-xs'):
                with ui.row().classes('items-center gap-1'):
                    ui.button('All', on_click=self._select_all_columns).props('dense flat outline rounded text-[10px]')
                    ui.button('None', on_click=self._deselect_all_columns).props('dense flat outline rounded text-[10px]')
                    ui.button('Numeric', on_click=self._select_numeric_columns).props('dense flat outline rounded text-[10px]')
                    ui.button('Text', on_click=self._select_text_columns).props('dense flat outline rounded text-[10px]')

                ui.button('Apply', icon='check', on_click=self._apply_columns_to_formula).classes('modern-btn-primary text-[10px] px-2 py-0.5')

            # Scrollable column checkboxes container
            self.container_drawer_columns = ui.column().classes('w-full flex-1 overflow-y-auto gap-1 pr-1')
            self._update_drawer_column_list()

    def _update_drawer_column_list(self, term: Optional[str] = None):
        """Populate column checkboxes in right drawer based on active dataset."""
        if not self.container_drawer_columns:
            return
        self.container_drawer_columns.clear()
        self.col_checkboxes.clear()

        df = self.current_df
        if df is None:
            if self.lbl_drawer_col_count:
                self.lbl_drawer_col_count.set_text("0/0")
            with self.container_drawer_columns:
                ui.label("No active dataset loaded.").classes("text-xs text-gray-400 p-2")
            return

        all_cols = list(df.columns)
        if term is not None:
            search_term = str(term).strip().lower()
        else:
            search_term = (self.txt_column_search.value or "").strip().lower() if self.txt_column_search else ""

        # Initialize selected_columns if empty
        if not self.selected_columns:
            self.selected_columns = set(all_cols)

        # Update counter badge
        if self.lbl_drawer_col_count:
            selected_in_dataset = len(self.selected_columns.intersection(all_cols))
            self.lbl_drawer_col_count.set_text(f"{selected_in_dataset}/{len(all_cols)}")

        # Schema types mapping
        dtypes = {name: str(dtype) for name, dtype in zip(df.columns, df.dtypes)}

        with self.container_drawer_columns:
            matching_count = 0
            for col in all_cols:
                if search_term and search_term not in col.lower():
                    continue

                matching_count += 1
                col_type = dtypes.get(col, '')
                is_num = any(t in col_type.lower() for t in ('int', 'float', 'decimal', 'numeric'))
                badge_color = 'emerald' if is_num else ('purple' if 'date' in col_type.lower() or 'time' in col_type.lower() else 'indigo')

                with ui.row().classes('w-full items-center justify-between py-1 px-1.5 rounded hover:bg-gray-100 dark:hover:bg-gray-800 transition-colors'):
                    chk = ui.checkbox(
                        col,
                        value=(col in self.selected_columns),
                        on_change=lambda e, c=col: self._on_column_checkbox_change(c, e.value)
                    ).props('dense size="xs"').classes('text-xs flex-1 truncate font-mono')
                    self.col_checkboxes[col] = chk

                    ui.badge(col_type, color=badge_color).props('rounded outline').classes('text-[9px] px-1 py-0 ml-1')

            if matching_count == 0 and search_term:
                ui.label(f"No columns matching '{search_term}'").classes("text-xs text-gray-400 p-2 italic")

    def _on_column_checkbox_change(self, col: str, is_checked: bool):
        """Update selected columns set when a checkbox is toggled."""
        if is_checked:
            self.selected_columns.add(col)
        else:
            self.selected_columns.discard(col)

        df = self.current_df
        if df is not None and self.lbl_drawer_col_count:
            all_cols = list(df.columns)
            selected_in_dataset = len(self.selected_columns.intersection(all_cols))
            self.lbl_drawer_col_count.set_text(f"{selected_in_dataset}/{len(all_cols)}")

    def _select_all_columns(self):
        """Select all columns of current dataset."""
        df = self.current_df
        if df is None:
            return
        self.selected_columns = set(df.columns)
        for chk in self.col_checkboxes.values():
            chk.value = True
        if self.lbl_drawer_col_count:
            self.lbl_drawer_col_count.set_text(f"{len(df.columns)}/{len(df.columns)}")

    def _deselect_all_columns(self):
        """Deselect all columns."""
        self.selected_columns.clear()
        for chk in self.col_checkboxes.values():
            chk.value = False
        df = self.current_df
        if df is not None and self.lbl_drawer_col_count:
            self.lbl_drawer_col_count.set_text(f"0/{len(df.columns)}")

    def _select_numeric_columns(self):
        """Select only numeric columns."""
        df = self.current_df
        if df is None:
            return
        numeric_cols = set()
        for col, dtype in zip(df.columns, df.dtypes):
            dt_str = str(dtype).lower()
            if any(t in dt_str for t in ('int', 'float', 'decimal', 'numeric')):
                numeric_cols.add(col)

        self.selected_columns = numeric_cols
        for col, chk in self.col_checkboxes.items():
            chk.value = (col in numeric_cols)

        if self.lbl_drawer_col_count:
            self.lbl_drawer_col_count.set_text(f"{len(numeric_cols)}/{len(df.columns)}")

    def _select_text_columns(self):
        """Select only text / non-numeric columns."""
        df = self.current_df
        if df is None:
            return
        text_cols = set()
        for col, dtype in zip(df.columns, df.dtypes):
            dt_str = str(dtype).lower()
            if not any(t in dt_str for t in ('int', 'float', 'decimal', 'numeric')):
                text_cols.add(col)

        self.selected_columns = text_cols
        for col, chk in self.col_checkboxes.items():
            chk.value = (col in text_cols)

        if self.lbl_drawer_col_count:
            self.lbl_drawer_col_count.set_text(f"{len(text_cols)}/{len(df.columns)}")

    def _apply_columns_to_formula(self):
        """Convert selected columns from drawer into SQL SELECT statement in top formula bar and execute."""
        if not self.active_table or self.current_df is None:
            ui.notify('No active dataset to project columns', type='warning')
            return

        df = self.current_df
        all_cols = list(df.columns)
        active_selected = [c for c in all_cols if c in self.selected_columns]

        if not active_selected:
            ui.notify('Please select at least one column', type='warning')
            return

        if len(active_selected) == len(all_cols):
            col_sql = "*"
        else:
            col_sql = ", ".join([f'"{c}"' for c in active_selected])

        new_query = f"SELECT {col_sql} FROM {self.active_table} LIMIT 1000;"
        if self.txt_formula_bar:
            self.txt_formula_bar.value = new_query

        self._run_formula_query()
        ui.notify(f"Projected {len(active_selected)} columns into Formula query", type='info')


    def _create_nav_item(self, page_id: str, label: str, icon_name: str, tooltip: str):
        """Create a stylized sidebar navigation item."""
        with ui.element('div').classes('nav-item') as item:
            self.nav_items[page_id] = item
            ui.icon(icon_name, size='20px')
            ui.label(label).classes('flex-1')
            item.on('click', lambda _, pid=page_id: self.navigate_to(pid))
            with item:
                ui.tooltip(tooltip)

    def navigate_to(self, page_id: str):
        """Switch active page container and update sidebar styling."""
        self.current_page = page_id

        # Update sidebar active classes
        for pid, el in self.nav_items.items():
            if pid == page_id:
                el.classes(add='nav-item-active')
            else:
                el.classes(remove='nav-item-active')

        # Update page visibility
        for pid, container in self.pages.items():
            if pid == page_id:
                container.set_visibility(True)
            else:
                container.set_visibility(False)

        # Update Breadcrumb / Title
        titles = {
            "catalog": "Data Catalog & Ingestion",
            "explorer": "Excel++ Studio & AG Grid",
            "wrangler": "Visual Data Wrangling & Pipeline Studio",
            "diff": "Dataset Comparison & Snapshot Diff Studio",
            "pii": "PII Detection & Privacy Governance Studio",
            "geotime": "Geospatial Mapping & Time-Series Studio",
            "quality": "Automated Data Quality & Health Scorecard",
            "sql": "DuckDB Multi-Table SQL Studio",
            "visualize": "Visualizations & Plotly Studio",
            "profiler": "Column Profiler & Distributions",
            "schema": "Schema Inspector & Arrow Types",
            "row_groups": "Row Groups & Physical Layout",
            "export": "Export Center & Jupyter Notebooks",
            "telemetry": "Telemetry, RAM & Scale Engine",
        }
        if self.lbl_page_title:
            self.lbl_page_title.set_text(titles.get(page_id, page_id.title()))

        # Ensure page-specific data & dropdowns are synchronized on page switch
        if page_id in ('profiler', 'visualize'):
            self._update_dropdown_columns()
        elif page_id == 'wrangler':
            self._update_wrangler_ui()
        elif page_id == 'diff':
            self._update_diff_dropdowns()
        elif page_id == 'pii':
            self._update_pii_ui()
        elif page_id == 'geotime':
            self._update_geotime_ui()
        elif page_id == 'schema':
            self._update_schema_tab()
        elif page_id == 'row_groups':
            self._update_row_groups_tab()
        elif page_id == 'explorer':
            self._update_drawer_column_list()
        elif page_id == 'sql':
            self._update_sql_tables_bar()
        elif page_id == 'telemetry':
            self._update_telemetry_ui()

    # ==========================================
    # TOP HEADER BAR
    # ==========================================
    def _render_top_header(self):
        """Render top application header bar with drawer toggle, breadcrumb, active table dropdown, and KPI stats."""
        with ui.header().classes('p-3 px-5 modern-card flex items-center justify-between gap-4 border-b border-gray-200 dark:border-gray-800'):
            # Left: Drawer toggle & Breadcrumb
            with ui.row().classes('items-center gap-3'):
                ui.button(icon='menu', on_click=lambda: self.left_drawer.toggle()).props('flat round dense').classes('text-gray-500')
                self.lbl_page_title = ui.label('Data Catalog & Ingestion').classes('text-base font-bold tracking-tight')

            # Middle: Active Dataset Switcher Dropdown
            with ui.row().classes('items-center gap-2'):
                ui.label('Active Focus:').classes('text-xs font-semibold text-gray-400 hidden sm:inline')
                self.cmb_active_dataset_select = ui.select(
                    [],
                    on_change=lambda e: self.set_active_dataset(e.value) if e.value and e.value != self.active_table else None
                ).props('dense outlined rounded').classes('w-64 text-xs font-medium')

                # Header quick metrics
                with ui.row().classes('items-center gap-1.5 hidden md:flex'):
                    self.lbl_header_rows = ui.badge('0 rows', color='indigo').props('rounded outline').classes('text-xs font-bold font-mono')
                    self.lbl_header_cols = ui.badge('0 cols', color='purple').props('rounded outline').classes('text-xs font-bold font-mono')
                    self.lbl_header_size = ui.badge('0 B', color='emerald').props('rounded outline').classes('text-xs font-bold font-mono')

            # Right: Demo pack button, Theme toggle, Status indicator
            with ui.row().classes('items-center gap-2.5'):
                # 1-Click Demo Pack
                ui.button(
                    'Load Demo Pack (Parquet + CSV)',
                    icon='auto_awesome',
                    on_click=self._load_sample_pack
                ).props('flat dense').classes('brand-badge font-semibold text-xs')

                # Status chip
                with ui.element('div').classes('flex items-center gap-1.5 px-2.5 py-1 rounded-full bg-emerald-50 dark:bg-emerald-950/40 border border-emerald-200 dark:border-emerald-800'):
                    self.status_indicator = ui.element('div').classes('w-2 h-2 rounded-full bg-emerald-500 animate-pulse')
                    self.lbl_status = ui.label('Ready').classes('text-xs font-bold text-emerald-600 dark:text-emerald-400')

                # Theme toggle
                with ui.button(icon='dark_mode', on_click=self._toggle_theme).props('flat round dense').classes('text-gray-500'):
                    ui.tooltip('Toggle Dark / Light Mode')

    def _toggle_theme(self):
        """Toggle dark mode."""
        self.dark_mode.value = not self.dark_mode.value
        ui.notify('Theme switched', type='info')

    # ==========================================
    # PAGE CONTAINERS (MULTI-PAGE SPA)
    # ==========================================
    def _render_page_containers(self):
        """Render distinct page views, showing only the active page with full-width responsive scaling."""
        with ui.column().classes('w-full min-h-[calc(100vh-80px)] p-3 md:p-4 gap-4'):
            # PAGE 1: DATA CATALOG & INGESTION
            self.pages['catalog'] = ui.column().classes('w-full gap-5')
            with self.pages['catalog']:
                self._render_catalog_page()

            # PAGE 2: DATA EXPLORER & PREVIEW
            self.pages['explorer'] = ui.column().classes('w-full gap-5')
            with self.pages['explorer']:
                self._render_explorer_page()

            # PAGE: VISUAL WRANGLER & PIPELINE
            self.pages['wrangler'] = ui.column().classes('w-full gap-5')
            with self.pages['wrangler']:
                self._render_wrangler_page()

            # PAGE: DATASET DIFF & COMPARISON
            self.pages['diff'] = ui.column().classes('w-full gap-5')
            with self.pages['diff']:
                self._render_diff_page()

            # PAGE: PII & PRIVACY GOVERNANCE
            self.pages['pii'] = ui.column().classes('w-full gap-5')
            with self.pages['pii']:
                self._render_pii_page()

            # PAGE: GEOSPATIAL & TIME-SERIES
            self.pages['geotime'] = ui.column().classes('w-full gap-5')
            with self.pages['geotime']:
                self._render_geotime_page()

            # PAGE 3: DATA QUALITY & HEALTH SCORECARD
            self.pages['quality'] = ui.column().classes('w-full gap-5')
            with self.pages['quality']:
                self._render_quality_page()

            # PAGE 4: DUCKDB SQL STUDIO
            self.pages['sql'] = ui.column().classes('w-full gap-5')
            with self.pages['sql']:
                self._render_sql_page()

            # PAGE 4: VISUALIZATIONS (PLOTLY)
            self.pages['visualize'] = ui.column().classes('w-full gap-5')
            with self.pages['visualize']:
                self._render_visualize_page()

            # PAGE 5: COLUMN PROFILER
            self.pages['profiler'] = ui.column().classes('w-full gap-5')
            with self.pages['profiler']:
                self._render_profiler_page()

            # PAGE 6: SCHEMA & TYPES
            self.pages['schema'] = ui.column().classes('w-full gap-5')
            with self.pages['schema']:
                self._render_schema_page()

            # PAGE 7: ROW GROUPS / CHUNKS
            self.pages['row_groups'] = ui.column().classes('w-full gap-5')
            with self.pages['row_groups']:
                self._render_row_groups_page()

            # PAGE 8: EXPORT CENTER
            self.pages['export'] = ui.column().classes('w-full gap-5')
            with self.pages['export']:
                self._render_export_page()

            # PAGE 9: TELEMETRY & LOGS
            self.pages['telemetry'] = ui.column().classes('w-full gap-5')
            with self.pages['telemetry']:
                self._render_telemetry_page()

    # ==========================================
    # PAGE 1: DATA CATALOG & INGESTION
    # ==========================================
    def _render_catalog_page(self):
        """Dedicated Data Catalog page with controlled staging upload & dataset management."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Data Ingestion & Staging Center').classes('text-lg font-bold')
                    ui.label('Select or drop files to stage them, then click "Upload & Process" to ingest into Polars and DuckDB').classes('text-xs text-gray-500')

                with ui.row().classes('items-center gap-2'):
                    ui.button('Clear All Datasets', icon='delete_sweep', on_click=self._clear_all_datasets).props('flat dense text-rose-500').classes('text-xs font-semibold')

            # Staging Dropzone + Path Input Card
            with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-4'):
                with ui.row().classes('w-full gap-4 items-stretch flex-wrap md:flex-nowrap'):
                    # Left: Controlled Multi-File Uploader (auto_upload=False)
                    with ui.column().classes('flex-1 min-w-[320px] gap-3'):
                        ui.label('STEP 1: SELECT OR DROP PARQUET, CSV & EXCEL FILES').classes('text-[11px] font-bold text-gray-400 tracking-wider')
                        self.multi_uploader = ui.upload(
                            label='Click to browse or drop .parquet / .csv / .xlsx files here (supports multi-selection)',
                            multiple=True,
                            auto_upload=False,  # NO automatic upload on selection!
                            on_multi_upload=self._handle_multi_upload,
                            max_files=30
                        ).props('dense outlined flat rounded').classes('w-full')
                        self.multi_uploader.on('added', self._on_upload_files_added)

                        # Step 2: Meaningful Table Name / Alias Input & Merge Settings
                        with ui.card().classes('w-full p-3 bg-indigo-50/60 dark:bg-indigo-950/40 border border-indigo-200 dark:border-indigo-800/60 rounded-xl gap-2 shadow-sm'):
                            with ui.row().classes('w-full items-center justify-between'):
                                ui.label('STEP 2: TABLE NAME & MERGE SETTINGS').classes('text-[11px] font-bold text-indigo-600 dark:text-indigo-400 tracking-wider')
                                ui.badge('CUSTOMIZABLE', color='indigo').props('rounded text-[9px] font-bold')

                            self.txt_upload_table_name = ui.input(
                                placeholder='Type meaningful table name (e.g. sales, rfid, fact_download)...'
                            ).props('dense outlined rounded clearable bg-white dark:bg-gray-900').classes('w-full text-xs font-mono')

                            with ui.row().classes('w-full items-center justify-between pt-0.5'):
                                with ui.row().classes('items-center gap-1.5'):
                                    self.chk_combine_multi_files = ui.switch(
                                        'Merge multi-files into 1 single table',
                                        value=True
                                    ).props('dense').classes('text-xs font-semibold text-indigo-600 dark:text-indigo-400')
                                    with ui.badge('RECOMMENDED', color='emerald').props('rounded text-[9px] font-bold'):
                                        ui.tooltip('When selecting multiple partition parts (part-00000, part-00001, etc.), merge them into 1 unified table in DuckDB & AG Grid instead of multiple tables.')

                            ui.label('💡 Name this table here so tabs, SQL queries, and views use this clean name instead of raw system file hashes.').classes('text-[11px] text-gray-500 dark:text-gray-400')
                            ui.label('⚡ For large files (>500 MB), use the Local File / Folder Scanner on the right for instant 0-second memory-mapped loading without uploading.').classes('text-[11px] text-amber-500/90 font-medium')

                        # Explicit Upload Button
                        with ui.row().classes('w-full items-center justify-between mt-1'):
                            ui.button(
                                '🚀 Upload & Open in Excel Studio',
                                icon='cloud_upload',
                                on_click=self._trigger_upload_and_process
                            ).classes('modern-btn-primary text-xs font-bold px-4 py-2')

                            ui.button(
                                'Clear Staged',
                                icon='clear_all',
                                on_click=self._clear_staged_upload
                            ).props('flat dense text-gray-500').classes('text-xs')

                    # Right: Local Directory / Path Scanner
                    with ui.column().classes('w-full md:w-[440px] gap-2 justify-between'):
                        ui.label('OR IMPORT FROM LOCAL FILE / FOLDER').classes('text-[11px] font-bold text-gray-400 tracking-wider')
                        with ui.card().classes('w-full p-3 modern-card gap-2.5 h-full justify-center'):
                            with ui.row().classes('w-full items-center gap-2'):
                                self.txt_scan_path = ui.input(
                                    placeholder='Path to file or directory (e.g. /path/to/folder)...'
                                ).props('dense outlined rounded').classes('flex-1 text-xs')
                                self.txt_scan_alias = ui.input(
                                    placeholder='Alias (opt)...'
                                ).props('dense outlined rounded clearable').classes('w-28 text-xs font-mono')

                            with ui.row().classes('w-full items-center justify-between'):
                                self.chk_scan_combine = ui.switch(
                                    'Merge folder files into 1 table',
                                    value=True
                                ).props('dense').classes('text-xs font-semibold text-indigo-600 dark:text-indigo-400')
                                ui.button('Scan & Import', icon='folder_open', on_click=self._scan_and_load_path).classes('modern-btn-primary text-xs font-bold px-3 py-1.5')

                            ui.label('⚡ Instant zero-copy loading for huge files (GBs / 100M+ rows). Supports Windows (C:\\...) and Linux paths.').classes('text-[10px] text-amber-500/90 font-medium leading-tight')


            # Active Datasets Gallery
            with ui.column().classes('w-full gap-3 mt-2'):
                with ui.row().classes('w-full items-center justify-between'):
                    with ui.row().classes('items-center gap-2'):
                        ui.label('ACTIVE DATASETS IN MEMORY & DUCKDB').classes('text-[11px] font-bold text-gray-400 tracking-wider')
                        self.lbl_catalog_count = ui.badge('0 datasets', color='indigo').props('rounded').classes('text-[10px] font-bold')

                    ui.label('Click any dataset to switch focus, or remove unneeded tables.').classes('text-xs text-gray-400')

                # Container for cards
                self.container_dataset_cards = ui.element('div').classes('w-full grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 gap-3.5')
                self._render_cards_contents()

    def _trigger_upload_and_process(self):
        """Explicit action triggered by user to upload and process staged files."""
        if self.multi_uploader:
            self._update_status('Processing uploaded files...', 'warning')
            self.multi_uploader.run_method('upload')
            ui.notify('Processing selected files...', type='info')

    def _on_upload_files_added(self, e):
        """Auto-populate clean suggested table name when user drops/stages a file."""
        try:
            files = getattr(e, 'args', None) or []
            if files and isinstance(files, list):
                if len(files) > 1:
                    fnames = [f.get('name') if isinstance(f, dict) else str(f) for f in files]
                    stripped = [re.sub(r'(\.snappy)?\.(parquet|csv|tsv|xlsx|xls|jsonl|ndjson|json|gz)$', '', b, flags=re.I) for b in fnames]
                    common = os.path.commonprefix(stripped).strip('_- .')
                    if len(common) >= 3 and not common.lower().startswith(('part_0', 'part-0')):
                        suggested = sanitize_table_name(common)
                    else:
                        suggested = sanitize_table_name(f"{stripped[0]}_merged")
                    if self.txt_upload_table_name:
                        self.txt_upload_table_name.value = suggested
                    ui.notify(f"Staged {len(files)} files. Ready to merge into table '{suggested}'.", type='info')
                else:
                    first = files[0]
                    fname = first.get('name') if isinstance(first, dict) else str(first)
                    if fname and self.txt_upload_table_name:
                        suggested = sanitize_table_name(fname)
                        self.txt_upload_table_name.value = suggested
        except Exception as ex:
            print(f"Error suggesting upload name: {ex}")

    def _clear_staged_upload(self):
        """Clear both staged uploader and custom table name input."""
        if self.multi_uploader:
            try:
                self.multi_uploader.run_method('reset')
            except Exception:
                pass
        if self.txt_upload_table_name:
            self.txt_upload_table_name.value = ''

    def _render_cards_contents(self):
        """Render dataset gallery cards (single canonical view, deduplicated)."""
        if not self.container_dataset_cards:
            return

        self.container_dataset_cards.clear()

        count = len(self.datasets)
        if self.lbl_catalog_count:
            self.lbl_catalog_count.set_text(f"{count} dataset{'s' if count != 1 else ''}")

        # Update active dropdown options
        opts = {tbl: f"[{d['format']}] {d.get('display_name') or tbl} ({d['rows']:,} rows)" for tbl, d in self.datasets.items()}
        if self.cmb_active_dataset_select:
            self.cmb_active_dataset_select.set_options(opts)
            if self.active_table and self.active_table in self.datasets:
                if self.cmb_active_dataset_select.value != self.active_table:
                    self.cmb_active_dataset_select.value = self.active_table

        if not self.datasets:
            with self.container_dataset_cards:
                with ui.element('div').classes('col-span-full p-8 text-center modern-card'):
                    ui.icon('inventory_2', size='40px').classes('text-gray-300 dark:text-gray-600 mb-2')
                    ui.label('No datasets loaded in memory yet').classes('text-base font-bold text-gray-500')
                    ui.label('Select files above and click "Upload & Process", or click "Load Demo Pack".').classes('text-xs text-gray-400 mt-1')
            return

        with self.container_dataset_cards:
            for tbl_name, d in self.datasets.items():
                is_active = (tbl_name == self.active_table)
                card_cls = 'dataset-item dataset-item-active' if is_active else 'dataset-item'
                is_csv = (d['format'] == 'CSV')
                is_excel = (d['format'] == 'Excel')
                is_json = (d['format'] == 'JSON')
                badge_fmt_cls = 'badge-excel' if is_excel else ('badge-csv' if is_csv else ('badge-json' if is_json else 'badge-parquet'))

                is_multi = d.get('is_multi_file', False)
                file_count = len(d.get('file_paths', [])) if is_multi else 1
                fmt_badge_str = f"{d['format']} • {file_count} files" if is_multi else d['format']

                with ui.element('div').classes(f"{card_cls} flex flex-col justify-between gap-3 min-w-0 overflow-hidden"):
                    # Card Header
                    with ui.row().classes('w-full items-center justify-between min-w-0'):
                        with ui.row().classes('items-center gap-1.5 overflow-hidden flex-1 min-w-0 mr-1'):
                            ui.badge(fmt_badge_str).props('rounded').classes(f"{badge_fmt_cls} text-[10px] font-extrabold flex-shrink-0")
                            display_title = d.get('display_name') or tbl_name
                            ui.label(display_title).classes('font-bold text-xs truncate flex-1 min-w-0')
                            with ui.tooltip():
                                ui.label(f"Display Name: {display_title}")
                                ui.label(f"SQL Table: {tbl_name}")
                                if is_multi:
                                    ui.label(f"Unified table merged from {file_count} files")
                                else:
                                    ui.label(f"Original File: {d['file_name']}")


                        if is_active:
                            ui.badge('ACTIVE', color='emerald').props('rounded font-bold').classes('text-[10px] flex-shrink-0')
                        else:
                            ui.button(
                                'Activate',
                                on_click=lambda t=tbl_name: self.set_active_dataset(t)
                            ).props('dense flat outline rounded').classes('text-[10px] font-semibold text-indigo-500 flex-shrink-0')

                    # Card Middle: Dedicated SQL Table Identifier Box with Word Wrapping!
                    with ui.element('div').classes('w-full p-2.5 rounded-xl bg-gray-50/90 dark:bg-gray-900/80 border border-gray-200/70 dark:border-gray-800 flex flex-col gap-1 min-w-0 overflow-hidden'):
                        with ui.row().classes('w-full items-center justify-between text-[10px] text-gray-400 font-semibold'):
                            with ui.row().classes('items-center gap-1'):
                                ui.icon('table_chart', size='12px').classes('text-indigo-500')
                                ui.label('SQL TABLE')
                            ui.label(d['size_str']).classes('font-mono text-gray-500')

                        with ui.row().classes('w-full items-center justify-between gap-1 min-w-0'):
                            ui.label(tbl_name).classes('font-mono text-xs font-bold text-indigo-600 dark:text-indigo-400 break-all select-all flex-1')
                            with ui.button(icon='drive_file_rename_outline', on_click=lambda _, t=tbl_name: self.open_rename_dialog(t)).props('flat round dense size="xs"').classes('text-indigo-400 hover:text-indigo-600 flex-shrink-0'):
                                ui.tooltip(f"Rename SQL Table / Set Custom Alias (currently '{tbl_name}')")

                    # Card Bottom: Rows, Rename, and Remove buttons
                    with ui.row().classes('w-full items-center justify-between pt-1.5 border-t border-gray-100 dark:border-gray-800 text-xs'):
                        with ui.row().classes('items-center gap-1 text-xs text-gray-500'):
                            ui.label(f"{d['rows']:,} rows").classes('font-semibold text-indigo-600 dark:text-indigo-400')
                            ui.label('•')
                            ui.label(f"{d['cols']} cols")

                        with ui.row().classes('items-center gap-0.5'):
                            with ui.button(icon='drive_file_rename_outline', on_click=lambda _, t=tbl_name: self.open_rename_dialog(t)).props('flat round dense size="xs" text-indigo-400'):
                                ui.tooltip('Rename / Alias Table')
                            # Safe removal (deferred timer prevents slot deletion errors)
                            with ui.button(icon='delete_outline', on_click=lambda t=tbl_name: ui.timer(0.02, lambda: self.remove_dataset(t), once=True)).props('flat round dense size="xs" text-rose-400'):
                                ui.tooltip('Remove Dataset')

    # ==========================================
    # FILE INGESTION LOGIC (DEDUPLICATED & MULTI-FILE AWARE)
    # ==========================================
    async def _handle_multi_upload(self, e):
        """Handle batch file uploads from staging uploader, supporting unified multi-file merge."""
        async with self._upload_lock:
            temp_dir = Path("/tmp/data_uploads")
            temp_dir.mkdir(parents=True, exist_ok=True)

            files = getattr(e, 'files', [])
            if not files and hasattr(e, 'file'):
                files = [e.file]

            if not files:
                return

            self._update_status(f'Receiving {len(files)} file(s)...', 'warning')
            loaded_count = 0

            custom_alias = None
            if hasattr(self, 'txt_upload_table_name') and self.txt_upload_table_name and self.txt_upload_table_name.value:
                custom_alias = self.txt_upload_table_name.value.strip()

            saved_paths = []
            for idx, f_item in enumerate(files):
                filename = getattr(f_item, 'name', None) or getattr(f_item, 'filename', f'dataset_{idx+1}')
                dest_path = str(temp_dir / filename)
                try:
                    await f_item.save(dest_path)
                    saved_paths.append(dest_path)
                except Exception as ex:
                    print(f"Upload error saving {filename}: {ex}")
                    ui.notify(f"Error saving {filename}: {str(ex)}", type='negative')

            if not saved_paths:
                self._update_status('Ready', 'positive')
                return

            combine = True
            if hasattr(self, 'chk_combine_multi_files') and self.chk_combine_multi_files is not None:
                combine = bool(self.chk_combine_multi_files.value)

            if combine and len(saved_paths) > 1:
                self._update_status(f'Merging {len(saved_paths)} files into single unified table...', 'warning')
                try:
                    await run.io_bound(self.load_dataset_files, saved_paths, custom_table_name=custom_alias)
                    loaded_count = 1
                except Exception as ex:
                    print(f"Error merging multi-file upload: {ex}")
                    ui.notify(f"Error combining files into single table: {str(ex)}", type='negative')
            else:
                for idx, dest_path in enumerate(saved_paths):
                    fname = os.path.basename(dest_path)
                    target_alias = None
                    if custom_alias:
                        target_alias = custom_alias if len(saved_paths) == 1 else f"{custom_alias}_{idx+1}"
                    self._update_status(f'Ingesting {fname} into DuckDB & registry...', 'warning')
                    try:
                        await run.io_bound(self.load_dataset_file, dest_path, custom_table_name=target_alias)
                        loaded_count += 1
                    except Exception as ex:
                        print(f"Upload error for {fname}: {ex}")
                        ui.notify(f"Error loading {fname}: {str(ex)}", type='negative')

            if hasattr(self, 'txt_upload_table_name') and self.txt_upload_table_name:
                self.txt_upload_table_name.value = ''

            # Clean staged uploader queue after ingestion so staged files are cleared
            try:
                self.multi_uploader.run_method('reset')
            except Exception:
                pass

            self._update_status('Ready', 'positive')
            if loaded_count > 0:
                if combine and len(saved_paths) > 1:
                    ui.notify(f"Successfully merged {len(saved_paths)} files into single unified table!", type='positive')
                else:
                    ui.notify(f"Successfully imported {loaded_count} dataset(s) into memory & DuckDB!", type='positive')
                # Navigate straight to Excel++ Studio so the user sees their meaningful table immediately!
                self.navigate_to('explorer')

    def _scan_and_load_path(self):
        """Scan a path (either a single file or a folder of parquet/csv files)."""
        raw_path = self.txt_scan_path.value
        if not raw_path or not raw_path.strip():
            ui.notify('Please provide a file or folder path', type='warning')
            return

        normalized = normalize_file_path(raw_path.strip())
        p = Path(normalized)
        if not p.exists():
            ui.notify(f'Path does not exist: {raw_path}', type='negative')
            return

        valid_exts = ('.parquet', '.pq', '.snappy.parquet', '.csv', '.tsv', '.csv.gz', '.xlsx', '.xls', '.json', '.jsonl', '.ndjson')

        custom_alias = None
        if hasattr(self, 'txt_scan_alias') and self.txt_scan_alias and self.txt_scan_alias.value:
            custom_alias = self.txt_scan_alias.value.strip()

        if p.is_file():
            if not p.name.lower().endswith(valid_exts):
                ui.notify('Supported formats are .parquet, .csv, .json, and .xlsx', type='warning')
                return
            self.load_dataset_file(str(p), custom_table_name=custom_alias)
            if hasattr(self, 'txt_scan_alias') and self.txt_scan_alias:
                self.txt_scan_alias.value = ''
            ui.notify(f"Loaded '{p.name}'", type='positive')
            self.navigate_to('explorer')
        elif p.is_dir():
            files = [
                f for f in p.glob("*.*")
                if f.name.lower().endswith(valid_exts)
            ]
            if not files:
                ui.notify(f'No .parquet, .csv, or .xlsx files found in {p}', type='warning')
                return

            combine = True
            if hasattr(self, 'chk_scan_combine') and self.chk_scan_combine is not None:
                combine = bool(self.chk_scan_combine.value)

            if combine and len(files) > 1:
                parquet_files = [str(f) for f in files if f.name.lower().endswith(('.parquet', '.pq', '.snappy.parquet'))]
                csv_files = [str(f) for f in files if f.name.lower().endswith(('.csv', '.tsv', '.csv.gz'))]
                excel_files = [str(f) for f in files if f.name.lower().endswith(('.xlsx', '.xls'))]
                json_files = [str(f) for f in files if f.name.lower().endswith(('.json', '.jsonl', '.ndjson'))]

                groups_to_load = []
                if parquet_files:
                    groups_to_load.append(parquet_files)
                if csv_files:
                    groups_to_load.append(csv_files)
                if excel_files:
                    groups_to_load.append(excel_files)
                if json_files:
                    groups_to_load.append(json_files)

                for group in groups_to_load:
                    tbl_alias = custom_alias
                    if not tbl_alias and len(groups_to_load) > 1:
                        tbl_alias = f"{p.name}_{Path(group[0]).suffix.strip('.')}"
                    elif not tbl_alias:
                        tbl_alias = p.name
                    self.load_dataset_files(group, custom_table_name=tbl_alias)

                ui.notify(f"Combined {len(files)} files into unified dataset '{custom_alias or p.name}'", type='positive')
                self.navigate_to('explorer')
            else:
                loaded_count = 0
                for f in sorted(files):
                    try:
                        self.load_dataset_file(str(f))
                        loaded_count += 1
                    except Exception as ex:
                        print(f"Error loading {f}: {ex}")

                ui.notify(f"Imported {loaded_count} datasets from directory", type='positive')
                if loaded_count > 0:
                    self.navigate_to('explorer')

    def load_dataset_files(self, file_paths: list[str], custom_table_name: Optional[str] = None):
        """Extract metadata, load data, register into DuckDB and Dataset registry for multiple files merged into 1 table."""
        if not file_paths:
            return
        if len(file_paths) == 1:
            return self.load_dataset_file(file_paths[0], custom_table_name=custom_table_name)

        normalized_paths = [normalize_file_path(p) for p in file_paths]
        resolved_paths = [str(Path(p).resolve()) for p in normalized_paths]
        resolved_paths = [p for p in resolved_paths if os.path.exists(p)]
        if not resolved_paths:
            raise FileNotFoundError("None of the specified files exist on disk.")

        first_fname = os.path.basename(resolved_paths[0])
        is_excel = first_fname.lower().endswith(('.xlsx', '.xls'))
        is_csv = first_fname.lower().endswith(('.csv', '.tsv', '.csv.gz'))
        is_json = first_fname.lower().endswith(('.json', '.jsonl', '.ndjson'))
        fmt_name = "Excel" if is_excel else ("CSV" if is_csv else ("JSON" if is_json else "Parquet"))

        # Determine table name and display name
        if custom_table_name and custom_table_name.strip():
            base_tbl = sanitize_table_name(custom_table_name.strip())
            display_title = custom_table_name.strip()
        else:
            basenames = [os.path.basename(p) for p in resolved_paths]
            stripped = [re.sub(r'(\.snappy)?\.(parquet|csv|tsv|xlsx|xls|jsonl|ndjson|json|gz)$', '', b, flags=re.I) for b in basenames]
            common = os.path.commonprefix(stripped).strip('_- .')

            parent_name = Path(resolved_paths[0]).parent.name
            if len(common) >= 3 and not common.lower().startswith(('part_0', 'part-0')):
                base_tbl = sanitize_table_name(common)
                display_title = common
            elif parent_name and parent_name not in ('data_uploads', 'tmp', 'temp'):
                base_tbl = sanitize_table_name(parent_name)
                display_title = parent_name
            else:
                base_tbl = sanitize_table_name(f"{stripped[0]}_merged")
                display_title = f"{stripped[0]} (merged)"

        display_name = f"{display_title} ({len(resolved_paths)} files)"

        # Airtight Deduplication
        existing_key = None
        for k, d in self.datasets.items():
            if d.get('file_paths') == resolved_paths or d.get('table_name') == base_tbl:
                existing_key = k
                break

        if existing_key and not custom_table_name:
            tbl_name = existing_key
        else:
            tbl_name = base_tbl
            counter = 2
            while (tbl_name in self.datasets and tbl_name != existing_key) or tbl_name == 'parquet_data':
                tbl_name = f"{base_tbl}_{counter}"
                counter += 1

        if existing_key and existing_key != tbl_name:
            self.session.query_engine.unregister_table(existing_key)
            self.datasets.pop(existing_key, None)
            GLOBAL_DATASETS.pop(existing_key, None)

        engine = ParquetEngine()
        metadata = engine.extract_multi_file_metadata(resolved_paths)

        sz = metadata.file_size_bytes
        if sz >= 1024 * 1024 * 1024:
            sz_str = f"{sz / (1024 * 1024 * 1024):.2f} GB"
        elif sz >= 1024 * 1024:
            sz_str = f"{sz / (1024 * 1024):.1f} MB"
        elif sz >= 1024:
            sz_str = f"{sz / 1024:.1f} KB"
        else:
            sz_str = f"{sz} B"

        if metadata.num_rows > 150000:
            engine.load_lazy(resolved_paths)
            df = engine.load_chunk(offset=0, limit=1000, file_path=resolved_paths).data
        else:
            df = engine.load_full(resolved_paths)

        if is_excel:
            if df is not None and len(df) > 0:
                self.session.query_engine.register_table(tbl_name, df)
        else:
            self.session.query_engine.register_file_view(
                tbl_name, resolved_paths, preview_df=df, total_rows=metadata.num_rows
            )

        self.datasets[tbl_name] = {
            'table_name': tbl_name,
            'display_name': display_name,
            'file_name': f"{len(resolved_paths)} files ({Path(resolved_paths[0]).name} ...)",
            'file_path': resolved_paths[0],
            'file_paths': resolved_paths,
            'is_multi_file': True,
            'format': fmt_name,
            'metadata': metadata,
            'df': df,
            'size_str': sz_str,
            'rows': metadata.num_rows,
            'cols': metadata.num_columns,
            'groups': metadata.num_row_groups,
            'memory_mb': max(metadata.estimated_memory_bytes // (1024 * 1024), 1)
        }
        GLOBAL_DATASETS[tbl_name] = self.datasets[tbl_name]

        if self.active_table is None or self.active_table not in self.datasets or custom_table_name:
            self.set_active_dataset(tbl_name)
        else:
            self._render_cards_contents()
            self._render_workbook_tabs()
            self._update_sql_tables_bar()

        save_catalog_registry(self.datasets)
        self._log_perf(f"Registered multi-file {fmt_name} table '{tbl_name}' from {len(resolved_paths)} files ({metadata.num_rows:,} rows)")


    def _load_sample_pack(self):
        """One-click load the multi-file demo pack (Parquet + CSV)."""
        paths_to_load = []
        if SAMPLE_PARQUET_PATH and os.path.exists(SAMPLE_PARQUET_PATH):
            paths_to_load.append(SAMPLE_PARQUET_PATH)

        if SAMPLE_DIR_PATH:
            sample_dir = Path(SAMPLE_DIR_PATH)
            if sample_dir.exists():
                paths_to_load.extend([str(f) for f in sorted(sample_dir.glob("*.parquet"))])
                paths_to_load.extend([str(f) for f in sorted(sample_dir.glob("*.csv"))])

        if not paths_to_load:
            ui.notify('Sample datasets not found on disk', type='warning')
            return

        self._update_status('Loading demo datasets...', 'warning')
        loaded = 0
        for p in paths_to_load:
            try:
                self.load_dataset_file(p)
                loaded += 1
            except Exception as ex:
                print(f"Error loading sample {p}: {ex}")

        ui.notify(f"Loaded {loaded} demo datasets (Parquet + CSV)!", type='positive')
        self._update_status('Ready', 'positive')

    def load_dataset_file(self, file_path: str, custom_table_name: Optional[str] = None):
        """Extract metadata, load data, register into DuckDB and Dataset registry (Parquet, CSV & Excel)."""
        file_path = normalize_file_path(file_path)
        file_path = str(Path(file_path).resolve())
        fname = os.path.basename(file_path)
        is_excel = fname.lower().endswith(('.xlsx', '.xls'))
        is_csv = fname.lower().endswith(('.csv', '.tsv', '.csv.gz'))
        is_json = fname.lower().endswith(('.json', '.jsonl', '.ndjson'))
        fmt_name = "Excel" if is_excel else ("CSV" if is_csv else ("JSON" if is_json else "Parquet"))

        # 1. Base table name and display name
        if custom_table_name and custom_table_name.strip():
            base_tbl = sanitize_table_name(custom_table_name.strip())
            display_name = custom_table_name.strip()
        else:
            base_tbl = sanitize_table_name(fname)
            display_name = base_tbl

        # 2. Airtight Deduplication: Check if a dataset with this filename or path is already registered
        existing_key = None
        for k, d in self.datasets.items():
            if d['file_name'].lower() == fname.lower() or d['file_path'] == file_path:
                existing_key = k
                break

        if existing_key and not custom_table_name:
            tbl_name = existing_key
        else:
            tbl_name = base_tbl
            counter = 2
            while (tbl_name in self.datasets and tbl_name != existing_key) or tbl_name == 'parquet_data':
                tbl_name = f"{base_tbl}_{counter}"
                counter += 1

        # If re-aliasing an existing file with a new custom name
        if existing_key and existing_key != tbl_name:
            self.session.query_engine.unregister_table(existing_key)
            self.datasets.pop(existing_key, None)
            GLOBAL_DATASETS.pop(existing_key, None)

        engine = ParquetEngine()
        metadata = engine.extract_metadata(file_path)

        # File size formatting (supporting GB, MB, KB, B)
        sz = metadata.file_size_bytes
        if sz >= 1024 * 1024 * 1024:
            sz_str = f"{sz / (1024 * 1024 * 1024):.2f} GB"
        elif sz >= 1024 * 1024:
            sz_str = f"{sz / (1024 * 1024):.1f} MB"
        elif sz >= 1024:
            sz_str = f"{sz / 1024:.1f} KB"
        else:
            sz_str = f"{sz} B"

        # Load data (Lazy chunk preview for > 150k rows, Full for smaller)
        if metadata.num_rows > 150000:
            engine.load_lazy(file_path)
            df = engine.load_chunk(offset=0, limit=1000, file_path=file_path).data
        else:
            df = engine.load_full(file_path)

        # Register in DuckDB with clean table name (Parquet/CSV as native views for lightning speed on full data)
        if is_excel:
            if df is not None and len(df) > 0:
                self.session.query_engine.register_table(tbl_name, df)
        else:
            self.session.query_engine.register_file_view(
                tbl_name, file_path, preview_df=df, total_rows=metadata.num_rows
            )

        # Store in registry
        self.datasets[tbl_name] = {
            'table_name': tbl_name,
            'display_name': display_name,
            'file_name': fname,
            'file_path': file_path,
            'format': fmt_name,
            'metadata': metadata,
            'df': df,
            'size_str': sz_str,
            'rows': metadata.num_rows,
            'cols': metadata.num_columns,
            'groups': metadata.num_row_groups,
            'memory_mb': max(metadata.estimated_memory_bytes // (1024 * 1024), 1)
        }
        GLOBAL_DATASETS[tbl_name] = self.datasets[tbl_name]

        # If no active table or custom table name was explicitly provided, make this active
        if self.active_table is None or self.active_table not in self.datasets or custom_table_name:
            self.set_active_dataset(tbl_name)
        else:
            self._render_cards_contents()
            self._render_workbook_tabs()
            self._update_sql_tables_bar()

        save_catalog_registry(self.datasets)
        self._log_perf(f"Registered {fmt_name} table '{tbl_name}' (alias '{display_name}') from '{fname}' ({metadata.num_rows:,} rows)")

    def set_active_dataset(self, tbl_name: str, silent: bool = False):
        """Set a dataset as the active focus across all tabs and pages."""
        if not tbl_name or tbl_name not in self.datasets:
            return
        if self._is_updating_dataset:
            return
        self._is_updating_dataset = True
        try:
            self.active_table = tbl_name
            d = self.datasets[tbl_name]

            # Register active table as 'parquet_data' for backward compatibility with queries
            if d['format'] == 'Excel':
                if d['df'] is not None and len(d['df']) > 0:
                    self.session.query_engine.register_table('parquet_data', d['df'])
            else:
                target_paths = d.get('file_paths') if d.get('is_multi_file') else d['file_path']
                self.session.query_engine.register_file_view(
                    'parquet_data', target_paths, preview_df=d['df'], total_rows=d['rows']
                )

            # Update Top Header
            if self.lbl_header_rows:
                self.lbl_header_rows.set_text(f"{d['rows']:,} rows")
                self.lbl_header_cols.set_text(f"{d['cols']} cols")
                self.lbl_header_size.set_text(d['size_str'])

            # Update Formula bar default text and badges
            if self.txt_formula_bar:
                self.txt_formula_bar.value = f"SELECT * FROM {tbl_name} LIMIT 1000;"
            if self.badge_formula_rows:
                self.badge_formula_rows.set_text(f"{min(1000, d['rows']):,} / {d['rows']:,} rows")
            if self.badge_formula_latency:
                self.badge_formula_latency.set_text("⚡ 0.0 ms")

            # Reset selected columns to all columns in current dataset
            if d['df'] is not None:
                self.selected_columns = set(d['df'].columns)

            # Refresh all views
            self._render_workbook_tabs()
            self._update_drawer_column_list()
            self._render_cards_contents()
            self._render_grid_contents()
            self._update_data_table()
            self._update_schema_tab()
            self._update_row_groups_tab()
            self._update_dropdown_columns()
            self._update_sql_tables_bar()

            if not silent:
                try:
                    display_title = d.get('display_name') or d['file_name']
                    ui.notify(f"Active sheet: '{display_title}' ({d['format']})", type='info')
                except Exception:
                    pass
        finally:
            self._is_updating_dataset = False

    def remove_dataset(self, tbl_name: str):
        """Safely remove a dataset from registry and unregister from DuckDB."""
        if tbl_name in self.datasets:
            fname = self.datasets[tbl_name]['file_name']
            self.session.query_engine.unregister_table(tbl_name)
            del self.datasets[tbl_name]
            GLOBAL_DATASETS.pop(tbl_name, None)
            save_catalog_registry(self.datasets)

            if self.active_table == tbl_name:
                self.active_table = next(iter(self.datasets.keys())) if self.datasets else None
                if self.active_table:
                    self.set_active_dataset(self.active_table)
                else:
                    self._reset_active_views()

            self._render_workbook_tabs()
            self._update_drawer_column_list()
            self._render_cards_contents()
            self._render_grid_contents()
            self._update_sql_tables_bar()
            try:
                ui.notify(f"Removed '{fname}'", type='info')
            except Exception:
                pass

    def rename_dataset(self, old_name: str, new_name_raw: str) -> bool:
        """Rename an active dataset in memory, GLOBAL_DATASETS, and DuckDB."""
        if not old_name or old_name not in self.datasets:
            try:
                ui.notify(f"Dataset '{old_name}' not found", type='warning')
            except Exception:
                pass
            return False

        new_name = sanitize_table_name(new_name_raw)
        if not new_name:
            try:
                ui.notify("Invalid table name. Must contain alphanumeric characters.", type='warning')
            except Exception:
                pass
            return False

        if new_name == old_name:
            try:
                ui.notify("Table name unchanged.", type='info')
            except Exception:
                pass
            return True

        if new_name in self.datasets and new_name != old_name:
            try:
                ui.notify(f"Table name '{new_name}' already exists. Choose a unique name.", type='warning')
            except Exception:
                pass
            return False

        d = self.datasets.pop(old_name)
        GLOBAL_DATASETS.pop(old_name, None)

        d['table_name'] = new_name
        d['display_name'] = new_name_raw.strip()

        self.datasets[new_name] = d
        GLOBAL_DATASETS[new_name] = d

        # DuckDB registration update
        try:
            self.session.query_engine.unregister_table(old_name)
            if d.get('format') == 'Excel':
                if d.get('df') is not None and len(d['df']) > 0:
                    self.session.query_engine.register_table(new_name, d['df'])
            else:
                file_path = d.get('file_path')
                if file_path and os.path.exists(file_path):
                    self.session.query_engine.register_file_view(
                        new_name, file_path, preview_df=d.get('df'), total_rows=d.get('rows')
                    )
                elif d.get('df') is not None and len(d['df']) > 0:
                    self.session.query_engine.register_table(new_name, d['df'])
        except Exception as ex:
            print(f"Error updating DuckDB table registration: {ex}")

        save_catalog_registry(self.datasets)

        # If it was the active table, update active table reference and formula bar
        if self.active_table == old_name:
            self.active_table = new_name
            if self.txt_formula_bar and self.txt_formula_bar.value:
                cur_sql = self.txt_formula_bar.value
                updated_sql = re.sub(r'\b' + re.escape(old_name) + r'\b', new_name, cur_sql)
                if updated_sql == cur_sql and old_name in cur_sql:
                    updated_sql = cur_sql.replace(old_name, new_name)
                self.txt_formula_bar.value = updated_sql

        self._render_cards_contents()
        self._render_workbook_tabs()
        self._update_sql_tables_bar()
        self._render_grid_contents()
        self._update_status('Ready', 'positive')
        try:
            ui.notify(f"Table renamed to '{new_name}' in DuckDB and memory!", type='positive')
        except Exception:
            pass
        return True

    def open_rename_dialog(self, table_name: Optional[str] = None):
        """Open modal dialog to rename a dataset and its DuckDB SQL table identifier."""
        tbl = table_name or self.active_table
        if not tbl or tbl not in self.datasets:
            try:
                ui.notify('No dataset selected to rename', type='warning')
            except Exception:
                pass
            return

        dataset = self.datasets[tbl]
        orig_filename = dataset['file_name']
        current_name = dataset['table_name']

        with ui.dialog() as dlg, ui.card().classes('p-6 modern-card gap-4 min-w-[380px] max-w-[500px] border border-gray-200 dark:border-gray-800 shadow-2xl'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.row().classes('items-center gap-2'):
                    ui.icon('drive_file_rename_outline', size='22px').classes('text-indigo-500')
                    ui.label('Rename SQL Table / Set Alias').classes('text-base font-bold')
                ui.button(icon='close', on_click=dlg.close).props('flat round dense size="sm"').classes('text-gray-400')

            with ui.column().classes('w-full gap-1.5 text-xs bg-gray-50 dark:bg-gray-900/60 p-3 rounded-lg border border-gray-200 dark:border-gray-800'):
                with ui.row().classes('items-center gap-1'):
                    ui.label('Original File:').classes('text-gray-400 font-semibold')
                    ui.label(orig_filename).classes('font-mono text-gray-700 dark:text-gray-300 truncate max-w-[300px]')
                with ui.row().classes('items-center gap-1'):
                    ui.label('Current SQL Table:').classes('text-gray-400 font-semibold')
                    ui.badge(current_name, color='indigo').props('outline rounded font-mono text-[10px]')

            txt_new_name = ui.input(
                label='New Table Name / Alias',
                value=current_name
            ).props('dense outlined rounded autofocus').classes('w-full text-xs font-mono')

            # Generate smart suggestions from filename
            suggested = []
            stem = Path(orig_filename).stem.split('.')[0]
            clean_stem = re.sub(r'[^a-zA-Z0-9_]', '_', stem).strip('_').lower()
            if clean_stem and clean_stem != current_name and clean_stem not in suggested:
                suggested.append(clean_stem)

            # Strip long hex uuid hashes if present
            no_hash = re.sub(r'[0-9a-fA-F]{12,}', '', orig_filename)
            clean_no_hash = sanitize_table_name(no_hash)
            if clean_no_hash and clean_no_hash != current_name and clean_no_hash not in suggested:
                suggested.append(clean_no_hash)

            if suggested:
                with ui.column().classes('w-full gap-1'):
                    ui.label('Suggestions:').classes('text-[10px] text-gray-400 font-bold')
                    with ui.row().classes('w-full items-center gap-1.5 flex-wrap'):
                        for s in suggested[:3]:
                            def _make_setter(val):
                                return lambda _: setattr(txt_new_name, 'value', val)
                            ui.badge(s, color='purple').props('outline rounded cursor-pointer').classes('text-[10px] hover:bg-purple-100 dark:hover:bg-purple-950/50').on('click', _make_setter(s))

            def _apply_rename():
                new_val = txt_new_name.value
                if not new_val or not new_val.strip():
                    ui.notify('Please provide a valid table name', type='warning')
                    return
                success = self.rename_dataset(tbl, new_val)
                if success:
                    dlg.close()

            with ui.row().classes('w-full items-center justify-end gap-2 mt-2'):
                ui.button('Cancel', on_click=dlg.close).props('flat text-gray-400').classes('text-xs')
                ui.button('Save & Apply', icon='check', on_click=_apply_rename).classes('modern-btn-primary text-xs font-bold')

            txt_new_name.on('keydown.enter', _apply_rename)

        dlg.open()

    def _clear_all_datasets(self):
        """Clear all loaded datasets."""
        self.datasets.clear()
        self.active_table = None
        self.session.query_engine.reset()
        if self.multi_uploader:
            try:
                self.multi_uploader.run_method('reset')
            except Exception:
                pass
        self._reset_active_views()
        self._render_workbook_tabs()
        self._update_drawer_column_list()
        self._render_cards_contents()
        self._render_grid_contents()
        self._update_sql_tables_bar()
        try:
            ui.notify('All datasets cleared', type='info')
        except Exception:
            pass

    def _reset_active_views(self):
        """Reset views when no dataset is active."""
        if self.lbl_header_rows:
            self.lbl_header_rows.set_text('0 rows')
            self.lbl_header_cols.set_text('0 cols')
            self.lbl_header_size.set_text('0 B')
        if self.container_grid_box:
            self.container_grid_box.clear()
        if self.txt_formula_bar:
            self.txt_formula_bar.value = ''
        if self.badge_formula_rows:
            self.badge_formula_rows.set_text('0 rows')
        if self.badge_formula_latency:
            self.badge_formula_latency.set_text('⚡ 0.0 ms')
        if self.lbl_selected_cell_info:
            self.lbl_selected_cell_info.set_text('No cell selected')
        if self.datatable:
            self.datatable.rows = []
            self.datatable.columns = []
            self.datatable.update()
        if self.table_schema:
            self.table_schema.rows = []
            self.table_schema.update()
        if self.container_row_groups:
            self.container_row_groups.clear()

    # ==========================================
    # PAGE 2: EXCEL++ STUDIO & DATA EXPLORER
    # ==========================================
    def _render_explorer_page(self):
        """Full-screen Excel++ Studio with multi-file workbook sheet tabs, SQL formula bar, and virtualized AG Grid."""
        with ui.card().classes('w-full p-4 modern-card gap-3'):
            # 1. Top Multi-File Workbook Sheet Tabs
            self.container_workbook_tabs = ui.row().classes('w-full items-center gap-2 overflow-x-auto pb-1 border-b border-gray-200 dark:border-gray-800')
            self._render_workbook_tabs()

            # 2. Interactive SQL Formula Bar (fx)
            with ui.element('div').classes('formula-bar-box w-full p-2 flex items-center gap-2 flex-wrap lg:flex-nowrap'):
                # Formula 'fx' Indicator Icon
                with ui.element('div').classes('w-7 h-7 rounded-lg bg-indigo-500/10 dark:bg-indigo-500/20 border border-indigo-500/30 flex items-center justify-center flex-shrink-0 shadow-sm'):
                    ui.label('fx').classes('text-sm font-black font-serif italic text-indigo-500 select-none')

                # Formula Input Bar (Single-line interactive query)
                init_val = f"SELECT * FROM {self.active_table} LIMIT 1000;" if self.active_table else "SELECT * FROM active_table LIMIT 1000;"
                self.txt_formula_bar = ui.input(
                    value=init_val,
                    placeholder='Type SQL: e.g. SELECT * FROM fact_data WHERE amount > 100 ORDER BY date DESC LIMIT 500;'
                ).props('dense outlined rounded clearable').classes('flex-1 min-w-[280px] font-mono text-xs')
                self.txt_formula_bar.on('keydown.enter', self._run_formula_query)

                # Action Buttons
                with ui.row().classes('items-center gap-1.5 flex-shrink-0'):
                    ui.button('Run', icon='play_arrow', on_click=self._run_formula_query).classes('modern-btn-primary text-xs px-3 py-1 font-bold')
                    with ui.button(icon='restart_alt', on_click=self._reset_formula_query).props('flat round dense text-gray-400'):
                        ui.tooltip('Reset to SELECT * for active sheet')

                # Latency & Rows Badges
                with ui.row().classes('items-center gap-1.5 flex-shrink-0'):
                    self.badge_formula_rows = ui.badge('0 rows', color='indigo').props('rounded outline').classes('text-[11px] font-mono')
                    self.badge_formula_latency = ui.badge('⚡ 0.0 ms', color='emerald').props('rounded outline').classes('text-[11px] font-mono')

                # Active Cell Info Chip
                self.lbl_selected_cell_info = ui.badge('Click cell to inspect', color='gray').props('rounded outline').classes('text-[11px] font-mono text-gray-400 hidden xl:inline-flex')

                # Copy Dropdown Menu
                with ui.button('Copy', icon='content_copy').props('dense flat outline rounded text-xs'):
                    with ui.menu():
                        ui.menu_item('📋 Copy Active Cell Value', on_click=self._copy_active_cell)
                        ui.menu_item('📑 Copy Row (TSV for Excel)', on_click=self._copy_active_row_tsv)
                        ui.menu_item('📦 Copy Row (JSON)', on_click=self._copy_active_row_json)
                        ui.menu_item('🏷️ Copy Column Headers', on_click=self._copy_column_names)
                        ui.menu_item('⚡ Copy Formula Query', on_click=self._copy_formula_query)

                # View & Tool Actions
                with ui.row().classes('items-center gap-1 flex-shrink-0'):
                    # Density Toggle
                    self.btn_compact_toggle = ui.button('Compact', icon='density_small', on_click=self._toggle_compact_mode).props('dense flat outline rounded text-xs')
                    with self.btn_compact_toggle:
                        ui.tooltip('Toggle between compact spreadsheet view and comfortable view')

                    # Open in Separate Window (Multi-Window Route)
                    with ui.button(icon='open_in_new', on_click=self._popout_active_sheet).props('dense flat outline rounded text-xs text-indigo-400'):
                        ui.tooltip('Open active sheet in a separate browser window (for dual monitor / side-by-side view)')

                    # Rename Active Table / Alias
                    with ui.button(icon='drive_file_rename_outline', on_click=lambda: self.open_rename_dialog()).props('dense flat outline rounded text-xs text-indigo-400'):
                        ui.tooltip('Rename Active Table / Set Custom Alias')

                    # Right Drawer (Columns Projection) Toggle
                    self.btn_gear_columns = ui.button(icon='settings', on_click=lambda: self.right_drawer.toggle()).props('dense flat outline rounded text-xs text-gray-400 hover:text-indigo-400')
                    with self.btn_gear_columns:
                        ui.tooltip('Columns & Projection Manager (select/filter visible columns)')

            # 3. Full Screen High-Performance Virtualized AG Grid Container
            self.container_grid_box = ui.column().classes('w-full flex-1 min-h-[580px]')
            self._render_grid_contents()

    def _render_workbook_tabs(self):
        """Render Excel-like workbook sheet tabs for all loaded datasets."""
        if not self.container_workbook_tabs:
            return

        self.container_workbook_tabs.clear()
        with self.container_workbook_tabs:
            if not self.datasets:
                with ui.row().classes('items-center gap-2 py-1 text-xs text-gray-400'):
                    ui.icon('info', size='16px')
                    ui.label('No datasets open. Upload files in the Data Catalog to open sheets.')
                return

            for tbl_name, d in list(self.datasets.items()):
                is_active = (tbl_name == self.active_table)
                badge_fmt_cls = 'badge-excel' if d['format'] == 'Excel' else ('badge-csv' if d['format'] == 'CSV' else 'badge-parquet')
                tab_cls = 'sheet-tab sheet-tab-active' if is_active else 'sheet-tab'

                with ui.element('div').classes(tab_cls) as tab:
                    ui.badge(d['format']).props('rounded').classes(f"{badge_fmt_cls} text-[9px] font-extrabold")

                    tab_title = d.get('display_name') or tbl_name
                    tab_display = tab_title[:20] + "..." if len(tab_title) > 22 else tab_title
                    ui.label(tab_display).classes('text-xs font-mono font-medium')

                    with ui.tooltip():
                        ui.label(f"Sheet: {tab_title}")
                        ui.label(f"SQL Table: {tbl_name}")
                        ui.label(f"Original File: {d['file_name']}")

                    ui.badge(f"{d['rows']:,}", color='gray').props('rounded outline').classes('text-[9px] font-mono')

                    with ui.button(icon='edit', on_click=lambda _, t=tbl_name: self.open_rename_dialog(t)).props('flat round dense size="xs"').classes('text-gray-400 hover:text-indigo-400'):
                        ui.tooltip(f"Rename table '{tab_title}' (SQL: {tbl_name})")

                    with ui.button(icon='open_in_new', on_click=lambda _, t=tbl_name: ui.run_javascript(f"window.open('/sheet/{t}', '_blank')")).props('flat round dense size="xs"').classes('text-gray-400 hover:text-indigo-400'):
                        ui.tooltip(f"Pop out '{tab_title}' into separate browser window")

                    with ui.button(icon='close', on_click=lambda _, t=tbl_name: self.remove_dataset(t)).props('flat round dense size="xs"').classes('text-gray-400 hover:text-rose-400'):
                        ui.tooltip(f"Close '{tab_title}'")

                    tab.on('click', lambda _, t=tbl_name: self.set_active_dataset(t))

            # Add File Button Tab
            with ui.button('+ Add File', icon='upload_file', on_click=lambda: self.navigate_to('catalog')).props('flat dense size="sm"').classes('text-xs font-semibold text-indigo-400 ml-2'):
                ui.tooltip('Upload additional files to open more sheets')

    def _render_grid_contents(self, query_df: Optional[pl.DataFrame] = None):
        """Render high-performance AG Grid inside container_grid_box."""
        if not self.container_grid_box:
            return

        self.container_grid_box.clear()
        df = query_df if query_df is not None else self.current_df

        with self.container_grid_box:
            if df is None or len(df) == 0:
                with ui.column().classes('w-full h-80 items-center justify-center gap-3 modern-card'):
                    ui.icon('table_view', size='48px').classes('text-gray-400')
                    ui.label('No data to display').classes('text-base font-bold text-gray-400')
                    ui.label('Import a Parquet, CSV, or Excel file in the Data Catalog, or run a valid query.').classes('text-xs text-gray-500')
                return

            col_defs = []
            for col in df.columns:
                dt = str(df.schema.get(col, '')).lower()
                is_numeric = any(n in dt for n in ('int', 'float', 'decimal', 'numeric'))
                is_date = any(d in dt for d in ('date', 'time'))
                col_def = {
                    'field': col,
                    'headerName': col,
                    'sortable': True,
                    'filter': 'agNumberColumnFilter' if is_numeric else ('agDateColumnFilter' if is_date else 'agTextColumnFilter'),
                    'floatingFilter': True,
                    'resizable': True,
                    'minWidth': 110,
                }
                if is_numeric:
                    col_def['type'] = 'numericColumn'
                if col in self.pinned_columns:
                    col_def['pinned'] = self.pinned_columns[col]
                col_defs.append(col_def)

            options = {
                'suppressContextMenu': True,
                'defaultColDef': {
                    'sortable': True,
                    'filter': True,
                    'floatingFilter': True,
                    'resizable': True,
                    'minWidth': 110,
                },
                'columnDefs': col_defs,
                'rowSelection': 'single',
                'enableCellTextSelection': True,
                'ensureDomOrder': True,
                'pagination': True,
                'paginationPageSize': 50,
                'rowHeight': 28 if self.compact_mode else 36,
                'headerHeight': 32 if self.compact_mode else 40,
                'floatingFiltersHeight': 28 if self.compact_mode else 36,
            }

            # Excel++ Full Right-Click Context Menu
            with ui.context_menu().classes('p-1 rounded-xl shadow-2xl modern-card border border-gray-200 dark:border-gray-800 text-xs min-w-[240px]') as self.ctx_menu:
                with ui.element('div').classes('px-3 py-1.5 border-b border-gray-100 dark:border-gray-800'):
                    self.lbl_ctx_cell_info = ui.label('Excel++ Context Menu').classes('font-bold text-[11px] font-mono text-indigo-400 truncate')

                # Group 1: Clipboard & Notebook Exports
                with ui.column().classes('w-full gap-0.5 py-1'):
                    ui.menu_item('📋 Copy Cell Value', on_click=self._copy_active_cell).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('🏷️ Copy Column Name', on_click=self._copy_context_column_name).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('📑 Copy Row (TSV for Excel)', on_click=self._copy_active_row_tsv).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('📊 Copy Row (CSV)', on_click=self._copy_active_row_csv).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('📦 Copy Row (JSON)', on_click=self._copy_active_row_json).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('📑 Copy All Column Headers', on_click=self._copy_column_names).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('📓 Export to Jupyter Notebook', on_click=self._export_active_to_jupyter).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('🐍 Export to Python Script', on_click=self._export_active_to_python).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')

                ui.separator().classes('my-0.5')

                # Group 2: Excel Instant Filter & Sort Actions
                with ui.column().classes('w-full gap-0.5 py-1'):
                    ui.menu_item('🔍 Filter by this Cell Value', on_click=self._filter_by_cell_value).classes('text-xs text-indigo-500 font-semibold hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('🚫 Exclude this Cell Value', on_click=self._exclude_cell_value).classes('text-xs text-rose-500 font-semibold hover:bg-rose-50 dark:hover:bg-rose-950/40 rounded px-2.5 py-1')
                    ui.menu_item('📈 Sort Ascending by Column', on_click=lambda: self._sort_by_column(ascending=True)).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')
                    ui.menu_item('📉 Sort Descending by Column', on_click=lambda: self._sort_by_column(ascending=False)).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')
                    ui.menu_item('↺ Clear Filter & Show All', on_click=self._reset_formula_query).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')

                ui.separator().classes('my-0.5')

                # Group 3: Column Pinning & Sizing
                with ui.column().classes('w-full gap-0.5 py-1'):
                    ui.menu_item('📌 Pin Column Left', on_click=lambda: self._pin_active_column('left')).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('📌 Pin Column Right', on_click=lambda: self._pin_active_column('right')).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                    ui.menu_item('🔓 Unpin Column', on_click=self._unpin_active_column).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')
                    ui.menu_item('↔️ Auto-Fit Columns', on_click=self._autofit_columns).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')

                ui.separator().classes('my-0.5')

                # Group 4: Column Projection, Rename & Window
                with ui.column().classes('w-full gap-0.5 py-1'):
                    ui.menu_item('✏️ Rename Table / Set Alias', on_click=lambda: self.open_rename_dialog()).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')
                    ui.menu_item('⚙️ Toggle Projection Drawer', on_click=lambda: self.right_drawer.toggle()).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')
                    ui.menu_item('🗗 Pop Out to New Window', on_click=self._popout_active_sheet).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')

            theme_class = 'ag-theme-quartz-dark compact-grid' if self.compact_mode else 'ag-theme-quartz-dark'
            grid = ui.aggrid.from_polars(df, options=options)
            grid.classes(f'w-full h-[calc(100vh-310px)] {theme_class}')
            grid.on('cellClicked', self._on_cell_clicked)
            grid.on('cellContextMenu', self._on_cell_context_menu)
            self.grid_explorer = grid

            # Live Bottom Aggregation Bar
            with ui.element('div').classes('w-full mt-1.5 p-2 rounded-xl bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 flex items-center justify-between gap-3 text-xs flex-wrap font-mono shadow-sm'):
                with ui.row().classes('items-center gap-2'):
                    ui.icon('calculate', size='16px').classes('text-indigo-500')
                    self.lbl_grid_stat_cell = ui.label('Click any cell to compute live column aggregations').classes('text-gray-400 font-semibold')
                with ui.row().classes('items-center gap-2 flex-wrap'):
                    self.lbl_grid_stat_count = ui.badge('COUNT: -', color='indigo').props('rounded outline').classes('text-[11px]')
                    self.lbl_grid_stat_sum = ui.badge('SUM: -', color='emerald').props('rounded outline').classes('text-[11px]')
                    self.lbl_grid_stat_avg = ui.badge('AVG: -', color='purple').props('rounded outline').classes('text-[11px]')
                    self.lbl_grid_stat_min = ui.badge('MIN: -', color='blue').props('rounded outline').classes('text-[11px]')
                    self.lbl_grid_stat_max = ui.badge('MAX: -', color='rose').props('rounded outline').classes('text-[11px]')

    def _run_formula_query(self):
        """Execute SQL query from top formula bar and update AG Grid."""
        if not self.txt_formula_bar:
            return
        query = self.txt_formula_bar.value
        if not query or not query.strip():
            ui.notify('Please enter a SQL query in the formula bar', type='warning')
            return

        try:
            t0 = time.perf_counter()
            # Stream max 10,000 rows for interactive grid viewport to prevent memory exhaustion and connection drops
            result_df = self.session.query_engine.execute(query.strip(), max_rows=10000)
            elapsed_ms = (time.perf_counter() - t0) * 1000

            tot = self.datasets[self.active_table]['rows'] if (self.active_table and self.active_table in self.datasets) else len(result_df)
            if len(result_df) >= 10000 and tot > 10000:
                if self.badge_formula_rows:
                    self.badge_formula_rows.set_text(f"10,000 / {tot:,} rows (capped)")
                self._render_grid_contents(query_df=result_df)
            else:
                if self.badge_formula_rows:
                    self.badge_formula_rows.set_text(f"{len(result_df):,} / {tot:,} rows")
                self._render_grid_contents(query_df=result_df)

            result_cols = set(result_df.columns)
            self.selected_columns = result_cols
            if self.lbl_drawer_col_count and self.current_df is not None:
                self.lbl_drawer_col_count.set_text(f"{len(result_cols.intersection(self.current_df.columns))}/{len(self.current_df.columns)}")
            for col_name, chk in self.col_checkboxes.items():
                chk.value = (col_name in result_cols)

            self._log_perf(f"Formula query executed in {elapsed_ms:.1f}ms: {len(result_df)} rows")
        except Exception as ex:
            ui.notify(f"Formula query error: {str(ex)}", type='negative')
            self._log_perf(f"Formula query error: {str(ex)}")

    def _reset_formula_query(self):
        """Reset formula bar to default SELECT * for active dataset."""
        if not self.active_table:
            return
        default_q = f"SELECT * FROM {self.active_table} LIMIT 1000;"
        if self.txt_formula_bar:
            self.txt_formula_bar.value = default_q
        if self.current_df is not None:
            self.selected_columns = set(self.current_df.columns)
        self._run_formula_query()

    def _on_cell_clicked(self, e):
        """Track selected cell, update formula bar, and compute live column aggregations."""
        args = getattr(e, 'args', {})
        if not isinstance(args, dict):
            return
        val = args.get('value')
        col = args.get('colId') or (args.get('colDef') or {}).get('field') or 'col'
        row = args.get('data') or {}
        row_idx = args.get('rowIndex', 0)

        self.active_cell_value = val
        self.active_cell_col = col
        self.active_row_data = row
        self.active_row_index = row_idx

        if self.lbl_selected_cell_info:
            val_display = str(val) if val is not None else "NULL"
            if len(val_display) > 28:
                val_display = val_display[:25] + "..."
            self.lbl_selected_cell_info.set_text(f"R{row_idx + 1}:{col} = {val_display}")

        self._update_column_aggregations(col)

    def _on_cell_context_menu(self, e):
        """Track right-clicked cell and update context menu details."""
        args = getattr(e, 'args', {})
        if not isinstance(args, dict):
            return
        val = args.get('value')
        col = args.get('colId') or (args.get('colDef') or {}).get('field') or 'col'
        row = args.get('data') or {}
        row_idx = args.get('rowIndex', 0)

        self.active_cell_value = val
        self.active_cell_col = col
        self.active_row_data = row
        self.active_row_index = row_idx

        val_display = str(val) if val is not None else "NULL"
        if len(val_display) > 22:
            val_display = val_display[:19] + "..."
        if self.lbl_ctx_cell_info:
            self.lbl_ctx_cell_info.set_text(f"Cell: [{col}] = {val_display}")
        if self.lbl_selected_cell_info:
            self.lbl_selected_cell_info.set_text(f"R{row_idx + 1}:{col} = {val_display}")

        self._update_column_aggregations(col)

    def _copy_context_column_name(self):
        """Copy the column name of the active cell."""
        if not self.active_cell_col:
            ui.notify('No column selected. Click or right-click any cell first.', type='warning')
            return
        text = str(self.active_cell_col)
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(text)});')
        except Exception:
            pass
        ui.notify(f'Copied column name: "{text}"', type='positive')

    def _copy_active_row_csv(self):
        """Copy active row as CSV format."""
        if not self.active_row_data:
            ui.notify('No row selected. Click or right-click any cell in the target row first.', type='warning')
            return
        headers = list(self.active_row_data.keys())
        values = []
        for k in headers:
            v = self.active_row_data[k]
            v_str = str(v) if v is not None else ''
            if ',' in v_str or '"' in v_str or '\n' in v_str:
                escaped_quote = v_str.replace('"', '""')
                v_str = f'"{escaped_quote}"'
            values.append(v_str)
        csv_text = ",".join(headers) + "\n" + ",".join(values)
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(csv_text)});')
        except Exception:
            pass
        ui.notify('Copied row as CSV!', type='positive')

    def _filter_by_cell_value(self):
        """Filter the active dataset by the selected cell value."""
        if not self.active_table:
            ui.notify('No active table', type='warning')
            return
        col = self.active_cell_col
        val = self.active_cell_value
        if not col:
            ui.notify('No cell selected. Click or right-click a cell first.', type='warning')
            return

        if val is None:
            where_clause = f'"{col}" IS NULL'
        elif isinstance(val, (int, float)):
            where_clause = f'"{col}" = {val}'
        else:
            escaped_val = str(val).replace("'", "''")
            where_clause = f'"{col}" = \'{escaped_val}\''

        query = f'SELECT * FROM {self.active_table} WHERE {where_clause} LIMIT 1000;'
        if self.txt_formula_bar:
            self.txt_formula_bar.value = query
        self._run_formula_query()
        ui.notify(f'Filtered by [{col}] = "{val}"', type='info')

    def _exclude_cell_value(self):
        """Filter out the selected cell value."""
        if not self.active_table:
            ui.notify('No active table', type='warning')
            return
        col = self.active_cell_col
        val = self.active_cell_value
        if not col:
            ui.notify('No cell selected. Click or right-click a cell first.', type='warning')
            return

        if val is None:
            where_clause = f'"{col}" IS NOT NULL'
        elif isinstance(val, (int, float)):
            where_clause = f'"{col}" != {val}'
        else:
            escaped_val = str(val).replace("'", "''")
            where_clause = f'"{col}" != \'{escaped_val}\''

        query = f'SELECT * FROM {self.active_table} WHERE {where_clause} LIMIT 1000;'
        if self.txt_formula_bar:
            self.txt_formula_bar.value = query
        self._run_formula_query()
        ui.notify(f'Excluded [{col}] = "{val}"', type='info')

    def _sort_by_column(self, ascending: bool = True):
        """Sort dataset by the selected column."""
        if not self.active_table:
            ui.notify('No active table', type='warning')
            return
        col = self.active_cell_col
        if not col:
            ui.notify('No column selected. Click or right-click a cell first.', type='warning')
            return

        direction = "ASC" if ascending else "DESC"
        query = f'SELECT * FROM {self.active_table} ORDER BY "{col}" {direction} LIMIT 1000;'
        if self.txt_formula_bar:
            self.txt_formula_bar.value = query
        self._run_formula_query()
        ui.notify(f'Sorted by [{col}] {direction}', type='info')

    def _copy_active_cell(self):
        """Copy active cell value to system clipboard."""
        if self.active_cell_value is None:
            ui.notify('No cell selected. Click any grid cell first.', type='warning')
            return
        text = str(self.active_cell_value)
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(text)});')
        except Exception:
            pass
        ui.notify(f'Copied cell value: "{text[:30]}"', type='positive')

    def _copy_active_row_tsv(self):
        """Copy active row as TSV formatted for pasting directly into Excel."""
        if not self.active_row_data:
            ui.notify('No row selected. Click any cell in the target row first.', type='warning')
            return
        headers = list(self.active_row_data.keys())
        values = [str(self.active_row_data[k]) if self.active_row_data[k] is not None else '' for k in headers]
        tsv_text = "\t".join(headers) + "\n" + "\t".join(values)
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(tsv_text)});')
        except Exception:
            pass
        ui.notify('Copied row as TSV (Excel ready)!', type='positive')

    def _copy_active_row_json(self):
        """Copy active row as formatted JSON."""
        if not self.active_row_data:
            ui.notify('No row selected. Click any cell in the target row first.', type='warning')
            return
        json_text = json.dumps(self.active_row_data, indent=2, default=str)
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(json_text)});')
        except Exception:
            pass
        ui.notify('Copied row as formatted JSON!', type='positive')

    def _copy_column_names(self):
        """Copy comma-separated column names."""
        df = self.current_df
        if df is None:
            ui.notify('No dataset loaded.', type='warning')
            return
        cols = list(df.columns)
        text = ", ".join(cols)
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(text)});')
        except Exception:
            pass
        ui.notify(f'Copied {len(cols)} column names (comma-separated)!', type='positive')

    def _copy_formula_query(self):
        """Copy SQL formula query."""
        query = (self.txt_formula_bar.value or '').strip() if self.txt_formula_bar else ''
        if not query:
            ui.notify('Formula bar is empty.', type='warning')
            return
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(query)});')
        except Exception:
            pass
        ui.notify('Copied SQL formula to clipboard!', type='positive')

    def _toggle_compact_mode(self):
        """Toggle compact Excel-like density mode."""
        self.compact_mode = not self.compact_mode
        if self.btn_compact_toggle:
            if self.compact_mode:
                self.btn_compact_toggle.props('color=indigo')
                self.btn_compact_toggle.set_text('Comfortable')
            else:
                self.btn_compact_toggle.props(remove='color=indigo')
                self.btn_compact_toggle.set_text('Compact')
        self._render_grid_contents()
        ui.notify(f"Grid density: {'Compact' if self.compact_mode else 'Comfortable'}", type='info')

    def _popout_active_sheet(self):
        """Open current active dataset in a dedicated standalone browser window."""
        if not self.active_table:
            ui.notify('No active dataset to pop out', type='warning')
            return
        try:
            ui.run_javascript(f"window.open('/sheet/{self.active_table}', '_blank');")
        except Exception:
            pass

    def _update_column_aggregations(self, col: str):
        """Compute live column aggregations for the status bar."""
        if not col or not self.lbl_grid_stat_cell:
            return
        df = self.current_df
        if df is None or col not in df.columns:
            return

        try:
            series = df[col]
            dt = str(series.dtype).lower()
            is_numeric = any(n in dt for n in ('int', 'float', 'decimal', 'numeric'))
            total_rows = len(series)
            non_null_count = series.drop_nulls().len()
            null_count = total_rows - non_null_count

            if self.lbl_grid_stat_cell:
                self.lbl_grid_stat_cell.set_text(f"Column: [{col}] ({series.dtype})")

            if self.lbl_grid_stat_count:
                self.lbl_grid_stat_count.set_text(f"COUNT: {non_null_count:,} ({null_count:,} null)")

            if is_numeric:
                s_sum = series.sum()
                s_mean = series.mean()
                s_min = series.min()
                s_max = series.max()

                sum_str = f"{s_sum:,.2f}" if isinstance(s_sum, float) else (f"{s_sum:,}" if s_sum is not None else "N/A")
                avg_str = f"{s_mean:,.2f}" if s_mean is not None else "N/A"
                min_str = f"{s_min:,.2f}" if isinstance(s_min, float) else (f"{s_min:,}" if s_min is not None else "N/A")
                max_str = f"{s_max:,.2f}" if isinstance(s_max, float) else (f"{s_max:,}" if s_max is not None else "N/A")

                if self.lbl_grid_stat_sum:
                    self.lbl_grid_stat_sum.set_text(f"SUM: {sum_str}")
                if self.lbl_grid_stat_avg:
                    self.lbl_grid_stat_avg.set_text(f"AVG: {avg_str}")
                if self.lbl_grid_stat_min:
                    self.lbl_grid_stat_min.set_text(f"MIN: {min_str}")
                if self.lbl_grid_stat_max:
                    self.lbl_grid_stat_max.set_text(f"MAX: {max_str}")
            else:
                n_unique = series.n_unique()
                min_val = str(series.drop_nulls().min())[:15] if non_null_count > 0 else "N/A"
                max_val = str(series.drop_nulls().max())[:15] if non_null_count > 0 else "N/A"

                if self.lbl_grid_stat_sum:
                    self.lbl_grid_stat_sum.set_text(f"DISTINCT: {n_unique:,}")
                if self.lbl_grid_stat_avg:
                    self.lbl_grid_stat_avg.set_text(f"NULLS: {null_count:,}")
                if self.lbl_grid_stat_min:
                    self.lbl_grid_stat_min.set_text(f"MIN: {min_val}")
                if self.lbl_grid_stat_max:
                    self.lbl_grid_stat_max.set_text(f"MAX: {max_val}")
        except Exception:
            pass

    def _pin_active_column(self, side: str = 'left'):
        """Pin active column to left or right."""
        col = self.active_cell_col
        if not col:
            ui.notify('Click a cell in the column to pin first', type='warning')
            return
        self.pinned_columns[col] = side
        self._render_grid_contents()
        ui.notify(f"Pinned column '{col}' to {side}", type='info')

    def _unpin_active_column(self):
        """Unpin active column."""
        col = self.active_cell_col
        if not col:
            ui.notify('Click a cell in the column to unpin first', type='warning')
            return
        if col in self.pinned_columns:
            del self.pinned_columns[col]
            self._render_grid_contents()
            ui.notify(f"Unpinned column '{col}'", type='info')
        else:
            ui.notify(f"Column '{col}' is not pinned", type='info')

    def _autofit_columns(self):
        """Auto-fit all AG Grid columns to content width."""
        try:
            ui.run_javascript("""
                document.querySelectorAll('.ag-root').forEach(el => {
                    const api = el.__agGrid?.gridOptions?.api;
                    if (api) {
                        api.autoSizeAllColumns();
                    }
                });
            """)
            ui.notify('Auto-fitted columns to content width', type='positive')
        except Exception as ex:
            ui.notify(f"Auto-fit error: {ex}", type='warning')

    def _export_active_to_jupyter(self):
        """Export current active table and formula query as Jupyter Notebook (.ipynb)."""
        if not self.active_table:
            ui.notify('No active table', type='warning')
            return
        d = self.datasets[self.active_table]
        q = (self.txt_formula_bar.value or '').strip() if self.txt_formula_bar else f"SELECT * FROM {self.active_table} LIMIT 1000;"
        try:
            nb_str = ExportService.to_jupyter_notebook(self.active_table, d['file_path'], q)
            ui.download(nb_str.encode('utf-8'), f"{self.active_table}_analysis.ipynb")
            ui.notify(f"Generated Jupyter Notebook for '{self.active_table}'!", type='positive')
        except Exception as ex:
            ui.notify(f"Failed to generate notebook: {ex}", type='negative')

    def _export_active_to_python(self):
        """Export current active table and formula query as standalone Python Script (.py)."""
        if not self.active_table:
            ui.notify('No active table', type='warning')
            return
        d = self.datasets[self.active_table]
        q = (self.txt_formula_bar.value or '').strip() if self.txt_formula_bar else f"SELECT * FROM {self.active_table} LIMIT 1000;"
        try:
            py_str = ExportService.to_python_script(self.active_table, d['file_path'], q)
            ui.download(py_str.encode('utf-8'), f"{self.active_table}_etl.py")
            ui.notify(f"Generated Python script for '{self.active_table}'!", type='positive')
        except Exception as ex:
            ui.notify(f"Failed to generate script: {ex}", type='negative')

    # ==========================================
    # PAGE 3: AUTOMATED DATA QUALITY & HEALTH
    # ==========================================
    def _render_quality_page(self):
        """Automated Data Quality & Health Scorecard powered by DuckDB pushdown audits."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.row().classes('w-full items-center justify-between flex-wrap gap-2'):
                with ui.column().classes('gap-0'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('verified', size='24px').classes('text-indigo-500')
                        ui.label('Automated Data Quality & Health Scorecard').classes('text-lg font-bold')
                        ui.badge('DuckDB Pushdown', color='emerald').props('rounded outline').classes('text-xs font-bold')
                    ui.label('Instant dimensional analysis across Completeness, Uniqueness, Consistency, String Hygiene & Storage').classes('text-xs text-gray-500')

                with ui.row().classes('items-center gap-2'):
                    ui.button('Run Quality Audit', icon='play_arrow', on_click=self._run_quality_audit).classes('modern-btn-primary text-xs font-bold')

            # Results Container
            self.container_quality_results = ui.column().classes('w-full gap-4')
            with self.container_quality_results:
                if not self.active_table:
                    with ui.column().classes('w-full h-64 items-center justify-center gap-3 modern-card'):
                        ui.icon('policy', size='48px').classes('text-gray-400')
                        ui.label('No active dataset selected').classes('text-base font-bold text-gray-400')
                        ui.label('Select or upload a dataset in Data Catalog, then click "Run Quality Audit".').classes('text-xs text-gray-500')
                else:
                    with ui.column().classes('w-full h-64 items-center justify-center gap-3 modern-card'):
                        ui.icon('speed', size='48px').classes('text-indigo-400')
                        ui.label(f"Ready to Audit '{self.active_table}'").classes('text-base font-bold')
                        ui.label('Click "Run Quality Audit" above to analyze data quality dimensions and detect anomalies.').classes('text-xs text-gray-500')

    async def _run_quality_audit(self):
        """Execute quality audit using DataQualityAuditor on active table."""
        if not self.active_table:
            ui.notify('No active dataset to audit', type='warning')
            return

        if self.container_quality_results:
            self.container_quality_results.clear()
            with self.container_quality_results:
                with ui.card().classes('w-full p-8 modern-card items-center justify-center gap-3'):
                    ui.spinner('dots', size='lg', color='indigo')
                    ui.label(f"Running multi-dimensional data quality audit on '{self.active_table}'...").classes('text-sm font-bold text-indigo-400')
                    ui.label('Vectorized DuckDB checks: completeness, duplicate rows, whitespace hygiene, zero-variance & numeric IQR outliers...').classes('text-xs text-gray-400')

        try:
            auditor = DataQualityAuditor(self.session.query_engine)
            report = await run.io_bound(auditor.audit_table, self.active_table)
            self.quality_report = report
            self._render_quality_dashboard(report)
            ui.notify(f"Quality audit completed in {report.audit_duration_ms:.1f}ms! Score: {report.overall_score}% ({report.grade})", type='positive')
            self._log_perf(f"Quality Audit: '{self.active_table}' scored {report.overall_score}% ({report.grade}) in {report.audit_duration_ms:.1f}ms")
        except Exception as ex:
            ui.notify(f"Audit failed: {ex}", type='negative')
            self._log_perf(f"Quality Audit error: {ex}")

    def _render_quality_dashboard(self, report: QualityReport):
        """Render the full quality scorecard dashboard with KPIs, matrix, and drilldowns."""
        if not self.container_quality_results:
            return

        self.container_quality_results.clear()
        with self.container_quality_results:
            # Score header banner
            score_color = 'emerald' if report.overall_score >= 85 else ('amber' if report.overall_score >= 65 else 'rose')
            with ui.card().classes('w-full p-4 modern-card gap-3 border-l-4 border-indigo-500'):
                with ui.row().classes('w-full items-center justify-between flex-wrap gap-2'):
                    with ui.row().classes('items-center gap-3'):
                        with ui.element('div').classes(f'w-14 h-14 rounded-2xl bg-{score_color}-500/10 border border-{score_color}-500/30 flex items-center justify-center flex-col'):
                            ui.label(str(report.overall_score)).classes(f'text-xl font-black text-{score_color}-500')
                            ui.label('SCORE').classes('text-[9px] font-bold text-gray-400')
                        with ui.column().classes('gap-0'):
                            with ui.row().classes('items-center gap-2'):
                                ui.label(f"Health Scorecard: {report.table_name}").classes('text-base font-bold')
                                ui.badge(f"Grade: {report.grade}", color=score_color).props('rounded font-bold text-xs')
                                if getattr(report, 'is_sampled', False):
                                    ui.badge(f"⚡ Fast Sample: {report.sample_rows:,} / {report.total_rows:,} rows", color='indigo').props('rounded outline text-[10px]')
                            ui.label(f"Audited {report.total_rows:,} records across {report.total_columns} columns in {report.audit_duration_ms:.1f} ms").classes('text-xs text-gray-500 font-mono')

                    with ui.row().classes('items-center gap-2'):
                        ui.badge(f"{len(report.issues)} Issues Detected", color='rose' if report.issues else 'emerald').props('rounded outline font-bold text-xs')

            # 5 Dimensional Health KPIs
            with ui.element('div').classes('grid grid-cols-2 md:grid-cols-5 gap-3 w-full'):
                with ui.element('div').classes('metric-box'):
                    ui.label('COMPLETENESS').classes('text-[10px] font-bold text-gray-400')
                    ui.label(f"{report.completeness_score}%").classes('text-xl font-black text-indigo-500')
                    ui.label('Cell fill rate').classes('text-[10px] text-gray-500')

                with ui.element('div').classes('metric-box'):
                    ui.label('UNIQUENESS').classes('text-[10px] font-bold text-gray-400')
                    ui.label(f"{report.uniqueness_score}%").classes('text-xl font-black text-purple-500')
                    ui.label('Row uniqueness').classes('text-[10px] text-gray-500')

                with ui.element('div').classes('metric-box'):
                    ui.label('CONSISTENCY').classes('text-[10px] font-bold text-gray-400')
                    ui.label(f"{report.consistency_score}%").classes('text-xl font-black text-emerald-500')
                    ui.label('Outlier bounds').classes('text-[10px] text-gray-500')

                with ui.element('div').classes('metric-box'):
                    ui.label('STRING HYGIENE').classes('text-[10px] font-bold text-gray-400')
                    ui.label(f"{report.hygiene_score}%").classes('text-xl font-black text-amber-500')
                    ui.label('Trim & clean strings').classes('text-[10px] text-gray-500')

                with ui.element('div').classes('metric-box'):
                    ui.label('STORAGE EFFICIENCY').classes('text-[10px] font-bold text-gray-400')
                    ui.label(f"{report.efficiency_score}%").classes('text-xl font-black text-blue-500')
                    ui.label('Variance & types').classes('text-[10px] text-gray-500')

            # Quality Issues & Anomalies Drilldown List
            if report.issues:
                with ui.card().classes('w-full p-4 modern-card gap-3'):
                    with ui.row().classes('items-center justify-between'):
                        ui.label('Detected Quality Anomalies & Drilldown Actions').classes('text-sm font-bold text-rose-500')
                        ui.badge(f"{len(report.issues)} anomalies", color='rose').props('outline rounded text-xs')

                    for issue in report.issues:
                        sev_color = 'rose' if issue.severity == 'HIGH' else ('amber' if issue.severity == 'MEDIUM' else 'blue')
                        with ui.card().classes('w-full p-3 modern-card gap-2 border border-gray-200 dark:border-gray-800 hover:border-indigo-500 transition-all'):
                            with ui.row().classes('w-full items-center justify-between flex-wrap gap-2'):
                                with ui.row().classes('items-center gap-2'):
                                    ui.badge(issue.severity, color=sev_color).props('rounded font-bold text-[10px]')
                                    ui.badge(issue.dimension, color='indigo').props('outline rounded text-[10px]')
                                    ui.label(issue.title).classes('text-xs font-bold')
                                with ui.button('Drilldown in SQL Studio', icon='open_in_new', on_click=lambda _, q=issue.drilldown_sql: self._drilldown_quality_issue(q)).props('dense flat outline rounded size="xs"').classes('text-indigo-400 font-semibold'):
                                    ui.tooltip('Execute drilldown inspection query in DuckDB SQL Studio')

                            ui.label(issue.description).classes('text-xs text-gray-400')
                            with ui.element('div').classes('w-full p-2 rounded bg-gray-900 font-mono text-[11px] text-gray-300 overflow-x-auto'):
                                ui.label(issue.drilldown_sql)

            # Column-by-Column Health Matrix
            if report.column_health:
                with ui.card().classes('w-full p-4 modern-card gap-3'):
                    ui.label('Column Quality Matrix').classes('text-sm font-bold')
                    matrix_cols = [
                        {'name': 'column', 'label': 'Column Name', 'field': 'column', 'align': 'left', 'sortable': True},
                        {'name': 'dtype', 'label': 'Type', 'field': 'dtype', 'align': 'left'},
                        {'name': 'null_pct', 'label': 'Null %', 'field': 'null_pct', 'align': 'right', 'sortable': True},
                        {'name': 'null_count', 'label': 'Null Count', 'field': 'null_count', 'align': 'right'},
                        {'name': 'unique_pct', 'label': 'Unique %', 'field': 'unique_pct', 'align': 'right', 'sortable': True},
                        {'name': 'health_score', 'label': 'Health (0-100)', 'field': 'health_score', 'align': 'right', 'sortable': True},
                        {'name': 'status', 'label': 'Status', 'field': 'status', 'align': 'center'}
                    ]
                    ui.table(
                        columns=matrix_cols,
                        rows=report.column_health,
                        pagination={'rowsPerPage': 25}
                    ).classes('w-full').props('flat bordered dense separator="cell"')

    def _drilldown_quality_issue(self, sql_query: str):
        """Navigate to SQL Studio and execute the drilldown query."""
        self.navigate_to('sql')
        if self.txt_sql_query:
            self.txt_sql_query.value = sql_query
        self._run_sql_query()

    # ==========================================
    # PAGE 4: DUCKDB SQL STUDIO (CROSS-TABLE)
    # ==========================================
    def _render_sql_page(self):
        """Dedicated SQL Studio workspace powered by DuckDB over all registered DataFrames."""
        with ui.card().classes('w-full p-5 modern-card gap-4'):
            # Header & Cross-Format actions
            with ui.row().classes('w-full items-center justify-between flex-wrap gap-2'):
                with ui.column().classes('gap-0'):
                    with ui.row().classes('items-center gap-2'):
                        ui.label('DuckDB Multi-Table SQL Studio').classes('text-lg font-bold')
                        ui.badge('Cross-Format SQL', color='emerald').props('rounded outline').classes('text-xs font-bold')
                    ui.label('Query and JOIN any combination of loaded Parquet, CSV, JSON and Excel files in memory').classes('text-xs text-gray-500')

                # Quick Multi-Table Action Buttons + Templates
                with ui.row().classes('items-center gap-1.5 flex-wrap'):
                    ui.button('SELECT * LIMIT 50', on_click=lambda: self._set_sql("SELECT * FROM parquet_data LIMIT 50;")).props('dense flat outline rounded').classes('text-xs')
                    ui.button('Generate Parquet + CSV JOIN', icon='hub', on_click=self._generate_join_snippet).props('dense flat outline rounded text-secondary').classes('text-xs font-semibold')
                    ui.button('UNION ALL Tables', icon='merge', on_click=self._generate_union_snippet).props('dense flat outline rounded text-accent').classes('text-xs font-semibold')
                    self.cmb_sql_templates = ui.select(
                        ['-- SQL Query Templates --', 'Duplicate Key Check', 'Null Summary per Column', 'Top 10 Breakdown', 'Percentiles & Outliers', 'Distinct Values Sample'],
                        value='-- SQL Query Templates --',
                        on_change=lambda e: self._apply_sql_template(e.value)
                    ).props('dense outlined rounded').classes('w-56 text-xs')

            # Available SQL Tables Pills Bar
            with ui.card().classes('w-full p-2.5 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-1'):
                with ui.row().classes('w-full items-center justify-between text-xs'):
                    ui.label('AVAILABLE TABLES IN DUCKDB (PARQUET, CSV & JSON):').classes('font-bold text-gray-400 tracking-wider text-[11px]')
                    ui.label('Click any table pill to insert template query').classes('text-gray-400')
                self.container_sql_tables_bar = ui.row().classes('w-full items-center gap-2 flex-wrap mt-1')
                self._update_sql_tables_bar()

            # Monospace SQL Textarea
            with ui.element('div').classes('w-full sql-editor-container p-2 bg-gray-50 dark:bg-gray-900'):
                self.txt_sql_query = ui.textarea(
                    placeholder='SELECT * FROM parquet_data LIMIT 100;'
                ).props('outlined dense autogrow rows=5').classes('w-full font-mono text-sm')
                self.txt_sql_query.value = "SELECT * FROM parquet_data LIMIT 100;"

            # Action Bar & Result Counters
            with ui.row().classes('w-full items-center justify-between'):
                with ui.row().classes('items-center gap-2'):
                    ui.button('Run SQL Query', icon='play_circle', on_click=self._run_sql_query).classes('modern-btn-primary')
                    ui.button('Clear Results', icon='clear', on_click=self._clear_sql_results).props('flat dense')

                with ui.row().classes('items-center gap-3'):
                    with ui.row().classes('items-center gap-1.5 px-3 py-1 rounded-full bg-indigo-50 dark:bg-indigo-950/50 border border-indigo-200 dark:border-indigo-800'):
                        ui.icon('tag', size='15px').classes('text-indigo-500')
                        self.badge_sql_rows = ui.label('0 rows').classes('text-xs font-bold text-indigo-600 dark:text-indigo-400')

                    with ui.row().classes('items-center gap-1.5 px-3 py-1 rounded-full bg-emerald-50 dark:bg-emerald-950/50 border border-emerald-200 dark:border-emerald-800'):
                        ui.icon('timer', size='15px').classes('text-emerald-500')
                        self.badge_sql_time = ui.label('0 ms').classes('text-xs font-bold text-emerald-600 dark:text-emerald-400')

                    ui.button('Save as Temp Table', icon='save', on_click=self._save_sql_as_temp).props('flat dense text-primary').classes('text-xs font-semibold')

            # Recent Query History Expansion
            with ui.expansion('Recent Query History', icon='history').classes('w-full rounded-xl bg-gray-50/50 dark:bg-gray-900/50 border border-gray-200 dark:border-gray-800 text-xs'):
                self.container_sql_history = ui.row().classes('w-full items-center gap-2 flex-wrap p-2')
                self._render_sql_history()

            # SQL Results Table
            self.datatable_sql = ui.table(
                columns=[],
                rows=[],
                pagination={'rowsPerPage': 50}
            ).classes('w-full').props('flat bordered dense separator="cell"')

            # Cross-Table Reconciliation & Diff Tool
            with ui.expansion('Cross-Table Reconciliation & Diff Tool', icon='compare_arrows').classes('w-full modern-card border border-gray-200 dark:border-gray-800 text-xs mt-3'):
                with ui.column().classes('w-full p-4 gap-3'):
                    ui.label('Compare any two loaded tables side-by-side to identify key mismatches, missing rows, and schema drift.').classes('text-xs text-gray-500')
                    with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                        tbl_opts = [t for t in self.session.query_engine.get_tables() if t != 'parquet_data']
                        self.cmb_diff_t1 = ui.select(tbl_opts, value=tbl_opts[0] if tbl_opts else None, label='Base Table (T1)').props('dense outlined rounded').classes('w-52 text-xs')
                        self.cmb_diff_t2 = ui.select(tbl_opts, value=tbl_opts[1] if len(tbl_opts) > 1 else (tbl_opts[0] if tbl_opts else None), label='Compare Table (T2)').props('dense outlined rounded').classes('w-52 text-xs')
                        self.txt_diff_key = ui.input(label='Common Key Column', placeholder='e.g. id or code').props('dense outlined rounded').classes('w-52 text-xs')
                        ui.button('Run Reconciliation', icon='analytics', on_click=self._run_table_reconciliation).classes('modern-btn-primary text-xs font-bold')

                    self.container_diff_results = ui.column().classes('w-full gap-2 mt-2')

    # ==========================================
    # PAGE 4: VISUALIZATIONS (PLOTLY)
    # ==========================================
    def _render_visualize_page(self):
        """Visualizations Studio with Polars Aggregations and Plotly."""
        with ui.card().classes('w-full p-5 modern-card gap-4'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Visualizations & Analytics Studio').classes('text-lg font-bold')
                    ui.label('High-performance Polars multi-dimensional aggregations, grouping, styling, and charts').classes('text-xs text-gray-500')
                with ui.row().classes('items-center gap-2'):
                    self.lbl_viz_table = ui.badge(self.active_table or 'No dataset', color='indigo').props('rounded outline').classes('text-xs font-mono')
                    ui.button('Swap Axes', icon='swap_horiz', on_click=self._swap_chart_axes).props('dense outline rounded').classes('text-xs')
                    ui.button('Render Chart', icon='auto_graph', on_click=self._generate_chart).classes('modern-btn-primary text-xs font-bold')

            # Controls Toolbar: Tier 1 (Data Dimensions & Aggregation)
            with ui.column().classes('w-full p-3 rounded-xl bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 gap-3'):
                with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                    self.cmb_chart_type = ui.select(
                        ['Bar Chart', 'Line Chart', 'Area Chart', 'Scatter Plot', 'Histogram', 'Box Plot', 'Pie Chart', 'Donut Chart', 'Correlation Heatmap'],
                        value='Bar Chart',
                        label='Chart Type'
                    ).props('dense outlined rounded').classes('w-44 text-xs')

                    self.cmb_chart_x = ui.select([], label='Dimension (X-Axis)', with_input=True).props('dense outlined rounded').classes('w-52 text-xs')
                    self.cmb_chart_y = ui.select([], label='Measure (Y-Axis)', with_input=True).props('dense outlined rounded').classes('w-52 text-xs')

                    self.cmb_chart_agg = ui.select(
                        ['COUNT', 'SUM', 'AVG (Mean)', 'MIN', 'MAX', 'MEDIAN', 'STD DEV', 'None (Raw / Sampled)'],
                        value='COUNT',
                        label='Aggregation'
                    ).props('dense outlined rounded').classes('w-44 text-xs')

                    self.cmb_chart_color = ui.select([], label='Color / Group by', with_input=True).props('dense outlined rounded').classes('w-48 text-xs')

                # Controls Toolbar: Tier 2 (Visual Styling, Grid, Top-N & Layout)
                with ui.row().classes('w-full items-center gap-3 flex-wrap border-t border-gray-200/60 dark:border-gray-800/60 pt-2'):
                    self.cmb_chart_barmode = ui.select(
                        ['Grouped', 'Stacked', 'Relative'],
                        value='Grouped',
                        label='Bar Mode'
                    ).props('dense outlined rounded').classes('w-32 text-xs')

                    self.cmb_chart_orientation = ui.select(
                        ['Vertical', 'Horizontal'],
                        value='Vertical',
                        label='Orientation'
                    ).props('dense outlined rounded').classes('w-32 text-xs')

                    self.cmb_chart_top_n = ui.select(
                        ['10', '20', '30', '50', '100', 'All'],
                        value='30',
                        label='Top Groups'
                    ).props('dense outlined rounded').classes('w-32 text-xs')

                    self.cmb_chart_sort = ui.select(
                        ['Metric (High to Low)', 'Metric (Low to High)', 'X Label (A-Z)', 'X Label (Z-A)'],
                        value='Metric (High to Low)',
                        label='Sort Order'
                    ).props('dense outlined rounded').classes('w-44 text-xs')

                    self.cmb_chart_palette = ui.select(
                        ['Default (Indigo)', 'Emerald', 'Viridis', 'Plasma', 'Turbo', 'Plotly', 'Bold', 'Pastel', 'Sunset'],
                        value='Default (Indigo)',
                        label='Color Palette'
                    ).props('dense outlined rounded').classes('w-40 text-xs')

                    self.cmb_chart_grid = ui.select(
                        ['Subtle Grid', 'Prominent Grid', 'Y-Axis Only', 'X-Axis Only', 'No Grid'],
                        value='Subtle Grid',
                        label='Grid Style'
                    ).props('dense outlined rounded').classes('w-36 text-xs')

            # Metadata & Info Banner
            self.chart_meta_container = ui.column().classes('w-full gap-2')

            # Dynamic Chart Box
            self.chart_container = ui.column().classes('w-full min-h-[500px] flex items-center justify-center')
            with self.chart_container:
                with ui.column().classes('items-center gap-2 py-16'):
                    ui.icon('bar_chart', size='48px').classes('text-gray-300 dark:text-gray-700')
                    ui.label('Select chart options and click "Render Chart" to generate visualizations').classes('text-sm text-gray-400')

            # Aggregated Data Table Expander
            with ui.expansion('Aggregated Data Table', icon='table_chart').classes('w-full modern-card border border-gray-200 dark:border-gray-800 text-xs'):
                self.chart_table_container = ui.column().classes('w-full p-2')
                with self.chart_table_container:
                    ui.label('Aggregated records will appear here after chart is rendered.').classes('text-xs text-gray-400')

    # ==========================================
    # PAGE 5: COLUMN PROFILER
    # ==========================================
    def _render_profiler_page(self):
        """Column statistical profiler page."""
        with ui.card().classes('w-full p-5 modern-card gap-4'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Column Profiler & Distributions').classes('text-lg font-bold')
                    ui.label('Multi-threaded SIMD statistics and frequency distributions for active dataset').classes('text-xs text-gray-500')
                self.lbl_profiler_table = ui.badge(self.active_table or 'No dataset', color='indigo').props('rounded outline').classes('text-xs font-mono')

            # Column selector
            with ui.row().classes('items-center gap-3 flex-wrap'):
                self.cmb_profiler_col = ui.select([], label='Select Column to Profile', with_input=True).props('dense outlined rounded').classes('w-72 text-xs')
                ui.button('Analyze Column', icon='insights', on_click=self._profile_column).classes('modern-btn-primary text-xs font-bold')

            # Populate column choices immediately if dataset is active
            self._update_dropdown_columns()

            # Profiler results container
            self.container_profiler_results = ui.column().classes('w-full gap-4')
            with self.container_profiler_results:
                ui.label('Pick a column above and click Analyze to view deep statistics.').classes('text-sm text-gray-400')

    # ==========================================
    # PAGE 6: SCHEMA & TYPES
    # ==========================================
    def _render_schema_page(self):
        """Schema viewer displaying Arrow/Polars datatypes and nullability."""
        with ui.card().classes('w-full p-5 modern-card gap-4'):
            with ui.row().classes('items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Dataset Schema & Column Types').classes('text-lg font-bold')
                    ui.label('Detailed inspection of column structures, physical datatypes, and null constraints').classes('text-xs text-gray-500')

            self.table_schema = ui.table(
                columns=[
                    {'name': 'index', 'label': '#', 'field': 'index', 'align': 'left'},
                    {'name': 'name', 'label': 'Column Name', 'field': 'name', 'align': 'left', 'sortable': True},
                    {'name': 'dtype', 'label': 'Data Type', 'field': 'dtype', 'align': 'left', 'sortable': True},
                    {'name': 'nullable', 'label': 'Nullable', 'field': 'nullable', 'align': 'center'},
                    {'name': 'null_count', 'label': 'Null Count', 'field': 'null_count', 'align': 'right', 'sortable': True},
                    {'name': 'min_val', 'label': 'Min Value (Full Dataset)', 'field': 'min_val', 'align': 'left', 'sortable': True},
                    {'name': 'max_val', 'label': 'Max Value (Full Dataset)', 'field': 'max_val', 'align': 'left', 'sortable': True}
                ],
                rows=[],
                pagination={'rowsPerPage': 50}
            ).classes('w-full').props('flat bordered dense separator="cell"')

    # ==========================================
    # PAGE 7: ROW GROUPS / CHUNKS
    # ==========================================
    def _render_row_groups_page(self):
        """Physical row group / chunk inspector page."""
        with ui.card().classes('w-full p-5 modern-card gap-4'):
            with ui.row().classes('items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Row Groups & Storage Layout').classes('text-lg font-bold')
                    ui.label('Physical layout, compressed byte size, and column chunk offsets for active dataset').classes('text-xs text-gray-500')

            self.container_row_groups = ui.column().classes('w-full gap-3')
            with self.container_row_groups:
                ui.label('Select an active dataset to inspect row groups.').classes('text-sm text-gray-400')

    # ==========================================
    # PAGE 8: EXPORT CENTER
    # ==========================================
    def _render_export_page(self):
        """Export center with format cards."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.column().classes('gap-0'):
                ui.label('Export Center').classes('text-lg font-bold')
                ui.label('Export active dataset or filtered subsets into multiple formats (convert CSV to Parquet or vice-versa!)').classes('text-xs text-gray-500')

            with ui.element('div').classes('grid grid-cols-1 md:grid-cols-2 lg:grid-cols-3 xl:grid-cols-6 gap-4'):
                # CSV Card
                with ui.element('div').classes('metric-box flex flex-col justify-between gap-3'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('table_view', size='22px').classes('text-emerald-500')
                        ui.label('CSV Format').classes('font-bold text-base')
                    ui.label('Standard comma-separated text file, ideal for spreadsheets and ETL.').classes('text-xs text-gray-500')
                    ui.button('Download CSV', icon='file_download', on_click=lambda: self._trigger_export('CSV')).props('flat dense').classes('brand-badge font-bold text-xs')

                # Excel Card
                with ui.element('div').classes('metric-box flex flex-col justify-between gap-3'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('border_all', size='22px').classes('text-green-600')
                        ui.label('Excel (.xlsx)').classes('font-bold text-base')
                    ui.label('Native Microsoft Excel workbook with automatic type formatting.').classes('text-xs text-gray-500')
                    ui.button('Download Excel', icon='file_download', on_click=lambda: self._trigger_export('Excel')).props('flat dense').classes('brand-badge font-bold text-xs')

                # JSON Card
                with ui.element('div').classes('metric-box flex flex-col justify-between gap-3'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('code', size='22px').classes('text-amber-500')
                        ui.label('JSON Format').classes('font-bold text-base')
                    ui.label('Hierarchical JSON array format, suitable for web APIs and NoSQL.').classes('text-xs text-gray-500')
                    ui.button('Download JSON', icon='file_download', on_click=lambda: self._trigger_export('JSON')).props('flat dense').classes('brand-badge font-bold text-xs')

                # Parquet Card
                with ui.element('div').classes('metric-box flex flex-col justify-between gap-3'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('inventory_2', size='22px').classes('text-indigo-500')
                        ui.label('Parquet Format').classes('font-bold text-base')
                    ui.label('Columnar Snappy-compressed binary file with schema preservation.').classes('text-xs text-gray-500')
                    ui.button('Download Parquet', icon='file_download', on_click=lambda: self._trigger_export('Parquet')).props('flat dense').classes('brand-badge font-bold text-xs')

                # Jupyter Notebook Card
                with ui.element('div').classes('metric-box flex flex-col justify-between gap-3'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('menu_book', size='22px').classes('text-orange-500')
                        ui.label('Jupyter (.ipynb)').classes('font-bold text-base')
                    ui.label('Interactive Python notebook pre-configured with DuckDB SQL view and Polars.').classes('text-xs text-gray-500')
                    ui.button('Download Notebook', icon='file_download', on_click=lambda: self._trigger_export('Jupyter')).props('flat dense').classes('brand-badge font-bold text-xs')

                # Python ETL Script Card
                with ui.element('div').classes('metric-box flex flex-col justify-between gap-3'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('terminal', size='22px').classes('text-blue-500')
                        ui.label('Python Script (.py)').classes('font-bold text-base')
                    ui.label('Self-contained Python script to load, query, and transform datasets with zero setup.').classes('text-xs text-gray-500')
                    ui.button('Download Script', icon='file_download', on_click=lambda: self._trigger_export('Python')).props('flat dense').classes('brand-badge font-bold text-xs')

            self.lbl_export_status = ui.label('').classes('text-xs font-semibold text-emerald-500')

    # ==========================================
    # PAGE 9: TELEMETRY & SCALE ENGINE
    # ==========================================
    def _render_telemetry_page(self):
        """Real-time performance telemetry, RAM Spill Manager, and Apache Arrow Flight RPC."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Telemetry, RAM & Scale Engine').classes('text-lg font-bold')
                    ui.label('Track query durations, configure DuckDB disk spill ceilings, and stream tables via Arrow Flight RPC').classes('text-xs text-gray-500')

                with ui.row().classes('items-center gap-3'):
                    self.lbl_perf_total = ui.badge('Uptime: 0s', color='primary').props('rounded outline').classes('font-mono text-xs')
                    self.lbl_perf_entries = ui.badge('Logs: 0', color='indigo').props('rounded').classes('font-mono text-xs')

            # Performance Log Box
            self.txt_perf_log = ui.code('Application initialized.\n', language='text').classes('w-full p-4 rounded-xl font-mono text-xs bg-gray-900 text-gray-200 border border-gray-800')

            with ui.row().classes('w-full gap-5 items-stretch flex-wrap md:flex-nowrap'):
                # 1. Spill-to-Disk RAM Manager Card
                with ui.card().classes('flex-1 p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-4'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('memory', size='22px').classes('text-indigo-500')
                        with ui.column().classes('gap-0'):
                            ui.label('DuckDB Spill-to-Disk RAM Manager').classes('text-sm font-bold')
                            ui.label('Enables out-of-core queries over 100GB+ datasets on laptops').classes('text-[11px] text-gray-400')

                    with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                        self.cmb_ram_limit = ui.select(
                            ['1 GB', '2 GB', '4 GB', '8 GB', '16 GB', 'Uncapped (80% System RAM)'],
                            value='4 GB',
                            label='Max RAM Limit'
                        ).props('dense outlined rounded').classes('w-44 text-xs')

                        self.num_ram_threads = ui.number(
                            label='Worker Threads',
                            value=os.cpu_count() or 4,
                            min=1,
                            max=64
                        ).props('dense outlined rounded').classes('w-32 text-xs')

                        self.txt_ram_spill_dir = ui.input(
                            label='Spill Directory',
                            value=str(Path(tempfile.gettempdir()) / 'duckdb_spill')
                        ).props('dense outlined rounded').classes('w-56 text-xs')

                        ui.button('Apply RAM Limits', icon='tune', on_click=self._apply_ram_settings).classes('modern-btn-primary text-xs font-bold')

                    self.container_ram_badges = ui.row().classes('items-center gap-2 pt-1')
                    self._render_ram_badges()

                # 2. Apache Arrow Flight RPC Server Card
                with ui.card().classes('flex-1 p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-4'):
                    with ui.row().classes('w-full items-center justify-between'):
                        with ui.row().classes('items-center gap-2'):
                            ui.icon('flight_takeoff', size='22px').classes('text-teal-500')
                            with ui.column().classes('gap-0'):
                                ui.label('Apache Arrow Flight RPC Server').classes('text-sm font-bold')
                                ui.label('Zero-copy streaming into Jupyter Notebooks, Polars & BI').classes('text-[11px] text-gray-400')
                        self.badge_flight_status = ui.badge('STOPPED', color='gray').props('rounded outline').classes('text-xs font-mono font-bold')

                    with ui.row().classes('w-full items-center justify-between'):
                        ui.label('Endpoint: grpc://127.0.0.1:8815').classes('text-xs font-mono text-gray-400')
                        self.btn_flight_toggle = ui.button('Start Flight Server', icon='play_arrow', on_click=self._toggle_flight_server).classes('modern-btn-primary text-xs font-bold')

                    # Client Snippet
                    with ui.expansion('Client Connection Code (Python / Jupyter)', icon='code').classes('w-full border border-gray-200 dark:border-gray-800 rounded-xl text-xs'):
                        client_code = FlightServiceManager.get_client_snippet("grpc://127.0.0.1:8815", self.active_table or "my_dataset")
                        self.txt_flight_snippet = ui.code(client_code, language='python').classes('w-full p-3 font-mono text-xs')
                        with ui.row().classes('w-full justify-end pt-2'):
                            ui.button('Copy Snippet', icon='content_copy', on_click=lambda: self._copy_text(self.txt_flight_snippet.content if self.txt_flight_snippet else '')).props('flat dense').classes('brand-badge text-xs')

    def _render_ram_badges(self):
        """Render active DuckDB RAM setting pills."""
        if not hasattr(self, 'container_ram_badges') or not self.container_ram_badges:
            return
        self.container_ram_badges.clear()
        stats = self.ram_manager.get_memory_stats()
        with self.container_ram_badges:
            ui.badge(f"Max RAM: {stats.get('max_memory', 'Default')}", color='indigo').props('rounded outline').classes('text-[10px] font-mono')
            ui.badge(f"Threads: {stats.get('threads', '4')}", color='teal').props('rounded outline').classes('text-[10px] font-mono')
            ui.badge(f"Spill Dir: {Path(stats.get('temp_directory', '/tmp')).name}", color='gray').props('rounded outline').classes('text-[10px] font-mono')

    def _apply_ram_settings(self):
        """Configure DuckDB memory ceilings and disk spill directory."""
        val = self.cmb_ram_limit.value if self.cmb_ram_limit else '4 GB'
        gb_map = {'1 GB': 1.0, '2 GB': 2.0, '4 GB': 4.0, '8 GB': 8.0, '16 GB': 16.0, 'Uncapped (80% System RAM)': 0.0}
        max_gb = gb_map.get(val, 4.0)
        threads = int(self.num_ram_threads.value if self.num_ram_threads else 4)
        spill = self.txt_ram_spill_dir.value if self.txt_ram_spill_dir else None

        res = self.ram_manager.configure_memory(max_memory_gb=max_gb, spill_dir=spill, threads=threads)
        self._render_ram_badges()
        ui.notify(f"Configured DuckDB RAM limit: {val}, Threads: {threads}", type='positive')

    def _toggle_flight_server(self):
        """Start or stop the background Arrow Flight RPC server."""
        if self.flight_manager.is_running():
            ok, msg = self.flight_manager.stop()
            if ok:
                self.badge_flight_status.set_text('STOPPED')
                self.badge_flight_status.classes(remove='bg-emerald-500 text-emerald-400', add='text-gray-400')
                self.btn_flight_toggle.set_text('Start Flight Server')
                ui.notify(msg, type='info')
            else:
                ui.notify(msg, type='negative')
        else:
            ok, msg = self.flight_manager.start()
            if ok:
                self.badge_flight_status.set_text('RUNNING')
                self.badge_flight_status.classes(remove='text-gray-400', add='text-emerald-400')
                self.btn_flight_toggle.set_text('Stop Flight Server')
                ui.notify(msg, type='positive')
            else:
                ui.notify(msg, type='negative')

    def _update_telemetry_ui(self):
        """Refresh telemetry and RAM badges."""
        self._render_ram_badges()
        if hasattr(self, 'txt_flight_snippet') and self.txt_flight_snippet:
            self.txt_flight_snippet.content = FlightServiceManager.get_client_snippet("grpc://127.0.0.1:8815", self.active_table or "my_dataset")

    # ==========================================
    # NEXT-GEN STUDIO 1: VISUAL WRANGLER & PIPELINE
    # ==========================================
    def _render_wrangler_page(self):
        """Visual No-Code Data Wrangling & Pipeline Studio."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Visual Data Wrangling & Transformation Pipeline').classes('text-lg font-bold')
                    ui.label('Construct reusable data cleaning pipelines, formula expressions, and export directly to Polars, SQL, or dbt').classes('text-xs text-gray-500')
                self.lbl_wrangler_table = ui.badge(self.active_table or 'No dataset', color='indigo').props('rounded outline').classes('text-xs font-mono')

            # Step Creator Bar
            with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-3'):
                ui.label('STEP 1: CONFIGURE TRANSFORMATION ACTION').classes('text-[11px] font-bold text-gray-400 tracking-wider')
                with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                    self.cmb_wrangler_action = ui.select(
                        [
                            'Rename Column',
                            'Cast Data Type',
                            'Drop Column',
                            'Fill Null Values',
                            'Trim String Whitespace',
                            'Replace Value',
                            'Filter Rows',
                            'Calculated Column (Polars Formula)',
                        ],
                        value='Rename Column',
                        label='Transformation Action',
                        on_change=self._on_wrangler_action_change
                    ).props('dense outlined rounded').classes('w-72 text-xs')

                    self.wrangler_params_container = ui.row().classes('items-center gap-3 flex-wrap flex-1')
                    self._on_wrangler_action_change()

                    ui.button('Add Step to Pipeline', icon='add_task', on_click=self._add_wrangler_step).classes('modern-btn-primary text-xs font-bold')

            # Active Pipeline Control Bar
            with ui.row().classes('w-full items-center justify-between'):
                with ui.row().classes('items-center gap-2'):
                    ui.label('ACTIVE PIPELINE SEQUENCE').classes('text-xs font-bold text-gray-400 tracking-wider')
                    self.lbl_wrangler_steps_count = ui.badge('0 Steps', color='indigo').props('rounded outline').classes('text-xs font-mono')
                with ui.row().classes('items-center gap-2'):
                    ui.button('Execute Pipeline', icon='play_arrow', on_click=self._execute_wrangler_pipeline).classes('modern-btn-primary text-xs font-bold')
                    ui.button('Save as New Table', icon='save', on_click=self._save_wrangler_table).props('dense outline rounded').classes('text-xs font-bold text-indigo-500')
                    ui.button('Clear All Steps', icon='clear_all', on_click=self._clear_wrangler_steps).props('flat dense').classes('text-xs text-rose-500')

            self.wrangler_steps_container = ui.column().classes('w-full gap-2')
            self._render_wrangler_step_list()

            # Output Tabs: Data Preview & Generated Code
            with ui.tabs().classes('w-full') as tabs:
                tab_prev = ui.tab('Data Preview (Polars SIMD)', icon='table_chart')
                tab_py = ui.tab('Python Script (Polars)', icon='terminal')
                tab_sql = ui.tab('DuckDB SQL (CTEs)', icon='data_object')
                tab_dbt = ui.tab('dbt Model', icon='schema')

            with ui.tab_panels(tabs, value=tab_prev).classes('w-full p-0 bg-transparent'):
                with ui.tab_panel(tab_prev).classes('p-0 pt-3 gap-3'):
                    self.wrangler_preview_container = ui.column().classes('w-full min-h-[300px]')
                    with self.wrangler_preview_container:
                        ui.label('Add transformation steps and click "Execute Pipeline" to see live results preview.').classes('text-xs text-gray-400 italic py-8')

                with ui.tab_panel(tab_py).classes('p-0 pt-3 gap-2'):
                    with ui.row().classes('w-full justify-between items-center'):
                        ui.label('Self-contained, production-grade Python script with SIMD vectorized operations.').classes('text-xs text-gray-400')
                        ui.button('Copy Python Code', icon='content_copy', on_click=lambda: self._copy_text(self.txt_wrangler_polars.content if self.txt_wrangler_polars else '')).props('flat dense').classes('brand-badge text-xs')
                    self.txt_wrangler_polars = ui.code('# Execute Pipeline to generate code', language='python').classes('w-full p-4 rounded-xl font-mono text-xs')

                with ui.tab_panel(tab_sql).classes('p-0 pt-3 gap-2'):
                    with ui.row().classes('w-full justify-between items-center'):
                        ui.label('Zero-copy Common Table Expressions (CTEs) for DuckDB or Snowflake/PostgreSQL.').classes('text-xs text-gray-400')
                        ui.button('Copy SQL Query', icon='content_copy', on_click=lambda: self._copy_text(self.txt_wrangler_sql.content if self.txt_wrangler_sql else '')).props('flat dense').classes('brand-badge text-xs')
                    self.txt_wrangler_sql = ui.code('-- Execute Pipeline to generate SQL CTEs', language='sql').classes('w-full p-4 rounded-xl font-mono text-xs')

                with ui.tab_panel(tab_dbt).classes('p-0 pt-3 gap-2'):
                    with ui.row().classes('w-full justify-between items-center'):
                        ui.label('Ready-to-deploy dbt transformation model with {{ ref(...) }} lineage.').classes('text-xs text-gray-400')
                        ui.button('Copy dbt Model', icon='content_copy', on_click=lambda: self._copy_text(self.txt_wrangler_dbt.content if self.txt_wrangler_dbt else '')).props('flat dense').classes('brand-badge text-xs')
                    self.txt_wrangler_dbt = ui.code('{{ -- Execute Pipeline to generate dbt model }}', language='sql').classes('w-full p-4 rounded-xl font-mono text-xs')

    def _get_current_columns(self) -> list[str]:
        """Helper to get current column list of active table."""
        if self.current_df is not None:
            return list(self.current_df.columns)
        if self.active_table and self.active_table in self.datasets:
            d = self.datasets[self.active_table]
            if d.get('metadata') and d['metadata'].schema:
                return [c.name for c in d['metadata'].schema]
        if self.active_table:
            try:
                res = self.session.query_engine.execute(f'SELECT * FROM "{self.active_table}" LIMIT 0')
                return list(res.columns)
            except Exception:
                pass
        return []

    def _on_wrangler_action_change(self):
        """Dynamically render appropriate input controls for selected wrangler action."""
        if not hasattr(self, 'wrangler_params_container') or not self.wrangler_params_container:
            return
        self.wrangler_params_container.clear()
        action = self.cmb_wrangler_action.value if self.cmb_wrangler_action else 'Rename Column'
        cols = self._get_current_columns()
        first_col = cols[0] if cols else None

        with self.wrangler_params_container:
            if action == 'Rename Column':
                self.wrangler_param_col = ui.select(cols, value=first_col, label='Target Column').props('dense outlined rounded').classes('w-48 text-xs')
                self.wrangler_param_new = ui.input(label='New Column Name', placeholder='e.g. total_revenue').props('dense outlined rounded').classes('w-48 text-xs')
            elif action == 'Cast Data Type':
                self.wrangler_param_col = ui.select(cols, value=first_col, label='Target Column').props('dense outlined rounded').classes('w-48 text-xs')
                self.wrangler_param_dtype = ui.select(WranglerEngine.get_supported_dtypes(), value='String', label='Target Type').props('dense outlined rounded').classes('w-40 text-xs')
            elif action == 'Drop Column':
                self.wrangler_param_col = ui.select(cols, value=first_col, label='Column to Remove').props('dense outlined rounded').classes('w-56 text-xs')
            elif action == 'Fill Null Values':
                self.wrangler_param_col = ui.select(cols, value=first_col, label='Target Column').props('dense outlined rounded').classes('w-48 text-xs')
                self.wrangler_param_strat = ui.select(['constant', 'zero', 'mean', 'forward', 'backward'], value='zero', label='Strategy').props('dense outlined rounded').classes('w-36 text-xs')
                self.wrangler_param_val = ui.input(label='Fill Value (if constant)', value='0').props('dense outlined rounded').classes('w-44 text-xs')
            elif action == 'Trim String Whitespace':
                self.wrangler_param_col = ui.select(['All String Columns'] + cols, value='All String Columns', label='Columns').props('dense outlined rounded').classes('w-52 text-xs')
                self.wrangler_param_mode = ui.select(['both', 'left', 'right'], value='both', label='Trim Mode').props('dense outlined rounded').classes('w-32 text-xs')
            elif action == 'Replace Value':
                self.wrangler_param_col = ui.select(cols, value=first_col, label='Target Column').props('dense outlined rounded').classes('w-44 text-xs')
                self.wrangler_param_find = ui.input(label='Find Value', placeholder='Search pattern').props('dense outlined rounded').classes('w-40 text-xs')
                self.wrangler_param_replace = ui.input(label='Replace With', placeholder='Replacement text').props('dense outlined rounded').classes('w-40 text-xs')
            elif action == 'Filter Rows':
                self.wrangler_param_col = ui.select(cols, value=first_col, label='Filter Column').props('dense outlined rounded').classes('w-44 text-xs')
                self.wrangler_param_op = ui.select(['==', '!=', '>', '>=', '<', '<=', 'contains', 'is_null', 'is_not_null'], value='==', label='Condition').props('dense outlined rounded').classes('w-32 text-xs')
                self.wrangler_param_val = ui.input(label='Comparison Value', placeholder='value').props('dense outlined rounded').classes('w-40 text-xs')
            elif action == 'Calculated Column (Polars Formula)':
                self.wrangler_param_new = ui.input(label='New Column Name', placeholder='e.g. margin_pct').props('dense outlined rounded').classes('w-44 text-xs')
                self.wrangler_param_expr = ui.input(label='Polars Formula', placeholder="col('A') / col('B') * 100").props('dense outlined rounded').classes('w-72 text-xs font-mono')

    def _add_wrangler_step(self):
        """Add configured step to pipeline list."""
        action = self.cmb_wrangler_action.value if self.cmb_wrangler_action else ''
        step_id = str(len(self.wrangler_steps) + 1)
        step = None

        if action == 'Rename Column':
            old_c = getattr(self, 'wrangler_param_col', None).value if hasattr(self, 'wrangler_param_col') else None
            new_c = (getattr(self, 'wrangler_param_new', None).value or '').strip() if hasattr(self, 'wrangler_param_new') else None
            if not old_c or not new_c:
                ui.notify('Please specify both source and new column names', type='warning')
                return
            step = TransformStep(id=step_id, action=TransformAction.RENAME, params={'old_col': old_c, 'new_col': new_c}, description=f"Rename '{old_c}' -> '{new_c}'")

        elif action == 'Cast Data Type':
            col = getattr(self, 'wrangler_param_col', None).value if hasattr(self, 'wrangler_param_col') else None
            dtype = getattr(self, 'wrangler_param_dtype', None).value if hasattr(self, 'wrangler_param_dtype') else 'String'
            if not col:
                ui.notify('Please select a column to cast', type='warning')
                return
            step = TransformStep(id=step_id, action=TransformAction.CAST, params={'col': col, 'dtype': dtype}, description=f"Cast '{col}' to {dtype}")

        elif action == 'Drop Column':
            col = getattr(self, 'wrangler_param_col', None).value if hasattr(self, 'wrangler_param_col') else None
            if not col:
                ui.notify('Please select a column to drop', type='warning')
                return
            step = TransformStep(id=step_id, action=TransformAction.DROP, params={'cols': [col]}, description=f"Drop column '{col}'")

        elif action == 'Fill Null Values':
            col = getattr(self, 'wrangler_param_col', None).value if hasattr(self, 'wrangler_param_col') else None
            strat = getattr(self, 'wrangler_param_strat', None).value if hasattr(self, 'wrangler_param_strat') else 'zero'
            val = getattr(self, 'wrangler_param_val', None).value if hasattr(self, 'wrangler_param_val') else ''
            if not col:
                ui.notify('Please select a column to fill', type='warning')
                return
            step = TransformStep(id=step_id, action=TransformAction.FILL_NULL, params={'col': col, 'strategy': strat, 'value': val}, description=f"Fill nulls in '{col}' ({strat})")

        elif action == 'Trim String Whitespace':
            col = getattr(self, 'wrangler_param_col', None).value if hasattr(self, 'wrangler_param_col') else 'All String Columns'
            mode = getattr(self, 'wrangler_param_mode', None).value if hasattr(self, 'wrangler_param_mode') else 'both'
            cols = [] if col == 'All String Columns' else [col]
            desc = "Trim whitespace in all strings" if not cols else f"Trim whitespace in '{col}'"
            step = TransformStep(id=step_id, action=TransformAction.TRIM_STRINGS, params={'cols': cols, 'mode': mode}, description=desc)

        elif action == 'Replace Value':
            col = getattr(self, 'wrangler_param_col', None).value if hasattr(self, 'wrangler_param_col') else None
            f_val = getattr(self, 'wrangler_param_find', None).value if hasattr(self, 'wrangler_param_find') else ''
            r_val = getattr(self, 'wrangler_param_replace', None).value if hasattr(self, 'wrangler_param_replace') else ''
            if not col or f_val == '':
                ui.notify('Please specify column and search value', type='warning')
                return
            step = TransformStep(id=step_id, action=TransformAction.REPLACE_VALUE, params={'col': col, 'find_value': f_val, 'replace_value': r_val}, description=f"In '{col}', replace '{f_val}' with '{r_val}'")

        elif action == 'Filter Rows':
            col = getattr(self, 'wrangler_param_col', None).value if hasattr(self, 'wrangler_param_col') else None
            op = getattr(self, 'wrangler_param_op', None).value if hasattr(self, 'wrangler_param_op') else '=='
            val = getattr(self, 'wrangler_param_val', None).value if hasattr(self, 'wrangler_param_val') else ''
            if not col:
                ui.notify('Please select a filter column', type='warning')
                return
            step = TransformStep(id=step_id, action=TransformAction.FILTER, params={'col': col, 'op': op, 'value': val}, description=f"Filter rows where '{col}' {op} '{val}'")

        elif action == 'Calculated Column (Polars Formula)':
            new_c = (getattr(self, 'wrangler_param_new', None).value or '').strip() if hasattr(self, 'wrangler_param_new') else None
            expr = (getattr(self, 'wrangler_param_expr', None).value or '').strip() if hasattr(self, 'wrangler_param_expr') else None
            if not new_c or not expr:
                ui.notify('Please specify new column name and Polars expression formula', type='warning')
                return
            step = TransformStep(id=step_id, action=TransformAction.CALCULATED_COL, params={'new_col': new_c, 'expr': expr}, description=f"Formula: '{new_c}' = {expr}")

        if step:
            self.wrangler_steps.append(step)
            self._render_wrangler_step_list()
            ui.notify(f"Added step: {step.description}", type='positive')

    def _render_wrangler_step_list(self):
        """Render list of active transformation steps with toggle and remove buttons."""
        if not hasattr(self, 'wrangler_steps_container') or not self.wrangler_steps_container:
            return
        self.wrangler_steps_container.clear()
        if hasattr(self, 'lbl_wrangler_steps_count') and self.lbl_wrangler_steps_count:
            self.lbl_wrangler_steps_count.set_text(f"{len(self.wrangler_steps)} Steps")

        if not self.wrangler_steps:
            with self.wrangler_steps_container:
                ui.label('No transformation steps added yet. Configure an action above to start building your pipeline.').classes('text-xs text-gray-400 italic py-2')
            return

        with self.wrangler_steps_container:
            for idx, step in enumerate(self.wrangler_steps):
                with ui.element('div').classes('w-full flex items-center justify-between p-2.5 rounded-xl bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800'):
                    with ui.row().classes('items-center gap-3'):
                        ui.badge(str(idx + 1), color='indigo').props('rounded').classes('text-xs font-mono')
                        ui.badge(step.action.value.upper(), color='primary').props('rounded outline').classes('text-[10px] font-bold')
                        ui.label(step.description).classes('text-xs font-semibold')
                    with ui.row().classes('items-center gap-2'):
                        cb = ui.checkbox(value=step.enabled).props('dense size="sm"')
                        cb.on_value_change(lambda e, s=step: setattr(s, 'enabled', e.value))
                        ui.button(icon='delete', on_click=lambda _, i=idx: self._remove_wrangler_step(i)).props('flat round dense size="sm"').classes('text-rose-400')

    def _remove_wrangler_step(self, idx: int):
        if 0 <= idx < len(self.wrangler_steps):
            removed = self.wrangler_steps.pop(idx)
            self._render_wrangler_step_list()
            ui.notify(f"Removed step: {removed.description}", type='info')

    def _clear_wrangler_steps(self):
        self.wrangler_steps.clear()
        self._render_wrangler_step_list()
        ui.notify('Cleared all pipeline steps', type='info')

    def _execute_wrangler_pipeline(self):
        """Execute active transformation steps against active table and display preview."""
        if not self.active_table:
            ui.notify('No active dataset loaded', type='warning')
            return

        df = self.current_df
        if df is None:
            try:
                df = self.session.query_engine.execute(f'SELECT * FROM "{self.active_table}" LIMIT 25000')
            except Exception as ex:
                ui.notify(f"Could not load table data: {ex}", type='negative')
                return

        res_df, err = self.wrangler.apply_pipeline(df, self.wrangler_steps)
        if err:
            ui.notify(err, type='negative')
            return

        self._last_wrangled_df = res_df

        # Generate code scripts
        if hasattr(self, 'txt_wrangler_polars') and self.txt_wrangler_polars:
            self.txt_wrangler_polars.content = self.wrangler.generate_polars_code(self.active_table, self.wrangler_steps)
        if hasattr(self, 'txt_wrangler_sql') and self.txt_wrangler_sql:
            self.txt_wrangler_sql.content = self.wrangler.generate_sql_code(self.active_table, self.wrangler_steps)
        if hasattr(self, 'txt_wrangler_dbt') and self.txt_wrangler_dbt:
            self.txt_wrangler_dbt.content = self.wrangler.generate_dbt_model(self.active_table, self.wrangler_steps)

        # Render Data Preview Table
        if hasattr(self, 'wrangler_preview_container') and self.wrangler_preview_container:
            self.wrangler_preview_container.clear()
            with self.wrangler_preview_container:
                with ui.row().classes('items-center gap-3 pb-2'):
                    ui.badge(f"Transformed Rows: {res_df.shape[0]:,}", color='emerald').props('rounded outline').classes('text-xs font-mono')
                    ui.badge(f"Columns: {res_df.shape[1]}", color='indigo').props('rounded outline').classes('text-xs font-mono')
                    ui.badge(f"Applied Steps: {sum(1 for s in self.wrangler_steps if s.enabled)}", color='primary').props('rounded outline').classes('text-xs font-mono')

                preview_df = res_df.head(100)
                columns = [{'name': c, 'label': c, 'field': c, 'sortable': True} for c in preview_df.columns]
                rows = preview_df.to_dicts()
                ui.table(columns=columns, rows=rows, pagination={'rowsPerPage': 15}).classes('w-full border border-gray-200 dark:border-gray-800 rounded-xl')

        ui.notify('Pipeline executed successfully!', type='positive')

    def _save_wrangler_table(self):
        """Save transformed dataframe as a new dataset in catalog and DuckDB."""
        if not hasattr(self, '_last_wrangled_df') or self._last_wrangled_df is None:
            self._execute_wrangler_pipeline()

        if not hasattr(self, '_last_wrangled_df') or self._last_wrangled_df is None:
            ui.notify('Please execute pipeline first', type='warning')
            return

        base_tbl = self.active_table or 'table'
        new_name = f"{base_tbl}_clean"
        counter = 1
        while new_name in self.datasets:
            new_name = f"{base_tbl}_clean_{counter}"
            counter += 1

        self.session.query_engine.register_table(new_name, self._last_wrangled_df)
        self.datasets[new_name] = {
            'table_name': new_name,
            'display_name': new_name,
            'format': 'Polars Transform',
            'file_name': f"{new_name}.parquet",
            'file_path': '',
            'df': self._last_wrangled_df,
            'is_multi_file': False,
        }
        save_catalog_registry(self.datasets)
        self.set_active_dataset(new_name)
        ui.notify(f"Created and activated new table '{new_name}'!", type='positive')

    def _update_wrangler_ui(self):
        """Synchronize wrangler UI with active table."""
        if hasattr(self, 'lbl_wrangler_table') and self.lbl_wrangler_table:
            self.lbl_wrangler_table.set_text(self.active_table or 'No dataset')
        self._on_wrangler_action_change()

    # ==========================================
    # NEXT-GEN STUDIO 2: DATASET DIFF & COMPARISON
    # ==========================================
    def _render_diff_page(self):
        """Dataset Comparison & Snapshot Diff Studio."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Dataset Comparison & Snapshot Diff Studio').classes('text-lg font-bold')
                    ui.label('Compare schema changes, record mutations (added, deleted, modified), and value drift between two tables').classes('text-xs text-gray-500')

            with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-3'):
                with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                    self.cmb_diff_table_a = ui.select([], label='Base Table (A)').props('dense outlined rounded').classes('w-60 text-xs')
                    self.cmb_diff_table_b = ui.select([], label='Target / Snapshot (B)').props('dense outlined rounded').classes('w-60 text-xs')
                    self.cmb_diff_key = ui.select([], label='Key Column (Auto-Detect)').props('dense outlined rounded').classes('w-56 text-xs')
                    ui.button('Compare Datasets', icon='compare_arrows', on_click=self._execute_dataset_diff).classes('modern-btn-primary text-xs font-bold')

            self.container_diff_results = ui.column().classes('w-full gap-4')

    def _update_diff_dropdowns(self):
        """Update tables and keys in Diff Studio."""
        tbls = list(self.datasets.keys())
        if hasattr(self, 'cmb_diff_table_a') and self.cmb_diff_table_a:
            self.cmb_diff_table_a.set_options(tbls)
            if tbls and not self.cmb_diff_table_a.value:
                self.cmb_diff_table_a.value = tbls[0]
        if hasattr(self, 'cmb_diff_table_b') and self.cmb_diff_table_b:
            self.cmb_diff_table_b.set_options(tbls)
            if len(tbls) > 1 and not self.cmb_diff_table_b.value:
                self.cmb_diff_table_b.value = tbls[1]
            elif tbls and not self.cmb_diff_table_b.value:
                self.cmb_diff_table_b.value = tbls[0]

        cols = self._get_current_columns()
        if hasattr(self, 'cmb_diff_key') and self.cmb_diff_key:
            self.cmb_diff_key.set_options(['Auto-Detect'] + cols)
            if not self.cmb_diff_key.value:
                self.cmb_diff_key.value = 'Auto-Detect'

    def _execute_dataset_diff(self):
        """Execute diff comparison between Table A and Table B."""
        ta = self.cmb_diff_table_a.value if self.cmb_diff_table_a else None
        tb = self.cmb_diff_table_b.value if self.cmb_diff_table_b else None
        key_col = self.cmb_diff_key.value if self.cmb_diff_key else None
        if key_col == 'Auto-Detect':
            key_col = None

        if not ta or not tb:
            ui.notify('Please select both Table A and Table B to compare', type='warning')
            return

        report = self.differ.diff_tables(ta, tb, key_column=key_col)

        if not hasattr(self, 'container_diff_results') or not self.container_diff_results:
            return
        self.container_diff_results.clear()

        with self.container_diff_results:
            # 1. Summary Metrics Strip
            with ui.element('div').classes('grid grid-cols-2 md:grid-cols-4 lg:grid-cols-6 gap-3 w-full'):
                with ui.element('div').classes('metric-box p-3'):
                    ui.label('Rows in A').classes('text-[11px] text-gray-400')
                    ui.label(f"{report.rows_a:,}").classes('text-base font-bold')
                with ui.element('div').classes('metric-box p-3'):
                    ui.label('Rows in B').classes('text-[11px] text-gray-400')
                    ui.label(f"{report.rows_b:,}").classes('text-base font-bold')
                with ui.element('div').classes('metric-box p-3'):
                    ui.label('Row Delta').classes('text-[11px] text-gray-400')
                    delta_color = 'text-emerald-500' if report.row_delta >= 0 else 'text-rose-500'
                    ui.label(f"{report.row_delta:+,} ({report.row_delta_pct:+}%)").classes(f'text-base font-bold {delta_color}')
                with ui.element('div').classes('metric-box p-3'):
                    ui.label('Added Keys').classes('text-[11px] text-emerald-400')
                    ui.label(f"{report.added_keys_count:,}").classes('text-base font-bold text-emerald-500')
                with ui.element('div').classes('metric-box p-3'):
                    ui.label('Deleted Keys').classes('text-[11px] text-rose-400')
                    ui.label(f"{report.deleted_keys_count:,}").classes('text-base font-bold text-rose-500')
                with ui.element('div').classes('metric-box p-3'):
                    ui.label('Modified Rows').classes('text-[11px] text-amber-400')
                    ui.label(f"{report.modified_rows_count:,}").classes('text-base font-bold text-amber-500')

            # 2. Schema Comparison Table
            with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-2'):
                ui.label('SCHEMA DRIFT & COLUMN ALIGNMENT').classes('text-xs font-bold text-gray-400 tracking-wider')
                schema_cols = [
                    {'name': 'column', 'label': 'Column Name', 'field': 'column', 'sortable': True},
                    {'name': 'status', 'label': 'Status', 'field': 'status', 'sortable': True},
                    {'name': 'dtype_a', 'label': 'Type in Table A', 'field': 'dtype_a'},
                    {'name': 'dtype_b', 'label': 'Type in Table B', 'field': 'dtype_b'},
                ]
                schema_rows = [
                    {'column': c.column, 'status': c.status, 'dtype_a': c.dtype_a or '-', 'dtype_b': c.dtype_b or '-'}
                    for c in report.column_diffs
                ]
                ui.table(columns=schema_cols, rows=schema_rows, pagination={'rowsPerPage': 10}).classes('w-full')

            # 3. Sample Modified Rows
            if report.sample_changes:
                with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-2'):
                    ui.label('SAMPLE MODIFIED VALUES').classes('text-xs font-bold text-gray-400 tracking-wider')
                    change_cols = [
                        {'name': 'key_value', 'label': f'Key ({report.key_column})', 'field': 'key_value'},
                        {'name': 'column', 'label': 'Column Changed', 'field': 'column'},
                        {'name': 'val_a', 'label': 'Old Value (A)', 'field': 'val_a'},
                        {'name': 'val_b', 'label': 'New Value (B)', 'field': 'val_b'},
                    ]
                    change_rows = [
                        {'key_value': str(sc.key_value), 'column': sc.column, 'val_a': str(sc.val_a), 'val_b': str(sc.val_b)}
                        for sc in report.sample_changes[:25]
                    ]
                    ui.table(columns=change_cols, rows=change_rows, pagination={'rowsPerPage': 10}).classes('w-full')

            # 4. DuckDB Drilldown SQL Queries
            with ui.row().classes('w-full items-center justify-between'):
                ui.label('DUCKDB DRILLDOWN QUERIES').classes('text-xs font-bold text-gray-400 tracking-wider')

            with ui.tabs().classes('w-full') as d_tabs:
                t_add = ui.tab('Added Rows SQL', icon='add_circle')
                t_del = ui.tab('Deleted Rows SQL', icon='remove_circle')
                t_mod = ui.tab('Modified Rows SQL', icon='edit')

            with ui.tab_panels(d_tabs, value=t_add).classes('w-full p-0 bg-transparent'):
                with ui.tab_panel(t_add).classes('p-0 pt-2 gap-2'):
                    with ui.row().classes('w-full justify-end'):
                        ui.button('Copy SQL', icon='content_copy', on_click=lambda: self._copy_text(report.drilldown_sql_added)).props('flat dense').classes('brand-badge text-xs')
                    ui.code(report.drilldown_sql_added or '-- No added rows', language='sql').classes('w-full p-3 font-mono text-xs')
                with ui.tab_panel(t_del).classes('p-0 pt-2 gap-2'):
                    with ui.row().classes('w-full justify-end'):
                        ui.button('Copy SQL', icon='content_copy', on_click=lambda: self._copy_text(report.drilldown_sql_deleted)).props('flat dense').classes('brand-badge text-xs')
                    ui.code(report.drilldown_sql_deleted or '-- No deleted rows', language='sql').classes('w-full p-3 font-mono text-xs')
                with ui.tab_panel(t_mod).classes('p-0 pt-2 gap-2'):
                    with ui.row().classes('w-full justify-end'):
                        ui.button('Copy SQL', icon='content_copy', on_click=lambda: self._copy_text(report.drilldown_sql_modified)).props('flat dense').classes('brand-badge text-xs')
                    ui.code(report.drilldown_sql_modified or '-- No modified rows', language='sql').classes('w-full p-3 font-mono text-xs')

        ui.notify('Dataset comparison completed!', type='positive')

    # ==========================================
    # NEXT-GEN STUDIO 3: PII & PRIVACY GOVERNANCE
    # ==========================================
    def _render_pii_page(self):
        """PII Detection & Privacy Governance Studio."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('PII Detection & Privacy Governance Studio').classes('text-lg font-bold')
                    ui.label('Automated regex scanning for sensitive emails, phone numbers, SSNs, credit cards, and one-click tokenization').classes('text-xs text-gray-500')

            with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-3'):
                with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                    self.cmb_pii_table = ui.select([], label='Target Dataset').props('dense outlined rounded').classes('w-64 text-xs')
                    ui.button('Scan Table for Sensitive PII', icon='policy', on_click=self._execute_pii_scan).classes('modern-btn-primary text-xs font-bold')

            self.container_pii_results = ui.column().classes('w-full gap-4')

    def _update_pii_ui(self):
        """Refresh PII target table choices."""
        tbls = list(self.datasets.keys())
        if hasattr(self, 'cmb_pii_table') and self.cmb_pii_table:
            self.cmb_pii_table.set_options(tbls)
            if self.active_table and self.active_table in tbls:
                self.cmb_pii_table.value = self.active_table
            elif tbls and not self.cmb_pii_table.value:
                self.cmb_pii_table.value = tbls[0]

    def _execute_pii_scan(self):
        """Scan selected table for PII patterns."""
        tbl = self.cmb_pii_table.value if self.cmb_pii_table else self.active_table
        if not tbl or tbl not in self.datasets:
            ui.notify('Please select a dataset to scan', type='warning')
            return

        report = self.governance.scan_table(tbl)
        self._last_pii_report = report

        if not hasattr(self, 'container_pii_results') or not self.container_pii_results:
            return
        self.container_pii_results.clear()

        with self.container_pii_results:
            # Summary Banner
            with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-3'):
                with ui.row().classes('w-full items-center justify-between'):
                    with ui.row().classes('items-center gap-3'):
                        risk_color = {'CRITICAL': 'negative', 'HIGH': 'warning', 'MEDIUM': 'amber', 'CLEAN': 'positive'}.get(report.risk_level, 'info')
                        ui.badge(f"RISK: {report.risk_level}", color=risk_color).props('rounded').classes('font-bold text-xs')
                        ui.label(f"Scanned {report.scanned_columns} columns across {report.total_rows:,} rows").classes('text-xs text-gray-400')
                    ui.badge(f"{report.pii_columns_count} Flagged Columns", color='indigo').props('rounded outline').classes('font-mono text-xs')

            if not report.findings:
                with ui.card().classes('w-full p-8 items-center justify-center gap-2'):
                    ui.icon('verified_user', size='36px').classes('text-emerald-500')
                    ui.label('No PII or sensitive patterns detected! Dataset is clean.').classes('text-sm font-bold text-emerald-500')
                return

            # Findings & Masking Controls
            ui.label('SENSITIVE COLUMNS & MASKING ACTIONS').classes('text-xs font-bold text-gray-400 tracking-wider')
            self._pii_mask_rules: dict[str, MaskMethod] = {}

            with ui.column().classes('w-full gap-2'):
                for finding in report.findings:
                    with ui.element('div').classes('w-full flex items-center justify-between p-3 rounded-xl bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 flex-wrap gap-2'):
                        with ui.row().classes('items-center gap-3'):
                            ui.badge(finding.detected_type.value, color='negative').props('rounded outline').classes('text-xs font-bold')
                            with ui.column().classes('gap-0'):
                                ui.label(finding.column).classes('text-sm font-bold')
                                samples_str = ", ".join(f"'{s}'" for s in finding.sample_values)
                                ui.label(f"Matches: {finding.match_pct}% | Samples: {samples_str}").classes('text-[11px] text-gray-400')

                        with ui.row().classes('items-center gap-2'):
                            sel = ui.select(
                                [
                                    MaskMethod.REDACT_ASTERISK.value,
                                    MaskMethod.HASH_SHA256.value,
                                    MaskMethod.PARTIAL_LAST_4.value,
                                    MaskMethod.NULLIFY.value,
                                ],
                                value=finding.suggested_mask.value,
                                label='Masking Method'
                            ).props('dense outlined rounded').classes('w-56 text-xs')
                            self._pii_mask_rules[finding.column] = finding.suggested_mask
                            sel.on_value_change(lambda e, col=finding.column: self._pii_mask_rules.update({col: MaskMethod(e.value)}))

            # Action bar: Apply masking & Register sanitized table
            with ui.row().classes('w-full items-center justify-between pt-2'):
                ui.label('Sanitizing replaces sensitive values with deterministic hashes or redact tokens.').classes('text-xs text-gray-400')
                ui.button('Sanitize & Register Clean Table', icon='security', on_click=self._execute_pii_masking).classes('modern-btn-primary text-xs font-bold')

        ui.notify(f"PII Scan completed: {report.pii_columns_count} columns flagged", type='warning' if report.pii_columns_count else 'positive')

    def _execute_pii_masking(self):
        """Execute column masking and create clean table."""
        tbl = self.cmb_pii_table.value if self.cmb_pii_table else self.active_table
        if not tbl or not hasattr(self, '_pii_mask_rules') or not self._pii_mask_rules:
            ui.notify('No masking rules configured', type='warning')
            return

        df = self.current_df
        if df is None:
            try:
                df = self.session.query_engine.execute(f'SELECT * FROM "{tbl}" LIMIT 50000')
            except Exception as ex:
                ui.notify(f"Could not load data: {ex}", type='negative')
                return

        masked_df = self.governance.mask_dataframe(df, self._pii_mask_rules)
        new_tbl = f"{tbl}_sanitized"
        self.session.query_engine.register_table(new_tbl, masked_df)
        self.datasets[new_tbl] = {
            'table_name': new_tbl,
            'display_name': new_tbl,
            'format': 'Sanitized (PII Free)',
            'file_name': f"{new_tbl}.parquet",
            'file_path': '',
            'df': masked_df,
            'is_multi_file': False,
        }
        save_catalog_registry(self.datasets)
        self.set_active_dataset(new_tbl)
        ui.notify(f"Sanitized dataset created as '{new_tbl}' and set as active!", type='positive')

    # ==========================================
    # NEXT-GEN STUDIO 4: GEOSPATIAL & TIME-SERIES
    # ==========================================
    def _render_geotime_page(self):
        """Geospatial Mapping & Time-Series Studio."""
        with ui.card().classes('w-full p-5 modern-card gap-5'):
            with ui.row().classes('w-full items-center justify-between'):
                with ui.column().classes('gap-0'):
                    ui.label('Geospatial & Time-Series Analytics Studio').classes('text-lg font-bold')
                    ui.label('Explore coordinate data on maps, resample temporal rollups, and detect anomalies').classes('text-xs text-gray-500')

            with ui.tabs().classes('w-full') as tabs:
                tab_geo = ui.tab('Geospatial Map', icon='map')
                tab_ts = ui.tab('Time-Series Decomposition', icon='show_chart')

            with ui.tab_panels(tabs, value=tab_geo).classes('w-full p-0 bg-transparent'):
                with ui.tab_panel(tab_geo).classes('p-0 pt-3 gap-4'):
                    with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-3'):
                        with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                            self.cmb_geo_lat = ui.select([], label='Latitude Column').props('dense outlined rounded').classes('w-52 text-xs')
                            self.cmb_geo_lon = ui.select([], label='Longitude Column').props('dense outlined rounded').classes('w-52 text-xs')
                            self.cmb_geo_color = ui.select([], label='Color Metric (Optional)').props('dense outlined rounded').classes('w-52 text-xs')
                            ui.button('Render Interactive Map', icon='public', on_click=self._execute_geotime_map).classes('modern-btn-primary text-xs font-bold')
                    self.container_geotime_map = ui.column().classes('w-full min-h-[500px]')

                with ui.tab_panel(tab_ts).classes('p-0 pt-3 gap-4'):
                    with ui.card().classes('w-full p-4 bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 rounded-xl gap-3'):
                        with ui.row().classes('w-full items-center gap-3 flex-wrap'):
                            self.cmb_ts_time = ui.select([], label='Time / Date Column').props('dense outlined rounded').classes('w-52 text-xs')
                            self.cmb_ts_metric = ui.select([], label='Numeric Metric Column').props('dense outlined rounded').classes('w-52 text-xs')
                            self.cmb_ts_interval = ui.select(['1h', '1d', '1w', '1mo', '1q', '1y'], value='1d', label='Rollup Interval').props('dense outlined rounded').classes('w-36 text-xs')
                            self.cmb_ts_agg = ui.select(['Sum', 'Mean', 'Min', 'Max', 'Count'], value='Sum', label='Aggregation').props('dense outlined rounded').classes('w-36 text-xs')
                            ui.button('Analyze & Decompose', icon='auto_graph', on_click=self._execute_geotime_ts).classes('modern-btn-primary text-xs font-bold')
                    self.container_geotime_ts = ui.column().classes('w-full min-h-[500px]')

    def _update_geotime_ui(self):
        """Auto-detect spatial and temporal columns and update dropdowns."""
        cols = self._get_current_columns()
        df = self.current_df

        # Geo auto-detection
        spatial = self.geo_timeseries.detect_spatial_columns(df) if df is not None else None
        if hasattr(self, 'cmb_geo_lat') and self.cmb_geo_lat:
            self.cmb_geo_lat.set_options(cols)
            if spatial and spatial.lat_col:
                self.cmb_geo_lat.value = spatial.lat_col
            elif cols and not self.cmb_geo_lat.value:
                self.cmb_geo_lat.value = cols[0]

        if hasattr(self, 'cmb_geo_lon') and self.cmb_geo_lon:
            self.cmb_geo_lon.set_options(cols)
            if spatial and spatial.lon_col:
                self.cmb_geo_lon.value = spatial.lon_col
            elif len(cols) > 1 and not self.cmb_geo_lon.value:
                self.cmb_geo_lon.value = cols[1]

        if hasattr(self, 'cmb_geo_color') and self.cmb_geo_color:
            self.cmb_geo_color.set_options(['None'] + cols)
            if not self.cmb_geo_color.value:
                self.cmb_geo_color.value = 'None'

        # Time auto-detection
        time_cands = self.geo_timeseries.detect_time_dimensions(df) if df is not None else []
        if hasattr(self, 'cmb_ts_time') and self.cmb_ts_time:
            self.cmb_ts_time.set_options(cols)
            if time_cands:
                self.cmb_ts_time.value = time_cands[0].time_col
            elif cols and not self.cmb_ts_time.value:
                self.cmb_ts_time.value = cols[0]

        if hasattr(self, 'cmb_ts_metric') and self.cmb_ts_metric:
            self.cmb_ts_metric.set_options(cols)
            if time_cands and time_cands[0].numeric_cols:
                self.cmb_ts_metric.value = time_cands[0].numeric_cols[0]
            elif cols and not self.cmb_ts_metric.value:
                self.cmb_ts_metric.value = cols[0]

    def _execute_geotime_map(self):
        """Render geospatial Plotly Map."""
        lat = self.cmb_geo_lat.value if self.cmb_geo_lat else None
        lon = self.cmb_geo_lon.value if self.cmb_geo_lon else None
        col = self.cmb_geo_color.value if self.cmb_geo_color and self.cmb_geo_color.value != 'None' else None

        if not lat or not lon:
            ui.notify('Please select both Latitude and Longitude columns', type='warning')
            return

        df = self.current_df
        if df is None:
            try:
                df = self.session.query_engine.execute(f'SELECT * FROM "{self.active_table}" LIMIT 10000')
            except Exception as ex:
                ui.notify(f"Could not load data: {ex}", type='negative')
                return

        fig = self.geo_timeseries.create_geo_map(df, lat, lon, color_col=col, dark_mode=self.dark_mode.value)
        if hasattr(self, 'container_geotime_map') and self.container_geotime_map:
            self.container_geotime_map.clear()
            with self.container_geotime_map:
                ui.plotly(fig).classes('w-full h-[550px]')
        ui.notify('Interactive map rendered!', type='positive')

    def _execute_geotime_ts(self):
        """Execute time-series rollup, rolling moving average, and anomaly detection."""
        t_col = self.cmb_ts_time.value if self.cmb_ts_time else None
        m_col = self.cmb_ts_metric.value if self.cmb_ts_metric else None
        interval = self.cmb_ts_interval.value if hasattr(self, 'cmb_ts_interval') and self.cmb_ts_interval else '1d'
        agg = (self.cmb_ts_agg.value if hasattr(self, 'cmb_ts_agg') and self.cmb_ts_agg else 'Sum').lower()

        if not t_col or not m_col:
            ui.notify('Please select Time and Metric columns', type='warning')
            return

        df = self.current_df
        if df is None:
            try:
                df = self.session.query_engine.execute(f'SELECT * FROM "{self.active_table}" LIMIT 50000')
            except Exception as ex:
                ui.notify(f"Could not load data: {ex}", type='negative')
                return

        try:
            fig, res_df, anomalies = self.geo_timeseries.resample_and_decompose(
                df,
                time_col=t_col,
                metric_col=m_col,
                rollup_interval=interval,
                agg_func=agg,
                dark_mode=self.dark_mode.value
            )
            if hasattr(self, 'container_geotime_ts') and self.container_geotime_ts:
                self.container_geotime_ts.clear()
                with self.container_geotime_ts:
                    with ui.row().classes('items-center gap-2 pb-2'):
                        ui.badge(f"{res_df.shape[0]:,} Periods", color='indigo').props('rounded outline').classes('text-xs font-mono')
                        ui.badge(f"{anomalies} Anomalies Detected", color='negative' if anomalies > 0 else 'positive').props('rounded outline').classes('text-xs font-bold')
                    ui.plotly(fig).classes('w-full h-[550px]')
            ui.notify('Time-series decomposition generated!', type='positive')
        except Exception as ex:
            ui.notify(f"Time-series error: {str(ex)}", type='negative')

    def _copy_text(self, text: str, msg: str = "Copied to clipboard!"):
        """Helper to copy text to user clipboard."""
        if not text:
            return
        try:
            ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(text)});')
        except Exception:
            pass
        try:
            ui.notify(msg, type='positive')
        except Exception:
            pass

    # ==========================================
    # DATA VIEWS UPDATERS
    # ==========================================
    def _update_status(self, text: str, variant: str = 'positive'):
        """Update top status indicator."""
        if self.lbl_status:
            self.lbl_status.set_text(text)
            color_map = {
                'positive': ('text-emerald-600 dark:text-emerald-400', 'bg-emerald-500'),
                'warning': ('text-amber-600 dark:text-amber-400', 'bg-amber-500'),
                'negative': ('text-rose-600 dark:text-rose-400', 'bg-rose-500'),
                'info': ('text-indigo-600 dark:text-indigo-400', 'bg-indigo-500'),
            }
            txt_color, dot_color = color_map.get(variant, color_map['positive'])
            self.lbl_status.classes(remove='text-emerald-600 text-amber-600 text-rose-600 text-indigo-600 dark:text-emerald-400 dark:text-amber-400 dark:text-rose-400 dark:text-indigo-400', add=txt_color)
            self.status_indicator.classes(remove='bg-emerald-500 bg-amber-500 bg-rose-500 bg-indigo-500', add=dot_color)

    def _update_data_table(self):
        """Populate Data Preview table from active dataset."""
        if not self.datatable:
            return
        df = self.current_df
        if df is None or len(df) == 0:
            return

        if self.lbl_explorer_dataset:
            fmt = self.datasets[self.active_table]['format']
            fname = self.datasets[self.active_table]['file_name']
            self.lbl_explorer_dataset.set_text(f"[{fmt}] {fname}")

        columns = [{'name': col, 'label': col, 'field': col, 'align': 'left', 'sortable': True} for col in df.columns]
        preview_data = df.head(int(self.num_preview_rows.value if self.num_preview_rows else 100))
        self.datatable.columns = columns
        self.datatable.rows = preview_data.to_dicts()
        self.datatable.update()

    def _refresh_data(self):
        """Handle view mode & row count changes."""
        if not self.datatable:
            return
        df = self.current_df
        if df is None:
            try:
                ui.notify('No active dataset', type='warning')
            except Exception:
                pass
            return

        mode = self.cmb_view_mode.value if self.cmb_view_mode else 'Head'
        n_rows = int(self.num_preview_rows.value if self.num_preview_rows else 100)

        if mode == 'Tail':
            subset = df.tail(n_rows)
        elif mode == 'Sample':
            subset = df.sample(min(n_rows, len(df)), seed=42)
        else:
            subset = df.head(n_rows)

        self.datatable.rows = subset.to_dicts()
        self.datatable.update()
        try:
            ui.notify(f'Displaying {len(subset)} rows ({mode} view)', type='info')
        except Exception:
            pass

    def _update_schema_tab(self):
        """Populate Schema tab for active dataset."""
        if not self.table_schema:
            return
        meta = self.current_metadata
        if not meta:
            return

        schema_rows = []
        for i, col in enumerate(meta.schema):
            nc_str = f"{col.null_count:,}" if col.null_count is not None else ("✓ 0" if not col.nullable else "-")
            schema_rows.append({
                'index': i + 1,
                'name': col.name,
                'dtype': col.dtype,
                'nullable': '✓ Yes' if col.nullable else '✗ No',
                'null_count': nc_str,
                'min_val': col.min_val or 'N/A',
                'max_val': col.max_val or 'N/A'
            })
        self.table_schema.rows = schema_rows
        self.table_schema.update()

    def _update_row_groups_tab(self):
        """Populate Row Groups tab for active dataset."""
        if not self.container_row_groups:
            return
        meta = self.current_metadata
        if not meta:
            return

        self.container_row_groups.clear()
        with self.container_row_groups:
            d = self.datasets.get(self.active_table, {})
            fmt = d.get('format', 'Parquet')
            if fmt == 'CSV':
                with ui.card().classes('w-full p-4 modern-card gap-2'):
                    ui.label('CSV Flat File Structure').classes('font-bold text-sm')
                    ui.label(f"Single continuous columnar table with {meta.num_rows:,} rows across {meta.num_columns} columns.").classes('text-xs text-gray-500')
                return

            num_rg = len(meta.row_groups)
            avg_rows = meta.num_rows // max(num_rg, 1)

            # Summary KPIs Banner at top of Row Groups page
            with ui.card().classes('w-full p-4 modern-card gap-3'):
                with ui.row().classes('w-full items-center justify-between'):
                    with ui.row().classes('items-center gap-2'):
                        ui.icon('view_agenda', size='22px').classes('text-indigo-500')
                        ui.label(f"Parquet Physical Layout ({num_rg} Row Groups)").classes('font-bold text-sm')
                    ui.badge(d.get('size_str', ''), color='indigo').props('rounded font-bold text-xs')

                with ui.row().classes('w-full gap-4 items-center flex-wrap text-xs text-gray-400'):
                    with ui.row().classes('items-center gap-1'):
                        ui.label('Total Records:').classes('font-semibold')
                        ui.label(f"{meta.num_rows:,}").classes('font-mono font-bold text-indigo-400')
                    with ui.row().classes('items-center gap-1'):
                        ui.label('Row Groups:').classes('font-semibold')
                        ui.label(f"{num_rg:,}").classes('font-mono font-bold text-purple-400')
                    with ui.row().classes('items-center gap-1'):
                        ui.label('Avg Rows / Group:').classes('font-semibold')
                        ui.label(f"{avg_rows:,}").classes('font-mono font-bold text-emerald-400')
                    with ui.row().classes('items-center gap-1'):
                        ui.label('Compression:').classes('font-semibold')
                        sample_comp = meta.row_groups[0].columns[0].get('compression', 'SNAPPY') if (num_rg and meta.row_groups[0].columns) else 'SNAPPY'
                        ui.badge(sample_comp, color='purple').props('outline rounded text-[10px]')

            if num_rg > 50:
                with ui.element('div').classes('w-full p-2.5 rounded-xl bg-indigo-50/50 dark:bg-indigo-950/40 border border-indigo-200/50 dark:border-indigo-800/40 flex items-center justify-between text-xs'):
                    ui.label(f"Showing first 50 of {num_rg} row groups. All {meta.num_rows:,} rows are fully indexed and queryable in DuckDB & AG Grid.").classes('text-indigo-400 font-medium')
                    ui.badge(f"50 / {num_rg} groups", color='indigo').props('rounded text-[10px]')

            display_groups = meta.row_groups[:50]
            for i, rg in enumerate(display_groups):
                with ui.card().classes('w-full p-3.5 modern-card gap-2'):
                    with ui.row().classes('w-full items-center justify-between'):
                        with ui.row().classes('items-center gap-2'):
                            ui.badge(f"Row Group #{i}", color='indigo').props('rounded font-bold')
                            ui.label(f"{rg.num_rows:,} rows").classes('font-bold text-sm')
                        sz_mb = rg.total_byte_size / (1024 * 1024)
                        ui.label(f"Size: {sz_mb:.2f} MB ({rg.total_byte_size:,} B)").classes('text-xs text-gray-500 font-mono')

                    with ui.row().classes('w-full gap-2 flex-wrap mt-1'):
                        for col in rg.columns:
                            comp = col.get('compression', 'UNCOMPRESSED')
                            sz = col.get('compressed_size', 0)
                            stat_parts = []
                            if col.get('min') is not None:
                                stat_parts.append(f"Min: {col['min']}")
                            if col.get('max') is not None:
                                stat_parts.append(f"Max: {col['max']}")
                            if col.get('null_count') is not None:
                                stat_parts.append(f"Nulls: {col['null_count']}")
                            stat_str = (" | " + ", ".join(stat_parts)) if stat_parts else ""
                            ui.badge(f"{col['name']}: {comp} ({sz:,} B){stat_str}", color='purple').props('outline rounded').classes('text-[11px]')

    def _update_dropdown_columns(self):
        """Update column select options in Visualizer and Profiler."""
        cols = []
        if self.current_df is not None:
            cols = list(self.current_df.columns)
        elif self.current_metadata and self.current_metadata.schema:
            cols = [c.name for c in self.current_metadata.schema]
        elif self.active_table and self.active_table in self.datasets:
            d = self.datasets[self.active_table]
            if d.get('metadata') and d['metadata'].schema:
                cols = [c.name for c in d['metadata'].schema]
            elif d.get('df') is not None:
                cols = list(d['df'].columns)

        if not cols and self.active_table:
            try:
                res = self.session.query_engine.execute(f'SELECT * FROM "{self.active_table}" LIMIT 0')
                cols = list(res.columns)
            except Exception:
                pass

        if hasattr(self, 'lbl_profiler_table') and self.lbl_profiler_table:
            self.lbl_profiler_table.set_text(self.active_table or 'No dataset')
        if hasattr(self, 'lbl_viz_table') and self.lbl_viz_table:
            self.lbl_viz_table.set_text(self.active_table or 'No dataset')

        if not cols:
            return

        if self.cmb_chart_x:
            self.cmb_chart_x.set_options(cols)
            if cols and (not self.cmb_chart_x.value or self.cmb_chart_x.value not in cols):
                self.cmb_chart_x.value = cols[0]
        if self.cmb_chart_y:
            self.cmb_chart_y.set_options(['None'] + cols)
            if not self.cmb_chart_y.value or (self.cmb_chart_y.value != 'None' and self.cmb_chart_y.value not in cols):
                self.cmb_chart_y.value = 'None'
        if hasattr(self, 'cmb_chart_color') and self.cmb_chart_color:
            self.cmb_chart_color.set_options(['None'] + cols)
            if not self.cmb_chart_color.value or (self.cmb_chart_color.value != 'None' and self.cmb_chart_color.value not in cols):
                self.cmb_chart_color.value = 'None'

        if self.cmb_profiler_col:
            self.cmb_profiler_col.set_options(cols)
            if cols and (not self.cmb_profiler_col.value or self.cmb_profiler_col.value not in cols):
                self.cmb_profiler_col.value = cols[0]

    # ==========================================
    # SQL STUDIO ACTIONS
    # ==========================================
    def _update_sql_tables_bar(self):
        """Update available tables pill bar in SQL Studio and diff selectors."""
        if hasattr(self, 'cmb_diff_t1') and self.cmb_diff_t1 and hasattr(self, 'cmb_diff_t2') and self.cmb_diff_t2:
            tbl_opts = [t for t in self.session.query_engine.get_tables() if t != 'parquet_data']
            self.cmb_diff_t1.set_options(tbl_opts)
            self.cmb_diff_t2.set_options(tbl_opts)
            if tbl_opts and not self.cmb_diff_t1.value:
                self.cmb_diff_t1.value = tbl_opts[0]
            if len(tbl_opts) > 1 and not self.cmb_diff_t2.value:
                self.cmb_diff_t2.value = tbl_opts[1]

        if not self.container_sql_tables_bar:
            return

        self.container_sql_tables_bar.clear()
        with self.container_sql_tables_bar:
            tables = self.session.query_engine.get_tables()
            if not tables:
                ui.label('No tables registered yet. Add a Parquet, CSV, or JSON file in Data Catalog.').classes('text-xs text-gray-400')
                return

            for tbl in tables:
                info = self.session.query_engine.get_table_info(tbl)
                fmt_tag = "TBL"
                if tbl in self.datasets:
                    fmt_tag = self.datasets[tbl]['format']
                elif tbl == 'parquet_data':
                    fmt_tag = "ACTIVE"

                with ui.element('div').classes('px-2.5 py-1 rounded-lg brand-badge flex items-center gap-1.5 cursor-pointer hover:opacity-80 transition-all') as p:
                    ui.icon('table_view', size='14px')
                    ui.badge(fmt_tag).props('rounded outline').classes('text-[9px]')
                    ui.label(tbl).classes('font-mono font-bold text-xs')
                    ui.badge(f"{info['rows']:,}", color='indigo').props('rounded').classes('text-[10px]')
                    if tbl in self.datasets:
                        with ui.button(icon='edit', on_click=lambda _, t=tbl: self.open_rename_dialog(t)).props('flat round dense size="xs"').classes('text-gray-400 hover:text-indigo-400'):
                            ui.tooltip(f"Rename SQL Table '{tbl}'")
                    p.on('click', lambda _, t=tbl: self._set_sql(f"SELECT * FROM {t} LIMIT 50;"))

    def _render_sql_history(self):
        """Render recent executed SQL queries in pill format."""
        if not self.container_sql_history:
            return
        self.container_sql_history.clear()
        with self.container_sql_history:
            if not self.query_history:
                ui.label('No queries executed in this session yet. Run a query above to see history.').classes('text-xs text-gray-400 italic')
                return
            for item in self.query_history[:10]:
                q_text = item['query']
                q_disp = q_text[:35] + '...' if len(q_text) > 38 else q_text
                with ui.element('div').classes('px-2.5 py-1 rounded-lg bg-gray-100 dark:bg-gray-800 border border-gray-200 dark:border-gray-700 flex items-center gap-1.5 cursor-pointer hover:border-indigo-500 transition-all') as p:
                    ui.icon('history', size='13px').classes('text-indigo-400')
                    ui.label(q_disp).classes('font-mono text-[11px] text-gray-300')
                    ui.badge(f"{item['rows']}r", color='indigo').props('rounded outline text-[9px]')
                    ui.badge(f"{item['elapsed_ms']:.0f}ms", color='emerald').props('rounded outline text-[9px]')
                    p.on('click', lambda _, q=q_text: self._set_sql(q))

    def _apply_sql_template(self, template_name: str):
        """Apply a selected query template for active table."""
        if not template_name or template_name.startswith('--') or not self.active_table:
            return
        tbl = self.active_table
        df = self.current_df
        cols = list(df.columns) if df is not None else ["*"]
        c1 = cols[0] if cols else "id"

        templates = {
            'Duplicate Key Check': f'SELECT "{c1}", COUNT(*) AS cnt FROM "{tbl}" GROUP BY "{c1}" HAVING COUNT(*) > 1 ORDER BY cnt DESC LIMIT 100;',
            'Null Summary per Column': f'SELECT {", ".join([f"COUNT(CASE WHEN {chr(34)}{c}{chr(34)} IS NULL THEN 1 END) AS {c}_nulls" for c in cols[:6]])} FROM "{tbl}";',
            'Top 10 Breakdown': f'SELECT "{c1}", COUNT(*) AS count, ROUND(COUNT(*) * 100.0 / (SELECT COUNT(*) FROM "{tbl}"), 2) AS pct FROM "{tbl}" GROUP BY "{c1}" ORDER BY count DESC LIMIT 10;',
            'Percentiles & Outliers': f'SELECT PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY "{c1}") AS q1, PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY "{c1}") AS median, PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY "{c1}") AS q3 FROM "{tbl}";',
            'Distinct Values Sample': f'SELECT DISTINCT "{c1}" FROM "{tbl}" LIMIT 50;',
        }
        sql = templates.get(template_name)
        if sql:
            self._set_sql(sql)
            ui.notify(f"Applied template: '{template_name}'", type='info')

    def _run_table_reconciliation(self):
        """Run cross-table diff query comparing T1 and T2."""
        if not self.cmb_diff_t1 or not self.cmb_diff_t2:
            return
        t1 = self.cmb_diff_t1.value
        t2 = self.cmb_diff_t2.value
        key = (self.txt_diff_key.value or '').strip() if self.txt_diff_key else ''

        if not t1 or not t2:
            ui.notify('Select two tables to compare', type='warning')
            return

        if t1 == t2:
            ui.notify('Select two different tables to compare', type='warning')
            return

        try:
            t0 = time.perf_counter()
            info1 = self.session.query_engine.get_table_info(t1)
            info2 = self.session.query_engine.get_table_info(t2)
            cols1 = set(info1['dtypes'].keys())
            cols2 = set(info2['dtypes'].keys())
            common_cols = list(cols1.intersection(cols2))
            only_in_1 = cols1 - cols2
            only_in_2 = cols2 - cols1

            if not key:
                key = common_cols[0] if common_cols else None

            if not key:
                ui.notify('No common columns found between selected tables', type='warning')
                return

            diff_query = f'''
                SELECT
                    COUNT(CASE WHEN t1."{key}" IS NOT NULL AND t2."{key}" IS NOT NULL THEN 1 END) AS match_count,
                    COUNT(CASE WHEN t1."{key}" IS NOT NULL AND t2."{key}" IS NULL THEN 1 END) AS only_in_t1_count,
                    COUNT(CASE WHEN t1."{key}" IS NULL AND t2."{key}" IS NOT NULL THEN 1 END) AS only_in_t2_count
                FROM "{t1}" t1
                FULL OUTER JOIN "{t2}" t2 ON t1."{key}" = t2."{key}"
            '''
            res = self.session.query_engine.execute(diff_query)
            match_cnt = int(res['match_count'][0])
            only_t1_cnt = int(res['only_in_t1_count'][0])
            only_t2_cnt = int(res['only_in_t2_count'][0])
            duration_ms = (time.perf_counter() - t0) * 1000

            self.container_diff_results.clear()
            with self.container_diff_results:
                with ui.row().classes('w-full items-center justify-between text-xs'):
                    ui.label(f"Reconciliation Summary on key '{key}'").classes('font-bold text-indigo-400')
                    ui.label(f"Completed in {duration_ms:.1f} ms").classes('text-gray-400 font-mono')

                with ui.element('div').classes('grid grid-cols-1 md:grid-cols-4 gap-3 w-full'):
                    with ui.element('div').classes('metric-box'):
                        ui.label('MATCHING KEYS (BOTH)').classes('text-[10px] font-bold text-gray-400')
                        ui.label(f"{match_cnt:,}").classes('text-lg font-black text-emerald-500')

                    with ui.element('div').classes('metric-box'):
                        ui.label(f"ONLY IN {t1}").classes('text-[10px] font-bold text-gray-400 truncate')
                        ui.label(f"{only_t1_cnt:,}").classes('text-lg font-black text-amber-500')

                    with ui.element('div').classes('metric-box'):
                        ui.label(f"ONLY IN {t2}").classes('text-[10px] font-bold text-gray-400 truncate')
                        ui.label(f"{only_t2_cnt:,}").classes('text-lg font-black text-rose-500')

                    with ui.element('div').classes('metric-box'):
                        ui.label('SCHEMA OVERLAP').classes('text-[10px] font-bold text-gray-400')
                        ui.label(f"{len(common_cols)} common cols").classes('text-base font-bold text-purple-500')
                        if only_in_1 or only_in_2:
                            ui.label(f"+{len(only_in_1)} in T1, +{len(only_in_2)} in T2").classes('text-[10px] text-gray-500')

                with ui.row().classes('items-center gap-2 mt-2'):
                    ui.button(f"Inspect Rows only in '{t1}'", on_click=lambda: self._set_sql(f'SELECT t1.* FROM "{t1}" t1 LEFT JOIN "{t2}" t2 ON t1."{key}" = t2."{key}" WHERE t2."{key}" IS NULL LIMIT 100;')).props('dense flat outline rounded size="sm"').classes('text-xs font-semibold text-amber-400')
                    ui.button(f"Inspect Rows only in '{t2}'", on_click=lambda: self._set_sql(f'SELECT t2.* FROM "{t2}" t2 LEFT JOIN "{t1}" t1 ON t2."{key}" = t1."{key}" WHERE t1."{key}" IS NULL LIMIT 100;')).props('dense flat outline rounded size="sm"').classes('text-xs font-semibold text-rose-400')

            ui.notify('Reconciliation completed!', type='positive')
        except Exception as ex:
            ui.notify(f"Reconciliation error: {ex}", type='negative')

    def _run_sql_query(self):
        """Execute SQL query using DuckDB."""
        query = self.txt_sql_query.value
        if not query or not query.strip():
            ui.notify('Please enter a SQL query', type='warning')
            return

        try:
            self._sync_query_engine_tables()
            t0 = time.perf_counter()
            # Stream max 10,000 rows for interactive table viewport to prevent event loop starvation
            result_df = self.session.query_engine.execute(query, max_rows=10000)
            elapsed_ms = (time.perf_counter() - t0) * 1000

            if len(result_df) > 5000:
                self.badge_sql_rows.set_text(f"Showing 5,000 / {len(result_df):,} rows (capped)")
                self.datatable_sql.rows = result_df.head(5000).to_dicts()
            else:
                self.badge_sql_rows.set_text(f"{len(result_df):,} rows")
                self.datatable_sql.rows = result_df.to_dicts()
            self.badge_sql_time.set_text(f"{elapsed_ms:.1f} ms")

            # Update results table
            cols = [{'name': c, 'label': c, 'field': c, 'align': 'left', 'sortable': True} for c in result_df.columns]
            self.datatable_sql.columns = cols
            self.datatable_sql.update()

            # Record in query history
            self.query_history.insert(0, {
                'query': query,
                'time': time.strftime('%H:%M:%S'),
                'rows': len(result_df),
                'elapsed_ms': elapsed_ms
            })
            if len(self.query_history) > 20:
                self.query_history = self.query_history[:20]
            self._render_sql_history()

            self._log_perf(f"SQL: '{query[:40]}...' -> {len(result_df)} rows in {elapsed_ms:.1f}ms")
            ui.notify(f"Query returned {len(result_df):,} rows in {elapsed_ms:.1f}ms", type='positive')

        except Exception as ex:
            err_msg = str(ex)
            tables = self.session.query_engine.get_tables()
            if "does not exist" in err_msg and "Table" in err_msg:
                tbl_list = ", ".join(f"'{t}'" for t in tables) if tables else "None"
                match = re.search(r'Table with name (\S+) does not exist', err_msg)
                missing = match.group(1) if match else "specified"
                active_hint = f" (Active: '{self.active_table}')" if self.active_table else ""
                ui.notify(
                    f"Table '{missing}' not found. Available tables in DuckDB: [{tbl_list}]{active_hint}. You can query using 'parquet_data'.",
                    type='negative',
                    close_button='Close',
                    timeout=9000
                )
            else:
                ui.notify(f"SQL Error: {str(ex)}", type='negative', close_button='Close', timeout=9000)

    def _clear_sql_results(self):
        """Clear SQL results table."""
        self.datatable_sql.rows = []
        self.datatable_sql.update()
        self.badge_sql_rows.set_text('0 rows')
        self.badge_sql_time.set_text('0 ms')

    def _save_sql_as_temp(self):
        """Save current SQL result as temp table."""
        query = self.txt_sql_query.value
        if not query:
            return
        tbl_name = f"query_result_{len(self.session.query_engine.get_tables()) + 1}"
        try:
            df = self.session.query_engine.execute(query)
            self.session.query_engine.register_table(tbl_name, df)
            self._update_sql_tables_bar()
            ui.notify(f"Saved as temporary table '{tbl_name}'", type='positive')
        except Exception as ex:
            ui.notify(f"Failed to save temp table: {str(ex)}", type='negative')

    def _generate_join_snippet(self):
        """Generate an intelligent multi-table join snippet between loaded tables."""
        tables = [t for t in self.session.query_engine.get_tables() if t != 'parquet_data']
        if len(tables) < 2:
            ui.notify('Load at least 2 datasets to generate a multi-table JOIN query', type='warning')
            return

        # Prioritize joining a Parquet and a CSV table if both exist!
        t1, t2 = tables[0], tables[1]
        for tbl in tables:
            if tbl in self.datasets and self.datasets[tbl]['format'] == 'Parquet':
                t1 = tbl
                break
        for tbl in tables:
            if tbl != t1 and tbl in self.datasets and self.datasets[tbl]['format'] == 'CSV':
                t2 = tbl
                break

        cols1 = set(self.session.query_engine.get_table_info(t1)['dtypes'].keys())
        cols2 = set(self.session.query_engine.get_table_info(t2)['dtypes'].keys())
        common = list(cols1.intersection(cols2))

        fmt1 = self.datasets[t1]['format'] if t1 in self.datasets else 'TABLE'
        fmt2 = self.datasets[t2]['format'] if t2 in self.datasets else 'TABLE'

        if common:
            join_col = common[0]
            query = f"""-- Cross-Format JOIN: Joining {fmt1} ('{t1}') and {fmt2} ('{t2}') on common key '{join_col}':
SELECT 
    t1.*,
    t2.*
FROM {t1} t1
INNER JOIN {t2} t2 ON t1."{join_col}" = t2."{join_col}"
LIMIT 50;"""
        else:
            query = f"""-- Multi-Table JOIN across '{t1}' and '{t2}':
SELECT 
    t1.*,
    t2.*
FROM {t1} t1
CROSS JOIN {t2} t2
LIMIT 50;"""

        self.txt_sql_query.value = query
        ui.notify(f"Generated JOIN query between '{t1}' ({fmt1}) and '{t2}' ({fmt2})", type='info')

    def _generate_union_snippet(self):
        """Generate a UNION ALL template across compatible loaded tables."""
        tables = [t for t in self.session.query_engine.get_tables() if t != 'parquet_data']
        if len(tables) < 2:
            ui.notify('Load at least 2 datasets to generate a UNION ALL query', type='warning')
            return

        query = " UNION ALL\n".join([f"SELECT * FROM {t}" for t in tables[:3]]) + "\nLIMIT 100;"
        self.txt_sql_query.value = query
        ui.notify("Generated UNION ALL query template", type='info')

    def _set_sql(self, sql_str: str):
        """Set SQL query text."""
        self.txt_sql_query.value = sql_str

    # ==========================================
    # VISUALIZATIONS LOGIC
    # ==========================================
    def _swap_chart_axes(self):
        """Swap selected X and Y axis columns."""
        if not self.cmb_chart_x or not self.cmb_chart_y:
            return
        curr_x = self.cmb_chart_x.value
        curr_y = self.cmb_chart_y.value
        if curr_y and curr_y != 'None':
            self.cmb_chart_x.value = curr_y
            self.cmb_chart_y.value = curr_x
            ui.notify(f"Swapped axes: X='{curr_y}', Y='{curr_x}'", type='info')
        else:
            ui.notify("Select a valid Y-Axis column to swap with X-Axis", type='warning')

    def _export_chart_table_csv(self):
        """Export the underlying aggregated chart data as CSV download."""
        if not hasattr(self, '_last_chart_df') or self._last_chart_df is None:
            ui.notify('No chart data to export', type='warning')
            return
        try:
            csv_bytes = self._last_chart_df.write_csv().encode('utf-8')
            ui.download(csv_bytes, 'chart_aggregated_data.csv')
            ui.notify('Downloaded chart data CSV', type='positive')
        except Exception as ex:
            ui.notify(f"Export failed: {str(ex)}", type='negative')

    def _generate_chart(self):
        """Generate Plotly chart from active dataset with aggregations and color grouping."""
        df = self.current_df
        if df is None:
            ui.notify('No active dataset loaded', type='warning')
            return

        chart_type = self.cmb_chart_type.value if self.cmb_chart_type else 'Bar Chart'
        col_x = self.cmb_chart_x.value if self.cmb_chart_x else None
        col_y = self.cmb_chart_y.value if (self.cmb_chart_y and self.cmb_chart_y.value != 'None') else None
        agg_func = self.cmb_chart_agg.value if hasattr(self, 'cmb_chart_agg') and self.cmb_chart_agg else 'COUNT'
        color_col = self.cmb_chart_color.value if (hasattr(self, 'cmb_chart_color') and self.cmb_chart_color and self.cmb_chart_color.value != 'None') else None
        barmode = self.cmb_chart_barmode.value if hasattr(self, 'cmb_chart_barmode') and self.cmb_chart_barmode else 'Grouped'
        orientation = self.cmb_chart_orientation.value if hasattr(self, 'cmb_chart_orientation') and self.cmb_chart_orientation else 'Vertical'
        palette = self.cmb_chart_palette.value if hasattr(self, 'cmb_chart_palette') and self.cmb_chart_palette else 'Default (Indigo)'
        grid_style = self.cmb_chart_grid.value if hasattr(self, 'cmb_chart_grid') and self.cmb_chart_grid else 'Subtle Grid'

        top_n_str = self.cmb_chart_top_n.value if hasattr(self, 'cmb_chart_top_n') and self.cmb_chart_top_n else '30'
        top_n = None if top_n_str == 'All' else int(top_n_str)
        sort_order = self.cmb_chart_sort.value if hasattr(self, 'cmb_chart_sort') and self.cmb_chart_sort else 'Metric (High to Low)'

        try:
            from core.viz import build_chart_figure

            is_dark = bool(self.dark_mode.value) if hasattr(self, 'dark_mode') and self.dark_mode else True

            fig, summary_df, meta = build_chart_figure(
                df=df,
                chart_type=chart_type,
                x_col=col_x,
                y_col=col_y,
                agg_func=agg_func,
                color_col=color_col,
                barmode=barmode,
                orientation=orientation,
                palette=palette,
                grid_style=grid_style,
                top_n=top_n,
                sort_order=sort_order,
                dark_mode=is_dark,
            )

            self._last_chart_fig = fig
            self._last_chart_df = summary_df

            # Render Chart
            self.chart_container.clear()
            with self.chart_container:
                ui.plotly(fig).classes('w-full h-[520px]')

            # Render Meta Info Banner
            if hasattr(self, 'chart_meta_container') and self.chart_meta_container:
                self.chart_meta_container.clear()
                with self.chart_meta_container:
                    with ui.row().classes('w-full items-center justify-between p-2.5 rounded-xl bg-indigo-50/60 dark:bg-indigo-950/25 border border-indigo-200/60 dark:border-indigo-800/50 text-xs flex-wrap gap-2'):
                        with ui.row().classes('items-center gap-2 flex-wrap'):
                            ui.badge(f"Chart: {chart_type}", color='indigo').props('rounded outline').classes('text-[11px] font-bold')
                            ui.badge(f"Formula: {meta.get('formula', '')}", color='purple').props('rounded').classes('text-[11px]')
                            ui.badge(f"Processed {meta.get('rows_total', 0):,} rows ➔ {meta.get('rows_plotted', 0):,} points", color='teal').props('rounded outline').classes('text-[11px]')
                            if color_col:
                                ui.badge(f"Color: {color_col} ({barmode})", color='amber').props('rounded outline').classes('text-[11px]')
                            ui.badge(f"Grid: {grid_style}", color='blue-grey').props('rounded outline').classes('text-[11px]')

                        with ui.row().classes('items-center gap-2'):
                            ui.button('Export Table CSV', icon='file_download', on_click=self._export_chart_table_csv).props('dense flat').classes('text-xs font-semibold')

            # Render Data Table Preview
            if hasattr(self, 'chart_table_container') and self.chart_table_container and summary_df is not None:
                self.chart_table_container.clear()
                with self.chart_table_container:
                    cols_def = [{'name': c, 'label': c, 'field': c, 'sortable': True} for c in summary_df.columns]
                    rows_data = summary_df.head(200).to_dicts()
                    ui.table(
                        columns=cols_def,
                        rows=rows_data,
                        pagination={'rowsPerPage': 15}
                    ).classes('w-full').props('flat bordered dense separator="cell"')

            ui.notify(f"Rendered {chart_type} ({meta.get('rows_plotted', 0):,} points)", type='positive')

        except Exception as ex:
            ui.notify(f"Chart render error: {str(ex)}", type='negative')

    # ==========================================
    # COLUMN PROFILER LOGIC
    # ==========================================
    def _profile_column(self):
        """Analyze selected column of active dataset."""
        col = self.cmb_profiler_col.value if self.cmb_profiler_col else None
        if not col:
            ui.notify('Please select a column to profile', type='warning')
            return

        df = self.current_df
        if df is None or col not in df.columns:
            if not self.active_table or self.active_table not in self.datasets:
                ui.notify('No active dataset loaded', type='warning')
                return
            try:
                df = self.session.query_engine.execute(f'SELECT "{col}" FROM "{self.active_table}" LIMIT 50000')
            except Exception as ex:
                ui.notify(f"Could not load column data for profiling: {ex}", type='negative')
                return

        if df is None or col not in df.columns:
            ui.notify(f"Column '{col}' not found in active dataset", type='warning')
            return

        profiler = ColumnProfiler(df)
        stats = profiler.profile_column(col)

        d = self.datasets.get(self.active_table, {})
        tot_rows = d.get('rows', len(df))
        is_sampled = tot_rows > len(df)

        self.container_profiler_results.clear()
        with self.container_profiler_results:
            if is_sampled:
                meta = d.get('metadata')
                meta_col = next((c for c in meta.schema if c.name == col), None) if meta else None
                with ui.element('div').classes('w-full p-2.5 rounded-xl bg-indigo-50/60 dark:bg-indigo-950/40 border border-indigo-200 dark:border-indigo-800 flex flex-col gap-1 text-xs'):
                    with ui.row().classes('w-full items-center justify-between'):
                        ui.label(f"⚡ Instant Profile Preview (Computed on first {len(df):,} of {tot_rows:,} records in '{self.active_table}')").classes('font-semibold text-indigo-500')
                        ui.badge(f"{len(df):,} / {tot_rows:,} rows", color='indigo').props('rounded text-[10px]')
                    if meta_col and (meta_col.null_count is not None or meta_col.min_val is not None or meta_col.max_val is not None):
                        with ui.row().classes('w-full items-center gap-3 text-[11px] text-gray-400 font-mono pt-1 border-t border-indigo-200/50 dark:border-indigo-800/40'):
                            if meta_col.null_count is not None:
                                ui.label(f"Full Dataset Nulls: {meta_col.null_count:,}")
                            if meta_col.min_val is not None:
                                ui.label(f"• Global Min: {meta_col.min_val}")
                            if meta_col.max_val is not None:
                                ui.label(f"• Global Max: {meta_col.max_val}")

            # Top Summary Cards
            with ui.element('div').classes('grid grid-cols-2 md:grid-cols-4 gap-3 w-full'):
                with ui.element('div').classes('metric-box'):
                    ui.label('DATA TYPE').classes('text-[11px] font-bold text-gray-500')
                    ui.label(stats.dtype).classes('text-lg font-black text-indigo-500')

                with ui.element('div').classes('metric-box'):
                    ui.label('TOTAL / NULLS').classes('text-[11px] font-bold text-gray-500')
                    ui.label(f"{stats.null_count:,} ({stats.null_pct}%)").classes('text-lg font-black text-rose-500')

                with ui.element('div').classes('metric-box'):
                    ui.label('UNIQUE VALUES').classes('text-[11px] font-bold text-gray-500')
                    ui.label(f"{stats.unique_count:,} ({stats.unique_pct}%)").classes('text-lg font-black text-purple-500')

                with ui.element('div').classes('metric-box'):
                    ui.label('DISTRIBUTION').classes('text-[11px] font-bold text-gray-500')
                    val_str = f"Mean: {stats.mean}" if stats.mean is not None else f"Len: {stats.mean_length}" if stats.mean_length else "N/A"
                    ui.label(str(val_str)).classes('text-lg font-black text-emerald-500')

            # Numeric specifics
            if stats.mean is not None:
                with ui.card().classes('w-full p-4 modern-card'):
                    ui.label('Numerical Summary Statistics').classes('text-xs font-bold uppercase text-gray-400')
                    with ui.row().classes('w-full justify-between items-center text-sm py-1'):
                        ui.label(f"Min: {stats.min:,}").classes('font-mono font-semibold')
                        ui.label(f"Q1 (25%): {stats.q1}").classes('font-mono')
                        ui.label(f"Median (50%): {stats.median}").classes('font-mono font-bold text-indigo-500')
                        ui.label(f"Q3 (75%): {stats.q3}").classes('font-mono')
                        ui.label(f"Max: {stats.max:,}").classes('font-mono font-semibold')
                        ui.label(f"Std Dev: {stats.std}").classes('font-mono')

            # Top 10 Frequency Table
            if stats.top_values:
                with ui.card().classes('w-full p-4 modern-card gap-2'):
                    ui.label('Top 10 Most Frequent Values').classes('text-xs font-bold uppercase text-gray-400')
                    ui.table(
                        columns=[
                            {'name': 'value', 'label': 'Value', 'field': 'value', 'align': 'left'},
                            {'name': 'count', 'label': 'Occurrences', 'field': 'count', 'align': 'right'},
                            {'name': 'pct', 'label': 'Percentage', 'field': 'pct', 'align': 'right'}
                        ],
                        rows=stats.top_values,
                        pagination={'rowsPerPage': 10}
                    ).classes('w-full').props('flat bordered dense separator="cell"')

    # ==========================================
    # EXPORT LOGIC
    # ==========================================
    def _trigger_export(self, fmt: str):
        """Export active dataset to chosen format and initiate browser download."""
        df = self.current_df
        if df is None:
            ui.notify('No active dataset to export', type='warning')
            return

        try:
            fname = self.datasets[self.active_table]['table_name']
            if fmt == 'CSV':
                data = ExportService.to_csv(df)
                ext = 'csv'
            elif fmt == 'JSON':
                data = ExportService.to_json(df)
                ext = 'json'
            elif fmt == 'Excel':
                data, _ = ExportService.to_excel(df)
                ext = 'xlsx'
            elif fmt == 'Parquet':
                data = ExportService.to_parquet(df)
                ext = 'parquet'
            elif fmt == 'Jupyter':
                q = (self.txt_formula_bar.value or '').strip() if self.txt_formula_bar else f"SELECT * FROM {self.active_table} LIMIT 1000;"
                file_p = self.datasets[self.active_table]['file_path']
                data = ExportService.to_jupyter_notebook(fname, file_p, q).encode('utf-8')
                ext = 'ipynb'
            elif fmt == 'Python':
                q = (self.txt_formula_bar.value or '').strip() if self.txt_formula_bar else f"SELECT * FROM {self.active_table} LIMIT 1000;"
                file_p = self.datasets[self.active_table]['file_path']
                data = ExportService.to_python_script(fname, file_p, q).encode('utf-8')
                ext = 'py'
            else:
                ui.notify(f"Unknown format: {fmt}", type='warning')
                return

            ui.download(data, f"{fname}_export.{ext}")
            msg = f"Exported {len(df):,} rows as {fmt}"
            self.lbl_export_status.set_text(msg)
            ui.notify(msg, type='positive')
            self._log_perf(msg)

        except Exception as ex:
            ui.notify(f"Export failed: {str(ex)}", type='negative')

    # ==========================================
    # DEV TELEMETRY LOGS
    # ==========================================
    def _log_perf(self, message: str):
        """Append log line to performance telemetry."""
        timestamp = time.strftime('%H:%M:%S')
        log_line = f"[{timestamp}] {message}\n"
        self.session.perf_logs.append(log_line)
        if self.txt_perf_log:
            self.txt_perf_log.set_content(''.join(self.session.perf_logs[-50:]))
            uptime = int(time.perf_counter() - self.perf_start_time)
            if self.lbl_perf_total:
                self.lbl_perf_total.set_text(f"Uptime: {uptime}s")
            if self.lbl_perf_entries:
                self.lbl_perf_entries.set_text(f"Logs: {len(self.session.perf_logs)}")


def _copy_standalone_row_tsv(row_data):
    """Copy standalone window row as TSV."""
    if not row_data:
        ui.notify('Click a cell in the row first', type='warning')
        return
    headers = list(row_data.keys())
    values = [str(row_data[k]) if row_data[k] is not None else '' for k in headers]
    tsv_text = "\t".join(headers) + "\n" + "\t".join(values)
    try:
        ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(tsv_text)});')
    except Exception:
        pass
    ui.notify('Copied row as TSV (Excel ready)!', type='positive')


def _copy_standalone_row_csv(row_data):
    """Copy standalone window row as CSV."""
    if not row_data:
        ui.notify('Click a cell in the row first', type='warning')
        return
    headers = list(row_data.keys())
    values = []
    for k in headers:
        v = row_data[k]
        v_str = str(v) if v is not None else ''
        if ',' in v_str or '"' in v_str or '\n' in v_str:
            escaped_quote = v_str.replace('"', '""')
            v_str = f'"{escaped_quote}"'
        values.append(v_str)
    csv_text = ",".join(headers) + "\n" + ",".join(values)
    try:
        ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(csv_text)});')
    except Exception:
        pass
    ui.notify('Copied row as CSV!', type='positive')


@ui.page('/sheet/{table_name}')
def sheet_view(table_name: str):
    """Standalone pop-out window view for side-by-side multi-window data analysis."""
    ui.colors(
        primary='#6366f1',
        secondary='#8b5cf6',
        accent='#06b6d4',
        dark='#0b0f19',
        positive='#10b981',
        negative='#f43f5e',
        info='#3b82f6',
        warning='#f59e0b',
    )
    ui.add_head_html(STYLES)
    ui.dark_mode(value=True)

    if table_name not in GLOBAL_DATASETS:
        with ui.column().classes('w-full h-screen items-center justify-center gap-4 p-8'):
            ui.icon('warning', size='54px').classes('text-amber-500')
            ui.label(f"Dataset '{table_name}' is not currently loaded in Data Studio.").classes('text-lg font-bold')
            ui.label("Return to the main Data Studio window to load or manage datasets.").classes('text-sm text-gray-400')
            ui.button('Go to Studio Main Window', icon='home', on_click=lambda: ui.run_javascript("window.location.href='/'")).classes('modern-btn-primary')
        return

    dataset = GLOBAL_DATASETS[table_name]
    df = dataset['df']
    fname = dataset['file_name']
    fmt = dataset['format']

    # Standalone Query Engine for this window
    query_engine = SQLQueryEngine()
    if fmt == 'Excel':
        if df is not None and len(df) > 0:
            query_engine.register_table(table_name, df)
            query_engine.register_table('parquet_data', df)
    else:
        target_paths = dataset.get('file_paths') if dataset.get('is_multi_file') else dataset.get('file_path')
        if target_paths:
            query_engine.register_file_view(table_name, target_paths, preview_df=df, total_rows=dataset['rows'])
            query_engine.register_file_view('parquet_data', target_paths, preview_df=df, total_rows=dataset['rows'])
        elif df is not None and len(df) > 0:
            query_engine.register_table(table_name, df)
            query_engine.register_table('parquet_data', df)

    all_initial_cols = list(df.columns) if df is not None else []
    state = {
        'active_cell_val': None,
        'active_cell_col': None,
        'active_row_data': None,
        'selected_columns': set(all_initial_cols),
        'pinned_columns': {},
        'col_checkboxes': {},
        'last_result_df': df.head(1000) if df is not None else None,
    }

    # Column Selection / Projection Dialog
    with ui.dialog() as dlg_columns, ui.card().classes('p-4 modern-card gap-3 w-80 md:w-96 max-h-[85vh] flex flex-col border border-gray-200 dark:border-gray-800 shadow-2xl'):
        with ui.row().classes('w-full items-center justify-between border-b pb-2 border-gray-200 dark:border-gray-800'):
            with ui.row().classes('items-center gap-1.5'):
                ui.icon('tune', size='20px').classes('text-indigo-500')
                ui.label('Column Projection').classes('text-sm font-bold')
            lbl_dialog_col_count = ui.badge(f"{len(all_initial_cols)}/{len(all_initial_cols)}", color='indigo').props('rounded outline text-[10px]')
            ui.button(icon='close', on_click=dlg_columns.close).props('dense flat round size="sm"').classes('text-gray-400')

        txt_dialog_search = ui.input(
            placeholder='Search columns...',
            on_change=lambda e: _refresh_dialog_columns(e.value)
        ).props('dense outlined rounded clearable').classes('w-full text-xs')

        with ui.row().classes('w-full items-center justify-between text-xs'):
            with ui.row().classes('items-center gap-1'):
                def _st_select_all():
                    state['selected_columns'] = set(all_initial_cols)
                    for chk in state['col_checkboxes'].values():
                        chk.value = True
                    lbl_dialog_col_count.set_text(f"{len(all_initial_cols)}/{len(all_initial_cols)}")
                ui.button('All', on_click=_st_select_all).props('dense flat outline rounded text-[10px]')

                def _st_deselect_all():
                    state['selected_columns'].clear()
                    for chk in state['col_checkboxes'].values():
                        chk.value = False
                    lbl_dialog_col_count.set_text(f"0/{len(all_initial_cols)}")
                ui.button('None', on_click=_st_deselect_all).props('dense flat outline rounded text-[10px]')

                def _st_select_numeric():
                    if df is None: return
                    num_cols = {c for c, dt in zip(df.columns, df.dtypes) if any(t in str(dt).lower() for t in ('int', 'float', 'decimal', 'numeric'))}
                    state['selected_columns'] = num_cols
                    for col, chk in state['col_checkboxes'].items():
                        chk.value = (col in num_cols)
                    lbl_dialog_col_count.set_text(f"{len(num_cols)}/{len(all_initial_cols)}")
                ui.button('Numeric', on_click=_st_select_numeric).props('dense flat outline rounded text-[10px]')

                def _st_select_text():
                    if df is None: return
                    txt_cols = {c for c, dt in zip(df.columns, df.dtypes) if not any(t in str(dt).lower() for t in ('int', 'float', 'decimal', 'numeric'))}
                    state['selected_columns'] = txt_cols
                    for col, chk in state['col_checkboxes'].items():
                        chk.value = (col in txt_cols)
                    lbl_dialog_col_count.set_text(f"{len(txt_cols)}/{len(all_initial_cols)}")
                ui.button('Text', on_click=_st_select_text).props('dense flat outline rounded text-[10px]')

            def _st_apply_columns():
                active_sel = [c for c in all_initial_cols if c in state['selected_columns']]
                if not active_sel:
                    ui.notify('Please select at least one column', type='warning')
                    return
                col_sql = "*" if len(active_sel) == len(all_initial_cols) else ", ".join([f'"{c}"' for c in active_sel])
                txt_formula.value = f"SELECT {col_sql} FROM {table_name} LIMIT 1000;"
                dlg_columns.close()
                _run_standalone_query()
                ui.notify(f"Projected {len(active_sel)} of {len(all_initial_cols)} columns", type='positive')

            ui.button('Apply', icon='check', on_click=_st_apply_columns).classes('modern-btn-primary text-[10px] px-2 py-0.5')

        container_dialog_cols = ui.column().classes('w-full flex-1 overflow-y-auto gap-1 pr-1 max-h-[50vh]')

        def _refresh_dialog_columns(term_val=None):
            container_dialog_cols.clear()
            state['col_checkboxes'].clear()
            if term_val is not None:
                term = str(term_val).strip().lower()
            else:
                term = (txt_dialog_search.value or '').strip().lower() if txt_dialog_search else ''
            with container_dialog_cols:
                matching_count = 0
                for col in all_initial_cols:
                    if term and term not in col.lower():
                        continue
                    matching_count += 1
                    dt_str = str(df.schema.get(col, '')) if df is not None else ''
                    is_num = any(t in dt_str.lower() for t in ('int', 'float', 'decimal', 'numeric'))
                    b_color = 'emerald' if is_num else 'indigo'
                    with ui.row().classes('w-full items-center justify-between py-0.5 px-1.5 rounded hover:bg-gray-100 dark:hover:bg-gray-800 transition-colors'):
                        def _make_handler(c_name):
                            def _h(e):
                                if e.value:
                                    state['selected_columns'].add(c_name)
                                else:
                                    state['selected_columns'].discard(c_name)
                                lbl_dialog_col_count.set_text(f"{len(state['selected_columns'].intersection(all_initial_cols))}/{len(all_initial_cols)}")
                            return _h
                        chk = ui.checkbox(
                            col,
                            value=(col in state['selected_columns']),
                            on_change=_make_handler(col)
                        ).props('dense size="xs"').classes('text-xs flex-1 truncate font-mono')
                        state['col_checkboxes'][col] = chk
                        ui.badge(dt_str, color=b_color).props('rounded outline').classes('text-[9px] px-1 py-0 ml-1')

                if matching_count == 0:
                    ui.label(f"No columns matching '{term}'").classes('text-xs text-gray-400 p-2 italic')

        _refresh_dialog_columns()

    # Window Header
    with ui.header().classes('p-3 px-5 modern-card flex items-center justify-between gap-4 border-b border-gray-200 dark:border-gray-800'):
        with ui.row().classes('items-center gap-3'):
            with ui.element('div').classes('w-8 h-8 rounded-lg brand-gradient flex items-center justify-center'):
                ui.icon('table_view', size='18px').classes('text-white')
            badge_fmt_cls = 'badge-excel' if fmt == 'Excel' else ('badge-csv' if fmt == 'CSV' else 'badge-parquet')
            ui.badge(fmt).props('rounded').classes(f"{badge_fmt_cls} text-xs font-bold")
            display_title = dataset.get('display_name') or table_name
            ui.label(display_title).classes('text-sm font-bold font-mono')
            with ui.tooltip():
                ui.label(f"Sheet: {display_title}")
                ui.label(f"SQL Table: {table_name}")
                ui.label(f"Original File: {fname}")
            ui.badge('STANDALONE WINDOW', color='primary').props('rounded outline').classes('text-[9px] font-bold')

        with ui.row().classes('items-center gap-2 text-xs font-mono text-gray-400'):
            ui.badge(f"{dataset['rows']:,} rows", color='indigo').props('rounded outline').classes('text-xs font-bold')
            ui.badge(f"{dataset['cols']} cols", color='purple').props('rounded outline').classes('text-xs font-bold')
            ui.badge(dataset['size_str'], color='emerald').props('rounded outline').classes('text-xs font-bold')

    # Main Body Container (Fluid 100% width on any resolution or zoom level)
    with ui.column().classes('w-full h-[calc(100vh-65px)] p-3 md:p-4 gap-2.5'):
        # Formula Bar
        with ui.element('div').classes('formula-bar-box w-full p-2 flex items-center gap-2 flex-wrap border border-gray-200 dark:border-gray-800'):
            with ui.element('div').classes('w-7 h-7 rounded-lg bg-indigo-500/10 dark:bg-indigo-500/20 border border-indigo-500/30 flex items-center justify-center flex-shrink-0'):
                ui.label('fx').classes('text-sm font-black font-serif italic text-indigo-400 select-none')

            txt_formula = ui.input(value=f"SELECT * FROM {table_name} LIMIT 1000;").props('dense outlined rounded clearable').classes('flex-1 min-w-[280px] font-mono text-xs')
            badge_rows = ui.badge(f"{min(1000, dataset['rows']):,} rows", color='indigo').props('rounded outline').classes('text-[11px] font-mono')
            badge_latency = ui.badge('⚡ 0.0 ms', color='emerald').props('rounded outline').classes('text-[11px] font-mono')
            lbl_cell_info = ui.badge('Click cell to inspect', color='gray').props('rounded outline').classes('text-[11px] font-mono text-gray-400')

            with ui.button('Copy', icon='content_copy').props('dense flat outline rounded text-xs'):
                with ui.menu():
                    ui.menu_item('📋 Copy Cell Value', on_click=lambda: ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(str(state["active_cell_val"]))});') if state['active_cell_val'] is not None else ui.notify('Click a cell first', type='warning'))
                    ui.menu_item('📑 Copy Row (TSV for Excel)', on_click=lambda: _copy_standalone_row_tsv(state['active_row_data']))
                    ui.menu_item('📦 Copy Row (JSON)', on_click=lambda: ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(json.dumps(state["active_row_data"], indent=2, default=str))});') if state['active_row_data'] else ui.notify('Click a cell first', type='warning'))
                    ui.menu_item('🏷️ Copy Column Headers', on_click=lambda: ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(", ".join(df.columns))});') if df is not None else None)

            # Gear Button for Column Projection / Selection
            btn_gear = ui.button(icon='settings', on_click=dlg_columns.open).props('dense flat outline rounded text-xs text-gray-400 hover:text-indigo-400')
            with btn_gear:
                ui.tooltip('Columns & Projection Manager')

            btn_run = ui.button('Run', icon='play_arrow').classes('modern-btn-primary text-xs px-3 py-1 font-bold')

        # Grid Box
        grid_box = ui.column().classes('w-full flex-1')

        # Live Bottom Aggregation Bar
        with ui.element('div').classes('w-full p-2 rounded-xl bg-gray-50 dark:bg-gray-900 border border-gray-200 dark:border-gray-800 flex items-center justify-between gap-3 text-xs flex-wrap font-mono shadow-sm'):
            with ui.row().classes('items-center gap-2'):
                ui.icon('calculate', size='16px').classes('text-indigo-500')
                lbl_stat_cell = ui.label('Click any cell to compute live column aggregations').classes('text-gray-400 font-semibold')
            with ui.row().classes('items-center gap-2 flex-wrap'):
                lbl_stat_count = ui.badge('COUNT: -', color='indigo').props('rounded outline').classes('text-[11px]')
                lbl_stat_sum = ui.badge('SUM: -', color='emerald').props('rounded outline').classes('text-[11px]')
                lbl_stat_avg = ui.badge('AVG: -', color='purple').props('rounded outline').classes('text-[11px]')
                lbl_stat_min = ui.badge('MIN: -', color='blue').props('rounded outline').classes('text-[11px]')
                lbl_stat_max = ui.badge('MAX: -', color='rose').props('rounded outline').classes('text-[11px]')

        def _update_standalone_aggregations(col_name: str, cur_df: pl.DataFrame):
            if not col_name or cur_df is None or col_name not in cur_df.columns:
                return
            try:
                series = cur_df[col_name]
                dt = str(series.dtype).lower()
                is_num = any(n in dt for n in ('int', 'float', 'decimal', 'numeric'))
                total_r = len(series)
                non_null = series.drop_nulls().len()
                null_cnt = total_r - non_null

                lbl_stat_cell.set_text(f"Column: [{col_name}] ({series.dtype})")
                lbl_stat_count.set_text(f"COUNT: {non_null:,} ({null_cnt:,} null)")

                if is_num:
                    s_sum = series.sum()
                    s_mean = series.mean()
                    s_min = series.min()
                    s_max = series.max()
                    lbl_stat_sum.set_text(f"SUM: {s_sum:,.2f}" if isinstance(s_sum, float) else f"SUM: {s_sum:,}")
                    lbl_stat_avg.set_text(f"AVG: {s_mean:,.2f}" if s_mean is not None else "AVG: N/A")
                    lbl_stat_min.set_text(f"MIN: {s_min:,.2f}" if isinstance(s_min, float) else f"MIN: {s_min:,}")
                    lbl_stat_max.set_text(f"MAX: {s_max:,.2f}" if isinstance(s_max, float) else f"MAX: {s_max:,}")
                else:
                    n_unq = series.n_unique()
                    min_val = str(series.drop_nulls().min())[:15] if non_null > 0 else "N/A"
                    max_val = str(series.drop_nulls().max())[:15] if non_null > 0 else "N/A"
                    lbl_stat_sum.set_text(f"DISTINCT: {n_unq:,}")
                    lbl_stat_avg.set_text(f"NULLS: {null_cnt:,}")
                    lbl_stat_min.set_text(f"MIN: {min_val}")
                    lbl_stat_max.set_text(f"MAX: {max_val}")
            except Exception:
                pass

        def _on_standalone_cell_click(e):
            args = getattr(e, 'args', {})
            val = args.get('value')
            col = args.get('colId') or (args.get('colDef') or {}).get('field') or 'col'
            row = args.get('data') or {}
            row_idx = args.get('rowIndex', 0)
            state['active_cell_val'] = val
            state['active_cell_col'] = col
            state['active_row_data'] = row
            val_disp = str(val) if val is not None else 'NULL'
            if len(val_disp) > 28:
                val_disp = val_disp[:25] + '...'
            lbl_cell_info.set_text(f"R{row_idx+1}:{col} = {val_disp}")
            if state['last_result_df'] is not None:
                _update_standalone_aggregations(col, state['last_result_df'])

        def _render_standalone_grid(data_df):
            grid_box.clear()
            if data_df is not None and len(data_df) > 10000:
                data_df = data_df.head(10000)
            state['last_result_df'] = data_df
            with grid_box:
                if data_df is None or len(data_df) == 0:
                    ui.label('No data returned by query.').classes('text-sm text-gray-400 p-4')
                    return

                col_defs = []
                for col in data_df.columns:
                    dt = str(data_df.schema.get(col, '')).lower()
                    is_numeric = any(n in dt for n in ('int', 'float', 'decimal', 'numeric'))
                    is_date = any(d in dt for d in ('date', 'time'))
                    c_def = {
                        'field': col,
                        'headerName': col,
                        'sortable': True,
                        'filter': 'agNumberColumnFilter' if is_numeric else ('agDateColumnFilter' if is_date else 'agTextColumnFilter'),
                        'floatingFilter': True,
                        'resizable': True,
                        'minWidth': 110,
                    }
                    if is_numeric:
                        c_def['type'] = 'numericColumn'
                    if col in state['pinned_columns']:
                        c_def['pinned'] = state['pinned_columns'][col]
                    col_defs.append(c_def)

                options = {
                    'suppressContextMenu': True,
                    'defaultColDef': {
                        'sortable': True,
                        'filter': True,
                        'floatingFilter': True,
                        'resizable': True,
                        'minWidth': 110,
                    },
                    'columnDefs': col_defs,
                    'rowSelection': 'single',
                    'enableCellTextSelection': True,
                    'pagination': True,
                    'paginationPageSize': 50,
                    'rowHeight': 34,
                }

                # Standalone Sheet Full Right-Click Context Menu
                with ui.context_menu().classes('p-1 rounded-xl shadow-2xl modern-card border border-gray-200 dark:border-gray-800 text-xs min-w-[240px]'):
                    with ui.element('div').classes('px-3 py-1.5 border-b border-gray-100 dark:border-gray-800'):
                        ui.label('Excel++ Context Menu').classes('font-bold text-[11px] font-mono text-indigo-400 truncate')

                    # Group 1: Clipboard Copying
                    with ui.column().classes('w-full gap-0.5 py-1'):
                        ui.menu_item('📋 Copy Cell Value', on_click=lambda: ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(str(state["active_cell_val"]))});') if state['active_cell_val'] is not None else ui.notify('Click a cell first', type='warning')).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('🏷️ Copy Column Name', on_click=lambda: ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(str(state["active_cell_col"]))});') if state['active_cell_col'] else None).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('📑 Copy Row (TSV for Excel)', on_click=lambda: _copy_standalone_row_tsv(state['active_row_data'])).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('📊 Copy Row (CSV)', on_click=lambda: _copy_standalone_row_csv(state['active_row_data'])).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('📦 Copy Row (JSON)', on_click=lambda: ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(json.dumps(state["active_row_data"], indent=2, default=str))});') if state['active_row_data'] else None).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('📑 Copy All Column Headers', on_click=lambda: ui.run_javascript(f'navigator.clipboard.writeText({json.dumps(", ".join(df.columns))});') if df is not None else None).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')

                    ui.separator().classes('my-0.5')

                    # Group 2: Excel Instant Filter & Sort Actions
                    with ui.column().classes('w-full gap-0.5 py-1'):
                        def _st_filter():
                            col, val = state['active_cell_col'], state['active_cell_val']
                            if not col: return
                            if val is None:
                                where = f'"{col}" IS NULL'
                            elif isinstance(val, (int, float)):
                                where = f'"{col}" = {val}'
                            else:
                                esc = str(val).replace("'", "''")
                                where = f'"{col}" = \'{esc}\''
                            txt_formula.value = f'SELECT * FROM {table_name} WHERE {where} LIMIT 1000;'
                            _run_standalone_query()
                        ui.menu_item('🔍 Filter by this Cell Value', on_click=_st_filter).classes('text-xs text-indigo-500 font-semibold hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')

                        def _st_exclude():
                            col, val = state['active_cell_col'], state['active_cell_val']
                            if not col: return
                            if val is None:
                                where = f'"{col}" IS NOT NULL'
                            elif isinstance(val, (int, float)):
                                where = f'"{col}" != {val}'
                            else:
                                esc = str(val).replace("'", "''")
                                where = f'"{col}" != \'{esc}\''
                            txt_formula.value = f'SELECT * FROM {table_name} WHERE {where} LIMIT 1000;'
                            _run_standalone_query()
                        ui.menu_item('🚫 Exclude this Cell Value', on_click=_st_exclude).classes('text-xs text-rose-500 font-semibold hover:bg-rose-50 dark:hover:bg-rose-950/40 rounded px-2.5 py-1')

                        def _st_sort(asc):
                            col = state['active_cell_col']
                            if not col: return
                            txt_formula.value = f'SELECT * FROM {table_name} ORDER BY "{col}" {"ASC" if asc else "DESC"} LIMIT 1000;'
                            _run_standalone_query()
                        ui.menu_item('📈 Sort Ascending by Column', on_click=lambda: _st_sort(True)).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')
                        ui.menu_item('📉 Sort Descending by Column', on_click=lambda: _st_sort(False)).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')

                        def _st_reset():
                            txt_formula.value = f'SELECT * FROM {table_name} LIMIT 1000;'
                            _run_standalone_query()
                        ui.menu_item('↺ Clear Filter & Show All', on_click=_st_reset).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')

                    ui.separator().classes('my-0.5')

                    # Group 3: Column Projection, Pinning & Auto-Fit
                    with ui.column().classes('w-full gap-0.5 py-1'):
                        def _st_pin(side):
                            col = state['active_cell_col']
                            if not col:
                                ui.notify('Click a cell in the column to pin first', type='warning')
                                return
                            state['pinned_columns'][col] = side
                            _render_standalone_grid(state['last_result_df'])
                            ui.notify(f"Pinned column '{col}' to {side}", type='info')

                        def _st_unpin():
                            col = state['active_cell_col']
                            if not col:
                                ui.notify('Click a cell in the column to unpin first', type='warning')
                                return
                            if col in state['pinned_columns']:
                                del state['pinned_columns'][col]
                                _render_standalone_grid(state['last_result_df'])
                                ui.notify(f"Unpinned column '{col}'", type='info')

                        def _st_autofit():
                            try:
                                ui.run_javascript("""
                                    document.querySelectorAll('.ag-root').forEach(el => {
                                        const api = el.__agGrid?.gridOptions?.api;
                                        if (api) { api.autoSizeAllColumns(); }
                                    });
                                """)
                                ui.notify('Auto-fitted columns to content width', type='positive')
                            except Exception as ex:
                                ui.notify(f"Auto-fit error: {ex}", type='warning')

                        ui.menu_item('⚙️ Columns & Projection Manager', on_click=dlg_columns.open).classes('text-xs text-indigo-400 font-semibold hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('📌 Pin Column Left', on_click=lambda: _st_pin('left')).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('📌 Pin Column Right', on_click=lambda: _st_pin('right')).classes('text-xs hover:bg-indigo-50 dark:hover:bg-indigo-950/40 rounded px-2.5 py-1')
                        ui.menu_item('🔓 Unpin Column', on_click=_st_unpin).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')
                        ui.menu_item('↔️ Auto-Fit Columns', on_click=_st_autofit).classes('text-xs hover:bg-gray-100 dark:hover:bg-gray-800 rounded px-2.5 py-1')

                grid = ui.aggrid.from_polars(data_df, options=options)
                grid.classes('w-full h-full ag-theme-quartz-dark')
                grid.on('cellClicked', _on_standalone_cell_click)
                grid.on('cellContextMenu', _on_standalone_cell_click)

        def _run_standalone_query():
            q = (txt_formula.value or '').strip()
            if not q:
                return
            try:
                t0 = time.perf_counter()
                # Stream max 10,000 rows for interactive grid viewport to prevent memory crash and socket drops
                res = query_engine.execute(q, max_rows=10000)
                dt_ms = (time.perf_counter() - t0) * 1000
                total_ds = dataset.get('rows', len(res))
                if len(res) >= 10000 and total_ds > 10000:
                    badge_rows.set_text(f"10,000 / {total_ds:,} rows (capped)")
                else:
                    badge_rows.set_text(f"{len(res):,} / {total_ds:,} rows")
                badge_latency.set_text(f"⚡ {dt_ms:.1f} ms")
                _render_standalone_grid(res)
            except Exception as ex:
                ui.notify(f"Query error: {str(ex)}", type='negative')

        btn_run.on('click', _run_standalone_query)
        txt_formula.on('keydown.enter', _run_standalone_query)

        _render_standalone_grid(df.head(1000) if df is not None else None)


@ui.page('/')
def index():
    """Main route handler."""
    app_instance = DataStudioApp()
    app_instance.start()


if __name__ in {"__main__", "__mp_main__"}:
    ui.run(
        index,
        title="Data Studio Pro (Parquet & CSV)",
        host=config.host,
        port=config.port,
        favicon="📊",
        dark=True,
    )
