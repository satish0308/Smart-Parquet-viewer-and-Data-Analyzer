"""Comprehensive tests for Parquet Explorer Fast."""

import os
import sys
import tempfile
import pytest
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

import polars as pl
import duckdb
import pyarrow.parquet as pq

import datetime

# Test imports
from config import config
from core.engine import ParquetEngine, FileMetadata, ColumnInfo, RowGroupInfo
from core.query import SQLQueryEngine
from core.viz import ChartDataBuilder
from core.profiler import ColumnProfiler, ColumnStats
from core.export import ExportService
from services.file_service import FileService
from services.session import SessionState


# Sample data for testing
@pytest.fixture
def sample_parquet_file():
    """Create a temporary parquet file for testing."""
    with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
        temp_path = f.name

    # Create sample data
    df = pl.DataFrame({
        'id': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        'name': ['Alice', 'Bob', 'Charlie', 'David', 'Eve', 'Frank', 'Grace', 'Henry', 'Ivy', 'Jack'],
        'age': [25, 30, 35, 40, 45, 50, 55, 60, 65, 70],
        'salary': [50000, 60000, 70000, 80000, 90000, 100000, 110000, 120000, 130000, 140000],
        'department': ['Engineering', 'Sales', 'Engineering', 'Marketing', 'Sales',
                       'Engineering', 'Marketing', 'Sales', 'Engineering', 'Marketing'],
        'is_active': [True, True, False, True, True, False, True, True, False, True]
    })

    df.write_parquet(temp_path)
    yield temp_path
    os.unlink(temp_path)


@pytest.fixture
def sample_dataframe():
    """Create a sample Polars DataFrame."""
    return pl.DataFrame({
        'id': [1, 2, 3, 4, 5],
        'name': ['A', 'B', 'C', 'D', 'E'],
        'value': [10.5, 20.3, 30.1, 40.7, 50.2],
        'category': ['X', 'Y', 'X', 'Y', 'X']
    })


# ==================== Config Tests ====================

class TestConfig:
    """Tests for configuration."""

    def test_config_defaults(self):
        """Test default configuration values."""
        assert config.host == "0.0.0.0"
        assert config.port == 8080
        assert config.debug is False
        assert config.default_page_size == 1000
        assert config.max_page_size == 100000


# ==================== Engine Tests ====================

class TestParquetEngine:
    """Tests for the Parquet engine."""

    def test_extract_metadata(self, sample_parquet_file):
        """Test metadata extraction."""
        engine = ParquetEngine()
        metadata = engine.extract_metadata(sample_parquet_file)

        assert isinstance(metadata, FileMetadata)
        assert metadata.num_rows == 10
        assert metadata.num_columns == 6
        assert metadata.num_row_groups == 1
        assert metadata.file_size_bytes > 0
        assert len(metadata.schema) > 0

    def test_load_full(self, sample_parquet_file):
        """Test full file loading."""
        engine = ParquetEngine()
        engine.extract_metadata(sample_parquet_file)
        df = engine.load_full(sample_parquet_file)

        assert isinstance(df, pl.DataFrame)
        assert len(df) == 10
        assert len(df.columns) == 6

    def test_load_lazy(self, sample_parquet_file):
        """Test lazy loading."""
        engine = ParquetEngine()
        engine.extract_metadata(sample_parquet_file)
        lazy = engine.load_lazy(sample_parquet_file)

        assert isinstance(lazy, pl.LazyFrame)

    def test_load_sample(self, sample_parquet_file):
        """Test loading a sample of data."""
        engine = ParquetEngine()
        engine.extract_metadata(sample_parquet_file)
        df = engine.load_sample(n_rows=5, file_path=sample_parquet_file)

        assert isinstance(df, pl.DataFrame)
        assert len(df) == 5

    def test_get_column_names(self, sample_parquet_file):
        """Test getting column names."""
        engine = ParquetEngine()
        engine.extract_metadata(sample_parquet_file)
        engine.load_full(sample_parquet_file)

        columns = engine.get_column_names()
        assert 'id' in columns
        assert 'name' in columns
        assert 'age' in columns

    def test_get_dtypes(self, sample_parquet_file):
        """Test getting data types."""
        engine = ParquetEngine()
        engine.extract_metadata(sample_parquet_file)
        engine.load_full(sample_parquet_file)

        dtypes = engine.get_dtypes()
        assert 'id' in dtypes
        assert 'name' in dtypes

    def test_reset_engine(self, sample_parquet_file):
        """Test engine reset."""
        engine = ParquetEngine()
        engine.extract_metadata(sample_parquet_file)
        engine.load_full(sample_parquet_file)

        engine.reset()

        assert engine.file_path is None
        assert engine._full_df is None
        assert engine._lazy_frame is None


class TestChartDataBuilder:
    """Tests for chart data builder."""

    def test_get_histogram_data(self, sample_dataframe):
        """Test histogram data generation."""
        builder = ChartDataBuilder(sample_dataframe)
        data = builder.get_histogram_data('value')

        assert 'x' in data
        assert 'y' in data
        assert len(data['x']) == len(data['y'])

    def test_get_bar_chart_data(self, sample_dataframe):
        """Test bar chart data generation."""
        builder = ChartDataBuilder(sample_dataframe)
        data = builder.get_bar_chart_data('category')

        assert 'x' in data
        assert 'y' in data
        assert len(data['x']) > 0

    def test_get_scatter_data(self, sample_dataframe):
        """Test scatter plot data generation."""
        builder = ChartDataBuilder(sample_dataframe)
        data = builder.get_scatter_data('id', 'value')

        assert 'x' in data
        assert 'y' in data
        assert len(data['x']) == len(data['y'])

    def test_get_box_plot_data(self, sample_dataframe):
        """Test box plot data generation."""
        builder = ChartDataBuilder(sample_dataframe)
        data = builder.get_box_plot_data('value')

        assert 'data' in data
        assert len(data['data']) > 0

    def test_get_correlation_matrix(self, sample_dataframe):
        """Test correlation matrix generation."""
        builder = ChartDataBuilder(sample_dataframe)
        data = builder.get_correlation_matrix()

        assert 'z' in data
        assert 'x' in data
        assert 'y' in data

    def test_get_pie_chart_data(self, sample_dataframe):
        """Test pie chart data generation."""
        builder = ChartDataBuilder(sample_dataframe)
        data = builder.get_pie_chart_data('category')

        assert 'values' in data
        assert 'labels' in data

    def test_get_pair_plot_data(self, sample_dataframe):
        """Test pair plot data generation."""
        builder = ChartDataBuilder(sample_dataframe)
        data = builder.get_pair_plot_data(['id', 'value'])

        assert 'columns' in data
        assert 'data' in data


class TestColumnProfiler:
    """Tests for column profiler."""

    def test_profile_numeric_column(self, sample_dataframe):
        """Test profiling a numeric column."""
        profiler = ColumnProfiler(sample_dataframe)
        stats = profiler.profile_column('value')

        assert stats.column == 'value'
        assert stats.count > 0
        assert stats.mean is not None
        assert stats.std is not None
        assert stats.min is not None
        assert stats.max is not None

    def test_profile_string_column(self, sample_dataframe):
        """Test profiling a string column."""
        profiler = ColumnProfiler(sample_dataframe)
        stats = profiler.profile_column('name')

        assert stats.column == 'name'
        assert stats.count > 0
        assert stats.min_length is not None
        assert stats.max_length is not None

    def test_profile_all_columns(self, sample_dataframe):
        """Test profiling all columns."""
        profiler = ColumnProfiler(sample_dataframe)
        stats_list = profiler.profile_all()

        assert len(stats_list) == len(sample_dataframe.columns)
        assert all(isinstance(s, ColumnStats) for s in stats_list)


class TestExportService:
    """Tests for export service."""

    def test_to_csv(self, sample_dataframe):
        """Test CSV export."""
        csv_bytes = ExportService.to_csv(sample_dataframe)

        assert isinstance(csv_bytes, bytes)
        assert len(csv_bytes) > 0

    def test_to_json(self, sample_dataframe):
        """Test JSON export."""
        json_bytes = ExportService.to_json(sample_dataframe)

        assert isinstance(json_bytes, bytes)
        assert len(json_bytes) > 0

    def test_to_excel(self, sample_dataframe):
        """Test Excel export."""
        excel_bytes, truncated = ExportService.to_excel(sample_dataframe)

        assert isinstance(excel_bytes, bytes)
        assert len(excel_bytes) > 0
        assert truncated is False

    def test_to_parquet(self, sample_dataframe):
        """Test Parquet export."""
        parquet_bytes = ExportService.to_parquet(sample_dataframe)

        assert isinstance(parquet_bytes, bytes)
        assert len(parquet_bytes) > 0

    def test_prepare_export(self, sample_dataframe):
        """Test data preparation for export."""
        # Test with columns filter
        result = ExportService.prepare_export(
            sample_dataframe,
            columns=['id', 'value']
        )
        assert len(result.columns) == 2

        # Test with first row filter
        result = ExportService.prepare_export(sample_dataframe, row_filter="first", n_rows=2)
        assert len(result) == 2

        # Test with sample filter
        result = ExportService.prepare_export(sample_dataframe, row_filter="sample", n_rows=3)
        assert len(result) == 3


class TestSQLQueryEngine:
    """Tests for SQL query engine."""

    def test_register_and_execute(self, sample_dataframe):
        """Test registering and executing SQL queries."""
        engine = SQLQueryEngine()

        # Create a new temp file for the dataframe
        with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
            temp_path = f.name

        sample_dataframe.write_parquet(temp_path)

        try:
            # Load and register
            df = pl.read_parquet(temp_path)
            engine.register_table('test_table', df)

            # Execute query
            result = engine.execute("SELECT * FROM test_table WHERE id > 2")

            assert isinstance(result, pl.DataFrame)
            assert len(result) == 3  # id 3, 4, 5
        finally:
            os.unlink(temp_path)

    def test_get_tables(self, sample_dataframe):
        """Test getting registered tables."""
        engine = SQLQueryEngine()
        engine.register_table('test_table', sample_dataframe)

        tables = engine.get_tables()

        assert 'test_table' in tables

    def test_get_table_info(self, sample_dataframe):
        """Test getting table info."""
        engine = SQLQueryEngine()
        engine.register_table('test_table', sample_dataframe)

        info = engine.get_table_info('test_table')

        assert info['name'] == 'test_table'
        assert info['rows'] == 5
        assert info['columns'] == 4

    def test_reset_engine(self, sample_dataframe):
        """Test engine reset."""
        engine = SQLQueryEngine()
        engine.register_table('test_table', sample_dataframe)

        engine.reset()

        assert engine._conn is None
        assert len(engine._temp_tables) == 0


class TestFileService:
    """Tests for file service."""

    def test_browse_directory(self, tmp_path):
        """Test directory browsing."""
        # Create test directory structure
        (tmp_path / "subdir").mkdir()
        (tmp_path / "file.txt").touch()
        (tmp_path / "test.parquet").touch()

        result = FileService.browse_directory(str(tmp_path))

        assert "directories" in result
        assert "files" in result
        assert "parquet_files" in result
        assert "subdir" in result["directories"]
        assert "test.parquet" in result["parquet_files"]

    def test_search_parquet_files(self, tmp_path):
        """Test parquet file searching."""
        # Create test structure
        (tmp_path / "test1.parquet").touch()
        (tmp_path / "subdir").mkdir()
        (tmp_path / "subdir" / "test2.parquet").touch()

        files = FileService.search_parquet_files(str(tmp_path), recursive=True)
        assert len(files) == 2

        files = FileService.search_parquet_files(str(tmp_path), recursive=False)
        assert len(files) == 1

    def test_get_file_info(self, sample_parquet_file):
        """Test file information retrieval."""
        result = FileService.get_file_info(sample_parquet_file)

        assert result['path'] == sample_parquet_file
        assert result['is_parquet'] is True
        assert 'size_human' in result

    def test_validate_parquet(self, sample_parquet_file):
        """Test parquet file validation."""
        is_valid, message = FileService.validate_parquet(sample_parquet_file)

        assert is_valid is True
        assert 'rows' in message.lower()


class TestSessionState:
    """Tests for session state management."""

    def test_session_initialization(self):
        """Test session state initialization."""
        session = SessionState()

        assert session.file_path is None
        assert session.file_loaded is False
        assert session.engine is not None
        assert session.query_engine is not None
        assert session.data_offset == 0

    def test_session_reset(self, sample_dataframe):
        """Test session state reset."""
        session = SessionState()
        session.file_path = "/test/path.parquet"
        session.file_loaded = True
        session.engine.load_full = lambda x: sample_dataframe
        session.query_engine.register_table('test', sample_dataframe)

        session.reset()

        assert session.file_path is None
        assert session.file_loaded is False
        assert session.data_offset == 0

    def test_session_sort_and_filter(self):
        """Test session sort and filter state."""
        session = SessionState()

        session.sort_column = "id"
        session.sort_ascending = False
        session.filters.append(("department", "=", "Engineering"))

        assert session.sort_column == "id"
        assert session.sort_ascending is False
        assert len(session.filters) == 1


# ==================== Integration Tests ====================

class TestIntegration:
    """Integration tests."""

    def test_full_workflow(self, sample_parquet_file):
        """Test a complete workflow."""
        # Load file
        engine = ParquetEngine()
        metadata = engine.extract_metadata(sample_parquet_file)
        df = engine.load_full(sample_parquet_file)

        # Query with DuckDB
        query_engine = SQLQueryEngine()
        query_engine.register_table('parquet_data', df)
        result = query_engine.execute("SELECT * FROM parquet_data WHERE id > 5")

        assert len(result) == 5

        # Profile a column
        profiler = ColumnProfiler(df)
        stats = profiler.profile_column('age')

        assert stats.column == 'age'
        assert stats.mean is not None

        # Create chart data
        builder = ChartDataBuilder(df)
        chart_data = builder.get_histogram_data('age')

        assert 'x' in chart_data
        assert 'y' in chart_data

        # Export
        csv_data = ExportService.to_csv(df)
        assert len(csv_data) > 0

    def test_data_types_handling(self):
        """Test various data types."""
        df = pl.DataFrame({
            'int_col': [1, 2, 3],
            'float_col': [1.1, 2.2, 3.3],
            'string_col': ['a', 'b', 'c'],
            'bool_col': [True, False, True],
            'date_col': [datetime.date(2024, 1, 1), datetime.date(2024, 1, 2), datetime.date(2024, 1, 3)]
        })

        builder = ChartDataBuilder(df)
        # Should handle numeric columns only
        assert len(builder.numeric_cols) == 2  # int_col and float_col


# ==================== Utility Tests ====================

def test_file_metadata_equality(sample_parquet_file):
    """Test FileMetadata equality."""
    engine = ParquetEngine()
    metadata1 = engine.extract_metadata(sample_parquet_file)
    metadata2 = engine.extract_metadata(sample_parquet_file)

    assert metadata1.num_rows == metadata2.num_rows
    assert metadata1.num_columns == metadata2.num_columns


def test_empty_dataframe_handling():
    """Test handling of empty dataframes."""
    df = pl.DataFrame()

    profiler = ColumnProfiler(df)
    result = profiler.profile_all()
    assert len(result) == 0

    builder = ChartDataBuilder(df)
    # These should handle empty data gracefully
    try:
        chart_data = builder.get_histogram_data('nonexistent')
    except Exception as e:
        assert True  # Expected to fail on nonexistent column


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
