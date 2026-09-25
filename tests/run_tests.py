"""Standalone test script for Parquet Explorer Fast.

Run with: python tests/run_tests.py
"""

import os
import sys
import tempfile
import traceback
from pathlib import Path

# Add parent directory to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

import polars as pl
import duckdb


def test_imports():
    """Test that all modules can be imported."""
    print("Testing imports...", end=" ")
    try:
        from config import config
        from core.engine import ParquetEngine, FileMetadata, ColumnInfo, RowGroupInfo
        from core.query import SQLQueryEngine
        from core.viz import ChartDataBuilder
        from core.profiler import ColumnProfiler, ColumnStats
        from core.export import ExportService
        from services.file_service import FileService
        from services.session import SessionState
        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_config():
    """Test configuration."""
    print("Testing config...", end=" ")
    try:
        from config import config
        assert config.host == "0.0.0.0"
        assert config.port == 8080
        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        return False


def test_parquet_engine(sample_parquet_file):
    """Test ParquetEngine."""
    print("Testing ParquetEngine...", end=" ")
    try:
        from core.engine import ParquetEngine

        engine = ParquetEngine()
        metadata = engine.extract_metadata(sample_parquet_file)

        assert metadata.num_rows == 10
        assert metadata.num_columns == 6  # Updated to match actual test data
        assert metadata.num_row_groups == 1
        assert len(metadata.schema) > 0

        df = engine.load_full(sample_parquet_file)
        assert len(df) == 10

        engine.reset()
        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_chart_data_builder(sample_dataframe):
    """Test ChartDataBuilder."""
    print("Testing ChartDataBuilder...", end=" ")
    try:
        from core.viz import ChartDataBuilder

        builder = ChartDataBuilder(sample_dataframe)

        # Test histogram
        data = builder.get_histogram_data('value')
        assert 'x' in data
        assert 'y' in data

        # Test bar chart
        data = builder.get_bar_chart_data('category')
        assert 'x' in data
        assert 'y' in data

        # Test scatter
        data = builder.get_scatter_data('id', 'value')
        assert 'x' in data
        assert 'y' in data

        # Test box plot
        data = builder.get_box_plot_data('value')
        assert 'data' in data

        # Test correlation
        data = builder.get_correlation_matrix()
        assert 'z' in data
        assert 'x' in data
        assert 'y' in data

        # Test pie chart
        data = builder.get_pie_chart_data('category')
        assert 'values' in data
        assert 'labels' in data

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_column_profiler(sample_dataframe):
    """Test ColumnProfiler."""
    print("Testing ColumnProfiler...", end=" ")
    try:
        from core.profiler import ColumnProfiler

        profiler = ColumnProfiler(sample_dataframe)

        # Test numeric column
        stats = profiler.profile_column('value')
        assert stats.column == 'value'
        assert stats.count == 5
        assert stats.mean is not None
        assert stats.std is not None

        # Test string column
        stats = profiler.profile_column('name')
        assert stats.column == 'name'
        assert stats.count == 5

        # Test all columns
        all_stats = profiler.profile_all()
        assert len(all_stats) == 4  # sample_dataframe has 4 columns

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_export_service(sample_dataframe):
    """Test ExportService."""
    print("Testing ExportService...", end=" ")
    try:
        from core.export import ExportService

        # Test CSV
        csv_bytes = ExportService.to_csv(sample_dataframe)
        assert isinstance(csv_bytes, bytes)
        assert len(csv_bytes) > 0

        # Test JSON
        json_bytes = ExportService.to_json(sample_dataframe)
        assert isinstance(json_bytes, bytes)
        assert len(json_bytes) > 0

        # Test Excel
        excel_bytes, truncated = ExportService.to_excel(sample_dataframe)
        assert isinstance(excel_bytes, bytes)
        assert truncated is False

        # Test Parquet
        parquet_bytes = ExportService.to_parquet(sample_dataframe)
        assert isinstance(parquet_bytes, bytes)
        assert len(parquet_bytes) > 0

        # Test prepare_export
        result = ExportService.prepare_export(sample_dataframe, columns=['id', 'value'])
        assert len(result.columns) == 2

        result = ExportService.prepare_export(sample_dataframe, row_filter="first", n_rows=2)
        assert len(result) == 2

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_sql_query_engine(sample_dataframe):
    """Test SQLQueryEngine."""
    print("Testing SQLQueryEngine...", end=" ")
    try:
        from core.query import SQLQueryEngine

        engine = SQLQueryEngine()
        engine.register_table('test_table', sample_dataframe)

        # Execute query
        result = engine.execute("SELECT * FROM test_table WHERE id > 2")
        assert isinstance(result, pl.DataFrame)
        assert len(result) == 3  # id 3, 4, 5

        # Get tables
        tables = engine.get_tables()
        assert 'test_table' in tables

        # Get table info
        info = engine.get_table_info('test_table')
        assert info['name'] == 'test_table'
        assert info['rows'] == 5

        engine.reset()
        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_file_service(tmp_path):
    """Test FileService."""
    print("Testing FileService...", end=" ")
    try:
        from services.file_service import FileService

        # Create test structure
        (tmp_path / "subdir").mkdir()
        (tmp_path / "file.txt").touch()
        (tmp_path / "test.parquet").touch()

        # Test browse
        result = FileService.browse_directory(str(tmp_path))
        assert "directories" in result
        assert "parquet_files" in result
        assert "subdir" in result["directories"]

        # Test search
        files = FileService.search_parquet_files(str(tmp_path), recursive=True)
        assert len(files) == 1

        # Test file info
        (tmp_path / "test.parquet").write_bytes(b"test")
        info = FileService.get_file_info(str(tmp_path / "test.parquet"))
        assert 'size_human' in info

        # Test validate with invalid file (empty file)
        is_valid, message = FileService.validate_parquet(str(tmp_path / "test.parquet"))
        assert is_valid is False  # Empty file is not valid parquet

        # Create a valid parquet file for testing
        valid_parquet = tmp_path / "valid.parquet"
        df_valid = pl.DataFrame({"col1": [1, 2, 3], "col2": ["a", "b", "c"]})
        df_valid.write_parquet(valid_parquet)
        is_valid, message = FileService.validate_parquet(str(valid_parquet))
        assert is_valid is True

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_session_state(sample_dataframe):
    """Test SessionState."""
    print("Testing SessionState...", end=" ")
    try:
        from services.session import SessionState

        session = SessionState()
        assert session.file_path is None
        assert session.file_loaded is False
        assert session.engine is not None
        assert session.query_engine is not None

        session.file_path = "/test.parquet"
        session.file_loaded = True
        session.reset()

        assert session.file_path is None
        assert session.file_loaded is False

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_column_info_dtype():
    """Test ColumnInfo dtype field name."""
    print("Testing ColumnInfo dtype field...", end=" ")
    try:
        from core.engine import ColumnInfo

        col = ColumnInfo(name="test", dtype="int64")
        assert col.dtype == "int64"
        assert hasattr(col, 'dtype')
        assert not hasattr(col, 'type')

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_numeric_column_detection():
    """Test that ChartDataBuilder detects various numeric types."""
    print("Testing numeric column detection...", end=" ")
    try:
        from core.viz import ChartDataBuilder
        import polars as pl

        df = pl.DataFrame({
            'int8': pl.Series([1, 2, 3], dtype=pl.Int8),
            'int16': pl.Series([1, 2, 3], dtype=pl.Int16),
            'int32': pl.Series([1, 2, 3], dtype=pl.Int32),
            'int64': pl.Series([1, 2, 3], dtype=pl.Int64),
            'float32': pl.Series([1.0, 2.0, 3.0], dtype=pl.Float32),
            'float64': pl.Series([1.0, 2.0, 3.0], dtype=pl.Float64),
            'string': ['a', 'b', 'c']
        })

        builder = ChartDataBuilder(df)
        assert len(builder.numeric_cols) == 6  # All int and float columns

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def test_empty_dataframe_handling():
    """Test handling of empty dataframes."""
    print("Testing empty dataframe handling...", end=" ")
    try:
        from core.viz import ChartDataBuilder
        from core.profiler import ColumnProfiler

        df = pl.DataFrame()

        profiler = ColumnProfiler(df)
        result = profiler.profile_all()
        assert len(result) == 0

        builder = ChartDataBuilder(df)
        # Numeric columns should be empty
        assert len(builder.numeric_cols) == 0

        print("PASSED")
        return True
    except Exception as e:
        print(f"FAILED: {e}")
        traceback.print_exc()
        return False


def run_all_tests():
    """Run all tests and report results."""
    print("=" * 60)
    print("Parquet Explorer Fast - Test Suite")
    print("=" * 60)
    print()

    # Create fixtures
    with tempfile.NamedTemporaryFile(suffix='.parquet', delete=False) as f:
        sample_parquet_file = f.name
    df = pl.DataFrame({
        'id': [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
        'name': ['Alice', 'Bob', 'Charlie', 'David', 'Eve', 'Frank', 'Grace', 'Henry', 'Ivy', 'Jack'],
        'age': [25, 30, 35, 40, 45, 50, 55, 60, 65, 70],
        'salary': [50000, 60000, 70000, 80000, 90000, 100000, 110000, 120000, 130000, 140000],
        'department': ['Engineering', 'Sales', 'Engineering', 'Marketing', 'Sales',
                       'Engineering', 'Marketing', 'Sales', 'Engineering', 'Marketing'],
        'is_active': [True, True, False, True, True, False, True, True, False, True]
    })
    df.write_parquet(sample_parquet_file)

    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)

        sample_dataframe = pl.DataFrame({
            'id': [1, 2, 3, 4, 5],
            'name': ['A', 'B', 'C', 'D', 'E'],
            'value': [10.5, 20.3, 30.1, 40.7, 50.2],
            'category': ['X', 'Y', 'X', 'Y', 'X']
        })

        tests = [
            ("Imports", lambda: test_imports()),
            ("Config", lambda: test_config()),
            ("Parquet Engine", lambda: test_parquet_engine(sample_parquet_file)),
            ("ChartDataBuilder", lambda: test_chart_data_builder(sample_dataframe)),
            ("ColumnProfiler", lambda: test_column_profiler(sample_dataframe)),
            ("ExportService", lambda: test_export_service(sample_dataframe)),
            ("SQLQueryEngine", lambda: test_sql_query_engine(sample_dataframe)),
            ("FileService", lambda: test_file_service(tmp_path)),
            ("SessionState", lambda: test_session_state(sample_dataframe)),
            ("ColumnInfo dtype", lambda: test_column_info_dtype()),
            ("Numeric column detection", lambda: test_numeric_column_detection()),
            ("Empty dataframe handling", lambda: test_empty_dataframe_handling()),
        ]

        passed = 0
        failed = 0

        for name, test_func in tests:
            if test_func():
                passed += 1
            else:
                failed += 1
            print()

        print("=" * 60)
        print(f"Results: {passed} passed, {failed} failed")
        print("=" * 60)

        # Cleanup
        os.unlink(sample_parquet_file)

        return failed == 0


if __name__ == "__main__":
    success = run_all_tests()
    sys.exit(0 if success else 1)
