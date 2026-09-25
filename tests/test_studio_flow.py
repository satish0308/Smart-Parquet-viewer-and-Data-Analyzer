"""End-to-End verification test for DataStudioApp multi-file, deduplication, and cross-format queries."""

import os
import sys
import tempfile
from pathlib import Path

# Add project root to sys.path
sys.path.insert(0, str(Path(__file__).parent.parent))

import polars as pl
from core.engine import ParquetEngine
from core.query import SQLQueryEngine
from main import DataStudioApp, sanitize_table_name


def test_sanitize_table_name():
    assert sanitize_table_name("Fact.DownloadResult9306099b.csv") == "fact_downloadresult9306099b"
    assert sanitize_table_name("123_data.parquet") == "tbl_123_data"
    assert sanitize_table_name("sales-report.2024.csv") == "sales_report_2024"
    print("✓ sanitize_table_name passed")


def test_deduplication_and_csv_parquet():
    from main import GLOBAL_DATASETS
    GLOBAL_DATASETS.clear()
    app = DataStudioApp()

    with tempfile.TemporaryDirectory() as tmpdir:
        # Create a test CSV file
        csv_path = os.path.join(tmpdir, "Fact.DownloadResult9306099b41e44489a8984bc0e299e67b.csv")
        with open(csv_path, "w") as f:
            f.write("id,sku,quantity,price,store_id,date,status,comment\n")
            f.write("1,SKU-A,10,19.99,101,2024-01-01,COMPLETED,first order\n")

        # Create a test Parquet file
        pq_path = os.path.join(tmpdir, "stores_dim.parquet")
        df_pq = pl.DataFrame({
            "store_id": [101, 102],
            "store_name": ["Downtown Metro", "Uptown Plaza"],
            "region": ["East", "West"]
        })
        df_pq.write_parquet(pq_path)

        # 1. Load CSV file
        app.load_dataset_file(csv_path)
        assert len(app.datasets) == 1, f"Expected 1 dataset, got {len(app.datasets)}"
        tbl_name = list(app.datasets.keys())[0]
        assert app.datasets[tbl_name]["format"] == "CSV"
        assert app.datasets[tbl_name]["rows"] == 1
        assert app.datasets[tbl_name]["cols"] == 8
        print(f"✓ Successfully loaded CSV file: {tbl_name}")

        # 2. Upload the EXACT SAME CSV file a second time (simulate duplicate upload)
        app.load_dataset_file(csv_path)
        assert len(app.datasets) == 1, f"Duplicate detected! Expected 1 dataset after re-upload, got {len(app.datasets)}"
        print("✓ Deduplication verified: Re-uploading same file did not create duplicate entries!")

        # 3. Load Parquet file
        app.load_dataset_file(pq_path)
        assert len(app.datasets) == 2, f"Expected 2 datasets, got {len(app.datasets)}"
        pq_tbl = [k for k in app.datasets if k != tbl_name][0]
        assert app.datasets[pq_tbl]["format"] == "Parquet"
        assert app.datasets[pq_tbl]["rows"] == 2
        print(f"✓ Successfully loaded Parquet file: {pq_tbl}")

        # 4. Test DuckDB Cross-Format SQL Join between Parquet and CSV
        join_sql = f"""
        SELECT 
            csv.id, 
            csv.sku, 
            csv.price, 
            pq.store_name, 
            pq.region
        FROM {tbl_name} csv
        INNER JOIN {pq_tbl} pq ON csv.store_id = pq.store_id
        """
        result = app.session.query_engine.execute(join_sql)
        assert len(result) == 1
        assert result["store_name"][0] == "Downtown Metro"
        assert result["sku"][0] == "SKU-A"
        print(f"✓ Cross-Format SQL JOIN (Parquet + CSV) succeeded: {len(result)} row returned with joined columns!")

        # 5. Test removal
        app.remove_dataset(tbl_name)
        assert len(app.datasets) == 1
        assert tbl_name not in app.datasets
        print(f"✓ Safely removed CSV dataset, remaining: {list(app.datasets.keys())}")

        # 6. Test clear all
        app._clear_all_datasets()
        assert len(app.datasets) == 0
        assert app.active_table is None
        print("✓ Clear all datasets verified")


if __name__ == "__main__":
    test_sanitize_table_name()
    test_deduplication_and_csv_parquet()
    print("\n🎉 ALL PIPELINE VERIFICATIONS PASSED SUCCESSFULLY!")
