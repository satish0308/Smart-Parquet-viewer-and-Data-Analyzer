"""File browsing and loading service."""

import os
from pathlib import Path
from typing import Optional


class FileService:
    """Handle file operations."""

    @staticmethod
    def browse_directory(path: str) -> dict:
        """Browse a directory and return contents."""
        if not os.path.isdir(path):
            return {"error": "Invalid directory"}

        entries = sorted(os.listdir(path))
        dirs = [e for e in entries if os.path.isdir(os.path.join(path, e)) and not e.startswith('.')]
        files = [e for e in entries if os.path.isfile(os.path.join(path, e))]
        supported_files = [f for f in files if f.lower().endswith(('.parquet', '.pq', '.csv', '.tsv', '.csv.gz', '.xlsx', '.xls'))]

        return {
            "path": path,
            "directories": dirs,
            "files": files,
            "data_files": supported_files,
            "parquet_files": [f for f in files if f.lower().endswith(('.parquet', '.pq'))],
            "csv_files": [f for f in files if f.lower().endswith(('.csv', '.tsv', '.csv.gz'))],
            "excel_files": [f for f in files if f.lower().endswith(('.xlsx', '.xls'))],
        }

    @staticmethod
    def search_data_files(start_path: str, recursive: bool = False) -> list[str]:
        """Search for parquet, csv, and excel files."""
        start = Path(start_path)
        exts = ["*.parquet", "*.pq", "*.csv", "*.tsv", "*.xlsx", "*.xls"]
        found = []
        for ext in exts:
            if recursive:
                found.extend(start.rglob(ext))
            else:
                found.extend(start.glob(ext))
        return [str(f) for f in sorted(found)]

    @staticmethod
    def search_parquet_files(start_path: str, recursive: bool = False) -> list[str]:
        """Search for parquet files (backwards compatibility)."""
        start = Path(start_path)
        if recursive:
            return [str(f) for f in sorted(start.rglob("*.parquet"))]
        return [str(f) for f in sorted(start.glob("*.parquet"))]

    @staticmethod
    def get_file_info(file_path: str) -> dict:
        """Get file information."""
        if not os.path.exists(file_path):
            return {"error": "File not found"}

        stat = os.stat(file_path)
        size = stat.st_size
        for unit in ["B", "KB", "MB", "GB", "TB"]:
            if size < 1024:
                break
            size /= 1024
        size_str = f"{size:.2f} {unit}"

        return {
            "path": file_path,
            "name": os.path.basename(file_path),
            "size_bytes": stat.st_size,
            "size_human": size_str,
            "modified": stat.st_mtime,
            "is_parquet": file_path.endswith('.parquet'),
        }

    @staticmethod
    def validate_parquet(file_path: str) -> tuple[bool, str]:
        """Validate if file is a valid parquet file."""
        try:
            import pyarrow.parquet as pq
            # Check file exists and has content
            if not os.path.exists(file_path):
                return False, "File not found"
            if os.path.getsize(file_path) == 0:
                return False, "File is empty"
            pf = pq.ParquetFile(file_path)
            return True, f"Valid parquet file with {pf.metadata.num_rows} rows"
        except Exception as e:
            return False, str(e)
