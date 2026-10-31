"""Export functionality for Parquet Explorer Fast."""

import io
from typing import Optional

import polars as pl


class ExportService:
    """Export data to various formats."""

    @staticmethod
    def to_csv(df: pl.DataFrame) -> bytes:
        """Export to CSV."""
        buf = io.BytesIO()
        df.write_csv(buf)
        return buf.getvalue()

    @staticmethod
    def to_json(df: pl.DataFrame) -> bytes:
        """Export to JSON."""
        buf = io.BytesIO()
        df.write_json(buf)
        return buf.getvalue()

    @staticmethod
    def to_excel(df: pl.DataFrame, max_rows: int = 1_048_576) -> tuple[bytes, bool]:
        """Export to Excel. Returns (bytes, was_truncated)."""
        buf = io.BytesIO()
        truncated = len(df) > max_rows
        df.head(max_rows).write_excel(buf)
        return buf.getvalue(), truncated

    @staticmethod
    def to_parquet(df: pl.DataFrame) -> bytes:
        """Export to Parquet."""
        buf = io.BytesIO()
        df.write_parquet(buf)
        return buf.getvalue()

    @staticmethod
    def prepare_export(
        df: pl.DataFrame,
        columns: Optional[list[str]] = None,
        row_filter: str = "all",
        n_rows: int = 1000,
    ) -> pl.DataFrame:
        """Prepare data for export."""
        if columns:
            df = df[columns]

        match row_filter:
            case "first":
                return df.head(n_rows)
            case "last":
                return df.tail(n_rows)
            case "sample":
                return df.sample(min(n_rows, len(df)), seed=42)
            case _:
                return df

    @staticmethod
    def to_jupyter_notebook(table_name: str, file_path: str, query: str) -> str:
        """Generate a ready-to-run Jupyter Notebook (.ipynb) with DuckDB and Polars setup."""
        import json
        escaped_path = file_path.replace('\\', '/')
        is_csv = escaped_path.lower().endswith(('.csv', '.tsv', '.csv.gz'))
        is_json = escaped_path.lower().endswith(('.json', '.jsonl', '.ndjson'))

        if is_csv:
            reader = f"read_csv_auto('{escaped_path}', header=true, null_padding=true, ignore_errors=true, union_by_name=true)"
        elif is_json:
            reader = f"read_json_auto('{escaped_path}', union_by_name=true)"
        else:
            reader = f"read_parquet('{escaped_path}', union_by_name=true)"

        notebook = {
            "cells": [
                {
                    "cell_type": "markdown",
                    "metadata": {},
                    "source": [
                        f"# Data Studio Pro Analysis: `{table_name}`\n\n",
                        f"Auto-generated notebook for table `{table_name}` from source file:\n",
                        f"`{file_path}`"
                    ]
                },
                {
                    "cell_type": "code",
                    "execution_count": None,
                    "metadata": {},
                    "outputs": [],
                    "source": [
                        "# 1. Initialize DuckDB & Polars Engine\n",
                        "import duckdb\n",
                        "import polars as pl\n\n",
                        "con = duckdb.connect()\n",
                        f"con.execute(\"CREATE OR REPLACE VIEW {table_name} AS SELECT * FROM {reader};\\n\")\n",
                        f"print(\"Registered view '{table_name}' in DuckDB.\")"
                    ]
                },
                {
                    "cell_type": "code",
                    "execution_count": None,
                    "metadata": {},
                    "outputs": [],
                    "source": [
                        "# 2. Execute Query into Polars DataFrame\n",
                        f"query = \"\"\"{query.strip()}\"\"\"\n",
                        "df = pl.from_arrow(con.execute(query).to_arrow_table())\n",
                        "print(f\"Loaded {len(df):,} rows x {len(df.columns)} columns.\")\n",
                        "df.head(20)"
                    ]
                },
                {
                    "cell_type": "code",
                    "execution_count": None,
                    "metadata": {},
                    "outputs": [],
                    "source": [
                        "# 3. Inspect Schema and Summary Statistics\n",
                        "df.glimpse()"
                    ]
                }
            ],
            "metadata": {
                "kernelspec": {
                    "display_name": "Python 3",
                    "language": "python",
                    "name": "python3"
                },
                "language_info": {
                    "name": "python",
                    "version": "3.11"
                }
            },
            "nbformat": 4,
            "nbformat_minor": 4
        }
        return json.dumps(notebook, indent=2)

    @staticmethod
    def to_python_script(table_name: str, file_path: str, query: str) -> str:
        """Generate a standalone Python script (.py) using DuckDB and Polars."""
        escaped_path = file_path.replace('\\', '/')
        is_csv = escaped_path.lower().endswith(('.csv', '.tsv', '.csv.gz'))
        is_json = escaped_path.lower().endswith(('.json', '.jsonl', '.ndjson'))

        if is_csv:
            reader = f"read_csv_auto('{escaped_path}', header=true, null_padding=true, ignore_errors=true, union_by_name=true)"
        elif is_json:
            reader = f"read_json_auto('{escaped_path}', union_by_name=true)"
        else:
            reader = f"read_parquet('{escaped_path}', union_by_name=true)"

        return f'''"""
Data Studio Pro Generated Script
Table: {table_name}
Source File: {file_path}
"""

import duckdb
import polars as pl

# 1. Connect and register view
con = duckdb.connect()
con.execute("CREATE OR REPLACE VIEW {table_name} AS SELECT * FROM {reader};")

# 2. Execute query
query = """{query.strip()}"""
print(f"Executing: {{query}}")
result_arrow = con.execute(query).to_arrow_table()
df = pl.from_arrow(result_arrow)

print(f"Retrieved shape: {{df.shape}}")
print(df.head(20))
'''
