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
