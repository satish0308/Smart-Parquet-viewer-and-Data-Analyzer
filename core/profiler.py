"""Column profiling and statistics using Polars."""

from dataclasses import dataclass, field
from typing import Optional

import polars as pl


@dataclass
class ColumnStats:
    """Statistics for a single column."""
    column: str
    dtype: str
    count: int = 0
    null_count: int = 0
    null_pct: float = 0.0
    unique_count: int = 0
    unique_pct: float = 0.0
    # Numeric stats
    mean: Optional[float] = None
    std: Optional[float] = None
    min: Optional[float] = None
    max: Optional[float] = None
    median: Optional[float] = None
    q1: Optional[float] = None
    q3: Optional[float] = None
    skewness: Optional[float] = None
    kurtosis: Optional[float] = None
    zero_count: int = 0
    negative_count: int = 0
    # String stats
    min_length: Optional[int] = None
    max_length: Optional[int] = None
    mean_length: Optional[float] = None
    empty_count: int = 0
    # Most/least frequent values
    top_values: list = field(default_factory=list)
    bottom_values: list = field(default_factory=list)


class ColumnProfiler:
    """Profile columns in a Polars DataFrame."""

    def __init__(self, df: pl.DataFrame):
        self.df = df
        self.total_rows = len(df)

    def profile_column(self, column: str) -> ColumnStats:
        """Profile a single column."""
        col_data = self.df[column]
        stats = ColumnStats(
            column=column,
            dtype=str(col_data.dtype),
            count=int(col_data.count()),
            null_count=int(col_data.null_count()),
            null_pct=round(col_data.null_count() / self.total_rows * 100, 2),
            unique_count=int(col_data.n_unique()),
            unique_pct=round(col_data.n_unique() / self.total_rows * 100, 2),
        )

        if col_data.dtype in (pl.Int64, pl.Int32, pl.Float64, pl.Float32, pl.UInt64, pl.UInt32):
            stats = self._profile_numeric(col_data, stats)
        elif col_data.dtype in (pl.String, pl.Utf8):
            stats = self._profile_string(col_data, stats)

        stats.top_values = self._get_top_values(col_data, 10)
        stats.bottom_values = self._get_bottom_values(col_data, 10)

        return stats

    def profile_all(self) -> list[ColumnStats]:
        """Profile all columns."""
        return [self.profile_column(col) for col in self.df.columns]

    def _profile_numeric(self, col_data: pl.Series, stats: ColumnStats) -> ColumnStats:
        """Profile numeric column."""
        non_null = col_data.drop_nulls()
        if len(non_null) > 0:
            stats.mean = round(float(non_null.mean()), 4)
            stats.std = round(float(non_null.std()), 4)
            stats.min = float(non_null.min())
            stats.max = float(non_null.max())
            stats.median = float(non_null.median())
            stats.q1 = float(non_null.quantile(0.25))
            stats.q3 = float(non_null.quantile(0.75))
            if len(non_null) > 1:
                stats.skewness = round(float(non_null.skew()), 4)
                stats.kurtosis = round(float(non_null.kurtosis()), 4)
            stats.zero_count = int((non_null == 0).sum())
            stats.negative_count = int((non_null < 0).sum())
        return stats

    def _profile_string(self, col_data: pl.Series, stats: ColumnStats) -> ColumnStats:
        """Profile string column."""
        non_null = col_data.drop_nulls()
        if len(non_null) > 0:
            lengths = non_null.str.len_chars()
            stats.min_length = int(lengths.min())
            stats.max_length = int(lengths.max())
            stats.mean_length = round(float(lengths.mean()), 1)
            stats.empty_count = int((non_null == "").sum())
        return stats

    def _get_top_values(self, col_data: pl.Series, n: int = 10) -> list[dict]:
        """Get most frequent values."""
        value_counts = col_data.value_counts(sort=True).head(n)
        # value_counts returns columns named 'column' and 'count'
        col_name = col_data.name
        return [
            {"value": str(row[col_name]), "count": int(row["count"]), "pct": round(row["count"] / self.total_rows * 100, 2)}
            for row in value_counts.to_dicts()
        ]

    def _get_bottom_values(self, col_data: pl.Series, n: int = 10) -> list[dict]:
        """Get least frequent values."""
        value_counts = col_data.value_counts(sort=True).tail(n)
        col_name = col_data.name
        return [
            {"value": str(row[col_name]), "count": int(row["count"]), "pct": round(row["count"] / self.total_rows * 100, 2)}
            for row in value_counts.to_dicts()
        ]

    def get_dtype_distribution(self) -> list[dict]:
        """Get distribution of data types."""
        dtypes = self.df.dtypes
        type_counts = {}
        for dt in dtypes:
            dt_str = str(dt)
            type_counts[dt_str] = type_counts.get(dt_str, 0) + 1
        return [{"type": k, "count": v} for k, v in type_counts.items()]

    def get_null_counts(self) -> list[dict]:
        """Get null counts for all columns."""
        result = []
        for col in self.df.columns:
            null_count = int(self.df[col].null_count())
            if null_count > 0:
                result.append({
                    "column": col,
                    "nulls": null_count,
                    "percentage": round(null_count / self.total_rows * 100, 2),
                })
        return sorted(result, key=lambda x: x["nulls"], reverse=True)
