"""Chart data preparation for Plotly visualizations."""

from typing import Optional

import polars as pl


class ChartDataBuilder:
    """Build data for Plotly charts from Polars DataFrames."""

    def __init__(self, df: pl.DataFrame):
        self.df = df
        self.numeric_cols = [col for col in df.columns if df[col].dtype in (pl.Int8, pl.Int16, pl.Int32, pl.Int64, pl.Float32, pl.Float64, pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64)]

    def get_histogram_data(self, column: str, nbins: int = 50) -> dict:
        """Get histogram data."""
        # Use value_counts to approximate histogram
        data = self.df[column].drop_nulls()
        if len(data) == 0:
            return {"x": [], "y": [], "bin_edges": []}

        # Calculate histogram manually
        min_val = float(data.min())
        max_val = float(data.max())
        range_val = max_val - min_val

        if range_val == 0:
            # All values are the same
            return {"x": [min_val], "y": [len(data)], "bin_edges": [min_val, max_val]}

        bin_width = range_val / nbins
        bins = []
        counts = []
        for i in range(nbins):
            bin_start = min_val + i * bin_width
            bin_end = bin_start + bin_width
            count = int(data.filter((data >= bin_start) & (data < bin_end)).count())
            bins.append((bin_start + bin_end) / 2)  # bin center
            counts.append(count)

        # Handle the last bin to include max value
        last_count = int(data.filter(data >= max_val).count())
        counts[-1] += last_count

        return {
            "x": bins,
            "y": counts,
            "bin_edges": [min_val + i * bin_width for i in range(nbins + 1)],
        }

    def get_bar_chart_data(self, x_col: str, agg: str = "count", y_col: Optional[str] = None) -> dict:
        """Get bar chart data."""
        if agg == "count":
            data = self.df[x_col].value_counts(sort=True).head(30)
            return {"x": data[x_col].to_list(), "y": data["count"].to_list(), "labels": data[x_col].to_list()}
        elif y_col:
            grouped = self.df.group_by(x_col).agg(pl.col(y_col).sum()).head(30)
            return {"x": grouped[x_col].to_list(), "y": grouped[y_col].to_list(), "labels": grouped[x_col].to_list()}
        raise ValueError("Invalid aggregation")

    def get_scatter_data(self, x_col: str, y_col: str, sample_n: int = 5000) -> dict:
        """Get scatter plot data."""
        sample = min(sample_n, len(self.df))
        sampled = self.df.sample(n=sample, seed=42)
        return {
            "x": sampled[x_col].to_list(),
            "y": sampled[y_col].to_list(),
        }

    def get_line_data(self, x_col: str, y_cols: list[str]) -> dict:
        """Get line chart data."""
        return {
            "x": self.df[x_col].to_list(),
            "y": {col: self.df[col].to_list() for col in y_cols},
        }

    def get_box_plot_data(self, column: str, group: Optional[str] = None) -> dict:
        """Get box plot data."""
        if group:
            groups = self.df[group].drop_nulls().unique().to_list()
            return {
                "groups": groups,
                "data": {str(g): self.df.filter(pl.col(group) == g)[column].drop_nulls().to_list() for g in groups},
            }
        return {"data": self.df[column].drop_nulls().to_list()}

    def get_correlation_matrix(self) -> dict:
        """Get correlation matrix for numeric columns."""
        if len(self.numeric_cols) < 2:
            raise ValueError("Need at least 2 numeric columns")
        corr = self.df[self.numeric_cols].corr()
        return {
            "z": corr.to_numpy().tolist(),
            "x": corr.columns,
            "y": corr.columns,
        }

    def get_pie_chart_data(self, column: str, top_n: int = 10) -> dict:
        """Get pie chart data."""
        data = self.df[column].value_counts(sort=True).head(top_n)
        return {
            "values": data["count"].to_list(),
            "labels": data[column].cast(pl.String).to_list(),
        }

    def get_treemap_data(self, column: str, top_n: int = 20) -> dict:
        """Get treemap data."""
        data = self.df[column].value_counts(sort=True).head(top_n)
        return {
            "values": data["count"].to_list(),
            "labels": data[column].cast(pl.String).to_list(),
        }

    def get_pair_plot_data(self, columns: list[str], sample_n: int = 1000) -> dict:
        """Get pair plot data."""
        sample = min(sample_n, len(self.df))
        sampled = self.df[columns].sample(n=sample, seed=42)
        return {
            "columns": columns,
            "data": sampled.to_dicts(),
        }
