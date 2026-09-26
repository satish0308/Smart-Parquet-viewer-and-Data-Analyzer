"""Chart data preparation and Plotly visualization studio for Polars DataFrames."""

from typing import Any, Dict, List, Optional, Tuple, Union

import polars as pl
import plotly.express as px
import plotly.graph_objects as go


# ==========================================
# COLOR PALETTES & THEMES
# ==========================================
COLOR_PALETTES: Dict[str, Any] = {
    'Default (Indigo)': ['#6366f1', '#8b5cf6', '#ec4899', '#06b6d4', '#10b981', '#f59e0b', '#ef4444', '#3b82f6'],
    'Emerald': ['#10b981', '#059669', '#047857', '#34d399', '#14b8a6', '#0d9488', '#0f766e', '#115e59'],
    'Viridis': px.colors.sequential.Viridis,
    'Plasma': px.colors.sequential.Plasma,
    'Turbo': px.colors.sequential.Turbo,
    'Plotly': px.colors.qualitative.Plotly,
    'Bold': px.colors.qualitative.Bold,
    'Pastel': px.colors.qualitative.Pastel,
    'Safe': px.colors.qualitative.Safe,
    'Sunset': px.colors.sequential.Sunset,
}


def apply_theme_and_grid(
    fig: go.Figure,
    grid_style: str = "Subtle Grid",
    dark_mode: bool = True,
    title: Optional[str] = None
) -> go.Figure:
    """Apply unified modern theme, font styling, and grid lines to Plotly figure."""
    tpl = 'plotly_dark' if dark_mode else 'plotly_white'
    fig.update_layout(
        template=tpl,
        paper_bgcolor='rgba(0,0,0,0)',
        plot_bgcolor='rgba(0,0,0,0)',
        margin=dict(l=40, r=30, t=50 if title else 30, b=40),
        font=dict(family='Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif', size=12),
        legend=dict(
            orientation='h',
            yanchor='bottom',
            y=1.02,
            xanchor='right',
            x=1,
            bgcolor='rgba(0,0,0,0)',
            title=dict(text="")
        )
    )
    if title:
        fig.update_layout(title=dict(text=title, font=dict(size=14, weight='bold')))

    # Grid line styling
    alpha = 0.22 if 'Prominent' in grid_style else 0.08
    grid_col = f"rgba(255, 255, 255, {alpha})" if dark_mode else f"rgba(0, 0, 0, {alpha})"
    zero_col = "rgba(255, 255, 255, 0.18)" if dark_mode else "rgba(0, 0, 0, 0.18)"

    show_x = grid_style in ('Subtle Grid', 'Prominent Grid', 'X-Axis Only')
    show_y = grid_style in ('Subtle Grid', 'Prominent Grid', 'Y-Axis Only')

    fig.update_xaxes(
        showgrid=show_x,
        gridcolor=grid_col if show_x else None,
        gridwidth=1,
        zeroline=True,
        zerolinecolor=zero_col
    )
    fig.update_yaxes(
        showgrid=show_y,
        gridcolor=grid_col if show_y else None,
        gridwidth=1,
        zeroline=True,
        zerolinecolor=zero_col
    )
    return fig


def aggregate_dataframe(
    df: pl.DataFrame,
    x_col: str,
    y_col: Optional[str] = None,
    agg_func: str = "COUNT",
    color_col: Optional[str] = None,
    top_n: Optional[int] = 30,
    sort_order: str = "Metric (High to Low)"
) -> Tuple[pl.DataFrame, str, str]:
    """
    Perform multi-dimensional group-by aggregation in Polars.
    Returns: (aggregated_df, metric_col_name, display_formula)
    """
    group_cols = [x_col]
    has_color = bool(color_col and color_col != 'None' and color_col != x_col and color_col in df.columns)
    if has_color:
        group_cols.append(color_col)

    norm_agg = agg_func.upper().strip()
    if 'COUNT' in norm_agg or not y_col or y_col == 'None':
        metric_col = 'count'
        agg_expr = pl.len().alias(metric_col)
        display_formula = f"COUNT(*) GROUP BY {', '.join(group_cols)}"
    else:
        # Check numeric or cast
        cast_expr = pl.col(y_col)
        if not df[y_col].dtype.is_numeric():
            cast_expr = pl.col(y_col).cast(pl.Float64, strict=False)

        if 'SUM' in norm_agg:
            metric_col = f"{y_col}_sum"
            agg_expr = cast_expr.sum().alias(metric_col)
            display_formula = f"SUM({y_col}) GROUP BY {', '.join(group_cols)}"
        elif 'AVG' in norm_agg or 'MEAN' in norm_agg:
            metric_col = f"{y_col}_avg"
            agg_expr = cast_expr.mean().alias(metric_col)
            display_formula = f"AVG({y_col}) GROUP BY {', '.join(group_cols)}"
        elif 'MIN' in norm_agg:
            metric_col = f"{y_col}_min"
            agg_expr = cast_expr.min().alias(metric_col)
            display_formula = f"MIN({y_col}) GROUP BY {', '.join(group_cols)}"
        elif 'MAX' in norm_agg:
            metric_col = f"{y_col}_max"
            agg_expr = cast_expr.max().alias(metric_col)
            display_formula = f"MAX({y_col}) GROUP BY {', '.join(group_cols)}"
        elif 'MEDIAN' in norm_agg:
            metric_col = f"{y_col}_median"
            agg_expr = cast_expr.median().alias(metric_col)
            display_formula = f"MEDIAN({y_col}) GROUP BY {', '.join(group_cols)}"
        elif 'STD' in norm_agg:
            metric_col = f"{y_col}_std"
            agg_expr = cast_expr.std().alias(metric_col)
            display_formula = f"STDDEV({y_col}) GROUP BY {', '.join(group_cols)}"
        else:
            metric_col = f"{y_col}_sum"
            agg_expr = cast_expr.sum().alias(metric_col)
            display_formula = f"SUM({y_col}) GROUP BY {', '.join(group_cols)}"

    # Group by and aggregate
    agg_df = df.group_by(group_cols).agg(agg_expr).drop_nulls(subset=[metric_col])

    # Top N filtering on the primary X dimension
    if top_n and top_n > 0 and len(agg_df) > 0:
        top_x = (
            agg_df.group_by(x_col)
            .agg(pl.col(metric_col).sum().abs().alias('__tot'))
            .sort('__tot', descending=True)
            .head(top_n)
        )[x_col].to_list()
        agg_df = agg_df.filter(pl.col(x_col).is_in(top_x))

    # Apply sorting
    if sort_order == 'Metric (High to Low)':
        agg_df = agg_df.sort(metric_col, descending=True)
    elif sort_order == 'Metric (Low to High)':
        agg_df = agg_df.sort(metric_col, descending=False)
    elif 'A-Z' in sort_order:
        agg_df = agg_df.sort(x_col, descending=False)
    elif 'Z-A' in sort_order:
        agg_df = agg_df.sort(x_col, descending=True)

    return agg_df, metric_col, display_formula


def build_chart_figure(
    df: pl.DataFrame,
    chart_type: str = "Bar Chart",
    x_col: Optional[str] = None,
    y_col: Optional[str] = None,
    agg_func: str = "COUNT",
    color_col: Optional[str] = None,
    barmode: str = "Grouped",
    orientation: str = "Vertical",
    palette: str = "Default (Indigo)",
    grid_style: str = "Subtle Grid",
    top_n: Optional[int] = 30,
    sort_order: str = "Metric (High to Low)",
    dark_mode: bool = True,
    sample_limit: int = 25000,
) -> Tuple[go.Figure, pl.DataFrame, Dict[str, Any]]:
    """
    Build a rich, high-performance Plotly Figure directly from Polars DataFrame.
    Zero pandas dependency - 100% native Polars execution.
    """
    if df is None or len(df) == 0:
        raise ValueError("Cannot generate chart from an empty dataset.")

    barmode_map = {'Grouped': 'group', 'Stacked': 'stack', 'Relative': 'relative'}
    bm = barmode_map.get(barmode, 'group')
    colors = COLOR_PALETTES.get(palette, COLOR_PALETTES['Default (Indigo)'])
    color_val = color_col if (color_col and color_col != 'None' and color_col in df.columns) else None

    # 1. Correlation Heatmap
    if chart_type == 'Correlation Heatmap':
        num_cols = [c for c in df.columns if df[c].dtype.is_numeric()]
        if len(num_cols) < 2:
            raise ValueError("Need at least 2 numeric columns for Correlation Heatmap.")
        if len(num_cols) > 25:
            num_cols = num_cols[:25]
        corr = df.select(num_cols).corr()
        cont_scale = palette if palette in ('Viridis', 'Plasma', 'Turbo', 'Sunset') else 'Viridis'
        fig = px.imshow(
            corr.to_numpy(),
            x=num_cols,
            y=num_cols,
            text_auto='.2f',
            color_continuous_scale=cont_scale,
            aspect='auto'
        )
        apply_theme_and_grid(fig, grid_style=grid_style, dark_mode=dark_mode)
        meta = {
            'chart_type': 'Correlation Heatmap',
            'rows_total': len(df),
            'rows_plotted': len(num_cols),
            'formula': f"Correlation Matrix across {len(num_cols)} numeric columns",
            'metric_col': 'correlation'
        }
        return fig, corr, meta

    # Check X column for other chart types
    if not x_col or x_col not in df.columns:
        raise ValueError(f"Please select a valid Column (X-Axis) for {chart_type}.")

    # 2. Histogram
    if chart_type == 'Histogram':
        plot_df = df.sample(min(len(df), sample_limit), seed=42) if len(df) > sample_limit else df
        fig = px.histogram(
            plot_df,
            x=x_col,
            color=color_val,
            barmode='overlay' if bm == 'group' else bm,
            nbins=40,
            color_discrete_sequence=colors
        )
        apply_theme_and_grid(fig, grid_style=grid_style, dark_mode=dark_mode)
        meta = {
            'chart_type': 'Histogram',
            'rows_total': len(df),
            'rows_plotted': len(plot_df),
            'formula': f"Histogram of {x_col}" + (f" by {color_val}" if color_val else ""),
            'metric_col': 'distribution'
        }
        return fig, plot_df.head(100), meta

    # 3. Box Plot
    if chart_type == 'Box Plot':
        plot_df = df.sample(min(len(df), sample_limit), seed=42) if len(df) > sample_limit else df
        y_val = y_col if (y_col and y_col != 'None' and y_col in df.columns) else None
        if y_val:
            fig = px.box(plot_df, x=x_col, y=y_val, color=color_val, color_discrete_sequence=colors)
        else:
            fig = px.box(plot_df, y=x_col, color=color_val, color_discrete_sequence=colors)
        apply_theme_and_grid(fig, grid_style=grid_style, dark_mode=dark_mode)
        meta = {
            'chart_type': 'Box Plot',
            'rows_total': len(df),
            'rows_plotted': len(plot_df),
            'formula': f"Box Plot of {y_val or x_col}" + (f" grouped by {x_col}" if y_val else ""),
            'metric_col': y_val or x_col
        }
        return fig, plot_df.head(100), meta

    # 4. Pie Chart / Donut Chart
    if chart_type in ('Pie Chart', 'Donut Chart'):
        agg_df, metric_col, formula = aggregate_dataframe(
            df, x_col=x_col, y_col=y_col, agg_func=agg_func,
            color_col=None, top_n=top_n or 15, sort_order=sort_order
        )
        is_donut = (chart_type == 'Donut Chart')
        fig = px.pie(
            agg_df,
            names=x_col,
            values=metric_col,
            hole=0.45 if is_donut else 0.0,
            color_discrete_sequence=colors
        )
        fig.update_traces(textposition='inside', textinfo='percent+label')
        apply_theme_and_grid(fig, grid_style='No Grid', dark_mode=dark_mode)
        meta = {
            'chart_type': chart_type,
            'rows_total': len(df),
            'rows_plotted': len(agg_df),
            'formula': formula,
            'metric_col': metric_col
        }
        return fig, agg_df, meta

    # 5. Scatter Plot
    if chart_type == 'Scatter Plot':
        if not y_col or y_col == 'None' or y_col not in df.columns:
            raise ValueError("Scatter Plot requires both X-Axis and Y-Axis columns.")

        if agg_func.startswith('None'):
            plot_df = df.sample(min(len(df), sample_limit), seed=42) if len(df) > sample_limit else df
            fig = px.scatter(plot_df, x=x_col, y=y_col, color=color_val, color_discrete_sequence=colors)
            meta = {
                'chart_type': 'Scatter Plot',
                'rows_total': len(df),
                'rows_plotted': len(plot_df),
                'formula': f"Scatter: {x_col} vs {y_col} ({len(plot_df):,} sampled points)",
                'metric_col': y_col
            }
            agg_df = plot_df
        else:
            agg_df, metric_col, formula = aggregate_dataframe(
                df, x_col=x_col, y_col=y_col, agg_func=agg_func,
                color_col=color_val, top_n=top_n, sort_order=sort_order
            )
            fig = px.scatter(agg_df, x=x_col, y=metric_col, color=color_val, size=metric_col, color_discrete_sequence=colors)
            meta = {
                'chart_type': 'Scatter Plot (Aggregated)',
                'rows_total': len(df),
                'rows_plotted': len(agg_df),
                'formula': formula,
                'metric_col': metric_col
            }

        apply_theme_and_grid(fig, grid_style=grid_style, dark_mode=dark_mode)
        return fig, agg_df, meta

    # 6. Line Chart & Area Chart
    if chart_type in ('Line Chart', 'Area Chart'):
        if agg_func.startswith('None'):
            if not y_col or y_col == 'None':
                raise ValueError(f"{chart_type} with raw data requires a Y-Axis column.")
            plot_df = df.sample(min(len(df), 5000), seed=42) if len(df) > 5000 else df
            plot_df = plot_df.sort(x_col)
            metric_col = y_col
            formula = f"Raw {chart_type} ({len(plot_df):,} points)"
            if chart_type == 'Area Chart':
                fig = px.area(plot_df, x=x_col, y=y_col, color=color_val, color_discrete_sequence=colors)
            else:
                fig = px.line(plot_df, x=x_col, y=y_col, color=color_val, color_discrete_sequence=colors)
            agg_df = plot_df
        else:
            agg_df, metric_col, formula = aggregate_dataframe(
                df, x_col=x_col, y_col=y_col, agg_func=agg_func,
                color_col=color_val, top_n=top_n, sort_order='X Label (A-Z)'
            )
            if chart_type == 'Area Chart':
                fig = px.area(agg_df, x=x_col, y=metric_col, color=color_val, color_discrete_sequence=colors)
            else:
                fig = px.line(agg_df, x=x_col, y=metric_col, color=color_val, markers=True, color_discrete_sequence=colors)

        apply_theme_and_grid(fig, grid_style=grid_style, dark_mode=dark_mode)
        meta = {
            'chart_type': chart_type,
            'rows_total': len(df),
            'rows_plotted': len(agg_df),
            'formula': formula,
            'metric_col': metric_col
        }
        return fig, agg_df, meta

    # 7. Bar Chart (Default)
    if agg_func.startswith('None'):
        plot_df = df.sample(min(len(df), sample_limit), seed=42) if len(df) > sample_limit else df
        metric_col = y_col or x_col
        formula = f"Raw Bar Chart ({len(plot_df):,} rows)"
        if orientation == 'Horizontal':
            fig = px.bar(plot_df, x=y_col, y=x_col, color=color_val, orientation='h', barmode=bm, color_discrete_sequence=colors)
        else:
            fig = px.bar(plot_df, x=x_col, y=y_col, color=color_val, orientation='v', barmode=bm, color_discrete_sequence=colors)
        agg_df = plot_df
    else:
        agg_df, metric_col, formula = aggregate_dataframe(
            df, x_col=x_col, y_col=y_col, agg_func=agg_func,
            color_col=color_val, top_n=top_n, sort_order=sort_order
        )
        if orientation == 'Horizontal':
            fig = px.bar(agg_df, x=metric_col, y=x_col, color=color_val, orientation='h', barmode=bm, color_discrete_sequence=colors)
        else:
            fig = px.bar(agg_df, x=x_col, y=metric_col, color=color_val, orientation='v', barmode=bm, color_discrete_sequence=colors)

    apply_theme_and_grid(fig, grid_style=grid_style, dark_mode=dark_mode)
    meta = {
        'chart_type': 'Bar Chart',
        'rows_total': len(df),
        'rows_plotted': len(agg_df),
        'formula': formula,
        'metric_col': metric_col
    }
    return fig, agg_df, meta


# ==========================================
# BACKWARDS-COMPATIBLE BUILDER CLASS
# ==========================================
class ChartDataBuilder:
    """Build data for Plotly charts from Polars DataFrames."""

    def __init__(self, df: pl.DataFrame):
        self.df = df
        self.numeric_cols = [col for col in df.columns if df[col].dtype in (
            pl.Int8, pl.Int16, pl.Int32, pl.Int64,
            pl.Float32, pl.Float64,
            pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64
        )]

    def build_figure(self, **kwargs) -> Tuple[go.Figure, pl.DataFrame, Dict[str, Any]]:
        """Convenience bridge to build_chart_figure."""
        return build_chart_figure(self.df, **kwargs)

    def get_histogram_data(self, column: str, nbins: int = 50) -> dict:
        """Get histogram data."""
        data = self.df[column].drop_nulls()
        if len(data) == 0:
            return {"x": [], "y": [], "bin_edges": []}

        min_val = float(data.min())
        max_val = float(data.max())
        range_val = max_val - min_val

        if range_val == 0:
            return {"x": [min_val], "y": [len(data)], "bin_edges": [min_val, max_val]}

        bin_width = range_val / nbins
        bins = []
        counts = []
        for i in range(nbins):
            bin_start = min_val + i * bin_width
            bin_end = bin_start + bin_width
            count = int(data.filter((data >= bin_start) & (data < bin_end)).count())
            bins.append((bin_start + bin_end) / 2)
            counts.append(count)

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
