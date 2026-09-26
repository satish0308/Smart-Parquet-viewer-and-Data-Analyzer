"""Comprehensive unit tests for the extended Visualization Studio."""

import polars as pl
import pytest

from core.viz import (
    COLOR_PALETTES,
    aggregate_dataframe,
    apply_theme_and_grid,
    build_chart_figure,
)


@pytest.fixture
def sample_sales_df():
    """Sample dataset with categorical, numeric, and group columns."""
    return pl.DataFrame({
        'category': ['Tech', 'Health', 'Finance', 'Tech', 'Health', 'Finance', 'Retail', 'Tech', 'Auto', 'Energy'],
        'region': ['North', 'North', 'South', 'South', 'East', 'East', 'West', 'West', 'North', 'South'],
        'sales': [120.5, 80.0, 210.3, 140.0, 95.5, 310.0, 50.2, 190.8, 45.0, 220.0],
        'profit': [25.0, 15.2, 45.0, 30.1, 18.0, 65.5, 8.0, 40.0, 5.0, 35.0],
        'units': [12, 8, 21, 14, 9, 31, 5, 19, 4, 22],
    })


def test_aggregate_dataframe_count(sample_sales_df):
    """Test group-by COUNT aggregation."""
    agg_df, metric_col, formula = aggregate_dataframe(sample_sales_df, x_col='category', agg_func='COUNT')
    assert metric_col == 'count'
    assert 'COUNT(*)' in formula
    assert len(agg_df) == 6  # 6 unique categories
    assert 'count' in agg_df.columns
    assert agg_df['count'].sum() == len(sample_sales_df)


def test_aggregate_dataframe_sum_with_color(sample_sales_df):
    """Test group-by SUM aggregation with secondary color/group dimension."""
    agg_df, metric_col, formula = aggregate_dataframe(
        sample_sales_df,
        x_col='category',
        y_col='sales',
        agg_func='SUM',
        color_col='region',
        top_n=3
    )
    assert metric_col == 'sales_sum'
    assert 'SUM(sales)' in formula
    assert 'region' in agg_df.columns
    # Only top 3 categories are retained
    assert len(agg_df['category'].unique()) <= 3


def test_aggregate_dataframe_metrics(sample_sales_df):
    """Test AVG, MIN, MAX, MEDIAN, STDDEV aggregations."""
    for agg in ['AVG (Mean)', 'MIN', 'MAX', 'MEDIAN', 'STD DEV']:
        agg_df, metric_col, formula = aggregate_dataframe(
            sample_sales_df,
            x_col='category',
            y_col='profit',
            agg_func=agg
        )
        assert metric_col in agg_df.columns
        assert len(agg_df) > 0


def test_build_chart_figure_bar(sample_sales_df):
    """Test bar chart figure construction with orientation, grouping, and styling."""
    fig_v, df_v, meta_v = build_chart_figure(
        sample_sales_df,
        chart_type='Bar Chart',
        x_col='category',
        y_col='sales',
        agg_func='SUM',
        color_col='region',
        barmode='Grouped',
        orientation='Vertical',
        palette='Default (Indigo)',
        grid_style='Subtle Grid'
    )
    assert meta_v['chart_type'] == 'Bar Chart'
    assert len(fig_v.data) > 0

    # Horizontal Bar
    fig_h, df_h, meta_h = build_chart_figure(
        sample_sales_df,
        chart_type='Bar Chart',
        x_col='category',
        y_col='sales',
        agg_func='SUM',
        color_col='region',
        barmode='Stacked',
        orientation='Horizontal',
        palette='Emerald',
        grid_style='Prominent Grid'
    )
    assert len(fig_h.data) > 0


def test_build_chart_figure_line_and_area(sample_sales_df):
    """Test Line and Area chart figures."""
    fig_line, _, _ = build_chart_figure(
        sample_sales_df,
        chart_type='Line Chart',
        x_col='category',
        y_col='sales',
        agg_func='AVG (Mean)',
        color_col='region'
    )
    assert len(fig_line.data) > 0

    fig_area, _, _ = build_chart_figure(
        sample_sales_df,
        chart_type='Area Chart',
        x_col='category',
        y_col='sales',
        agg_func='SUM'
    )
    assert len(fig_area.data) > 0


def test_build_chart_figure_scatter(sample_sales_df):
    """Test Scatter Plot with raw and aggregated points."""
    # Raw scatter
    fig_raw, _, meta_raw = build_chart_figure(
        sample_sales_df,
        chart_type='Scatter Plot',
        x_col='sales',
        y_col='profit',
        color_col='region',
        agg_func='None (Raw / Sampled)'
    )
    assert meta_raw['chart_type'] == 'Scatter Plot'
    assert len(fig_raw.data) > 0

    # Aggregated scatter
    fig_agg, _, meta_agg = build_chart_figure(
        sample_sales_df,
        chart_type='Scatter Plot',
        x_col='category',
        y_col='sales',
        agg_func='SUM'
    )
    assert 'Aggregated' in meta_agg['chart_type']


def test_build_chart_figure_histogram_and_box(sample_sales_df):
    """Test Histogram and Box Plot figures."""
    fig_hist, _, meta_hist = build_chart_figure(
        sample_sales_df,
        chart_type='Histogram',
        x_col='sales',
        color_col='region'
    )
    assert meta_hist['chart_type'] == 'Histogram'

    fig_box, _, meta_box = build_chart_figure(
        sample_sales_df,
        chart_type='Box Plot',
        x_col='category',
        y_col='sales'
    )
    assert meta_box['chart_type'] == 'Box Plot'


def test_build_chart_figure_pie_and_donut(sample_sales_df):
    """Test Pie Chart and Donut Chart figures."""
    fig_pie, _, meta_pie = build_chart_figure(
        sample_sales_df,
        chart_type='Pie Chart',
        x_col='category',
        y_col='sales',
        agg_func='SUM'
    )
    assert meta_pie['chart_type'] == 'Pie Chart'
    assert fig_pie.data[0].hole == 0.0

    fig_donut, _, meta_donut = build_chart_figure(
        sample_sales_df,
        chart_type='Donut Chart',
        x_col='category',
        agg_func='COUNT'
    )
    assert meta_donut['chart_type'] == 'Donut Chart'
    assert fig_donut.data[0].hole > 0.0


def test_build_chart_figure_correlation_heatmap(sample_sales_df):
    """Test Correlation Heatmap without any pandas dependency."""
    fig_corr, corr_df, meta_corr = build_chart_figure(
        sample_sales_df,
        chart_type='Correlation Heatmap',
        palette='Viridis'
    )
    assert meta_corr['chart_type'] == 'Correlation Heatmap'
    assert corr_df.shape[0] >= 3
    assert len(fig_corr.data) == 1


def test_chart_grid_styles(sample_sales_df):
    """Verify various grid styles apply correctly."""
    for style in ['Subtle Grid', 'Prominent Grid', 'X-Axis Only', 'Y-Axis Only', 'No Grid']:
        fig, _, _ = build_chart_figure(
            sample_sales_df,
            chart_type='Bar Chart',
            x_col='category',
            agg_func='COUNT',
            grid_style=style
        )
        assert fig is not None
