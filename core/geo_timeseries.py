"""Geospatial Mapping & Time-Series Analytics Studio.

Provides automatic geospatial coordinate detection, interactive Plotly Mapbox mapping,
and high-speed Polars-driven time-series resampling, rolling windows, and anomaly detection.
"""

from dataclasses import dataclass, field
import re
from typing import Any, Dict, List, Optional, Tuple

import plotly.express as px
import plotly.graph_objects as go
import polars as pl
from core.viz import apply_theme_and_grid


@dataclass
class GeoCoordinateDetection:
    """Detected coordinate pair or spatial columns."""
    lat_col: Optional[str] = None
    lon_col: Optional[str] = None
    wkt_col: Optional[str] = None
    is_spatial: bool = False


@dataclass
class TimeSeriesCandidate:
    """Detected time dimension and numeric metrics."""
    time_col: str
    dtype: str
    numeric_cols: List[str] = field(default_factory=list)


class GeoTimeSeriesStudio:
    """Analytical engine for geospatial and temporal dataset exploration."""

    @staticmethod
    def detect_spatial_columns(df: pl.DataFrame) -> GeoCoordinateDetection:
        """Inspect dataframe schema and column names for spatial coordinates."""
        cols = df.columns
        lat_candidates = ["lat", "latitude", "lat_deg", "y_coord", "pickup_latitude", "dropoff_latitude", "start_lat"]
        lon_candidates = ["lon", "lng", "longitude", "lon_deg", "x_coord", "pickup_longitude", "dropoff_longitude", "start_lng"]

        found_lat = None
        found_lon = None
        found_wkt = None

        col_map = {c.lower(): c for c in cols}

        for cand in lat_candidates:
            if cand in col_map:
                found_lat = col_map[cand]
                break

        for cand in lon_candidates:
            if cand in col_map:
                found_lon = col_map[cand]
                break

        # Check for WKT / geometry column
        for c in cols:
            cl = c.lower()
            if any(k in cl for k in ("wkt", "geom", "geometry", "shape")):
                found_wkt = c
                break

        is_spatial = bool((found_lat and found_lon) or found_wkt)
        return GeoCoordinateDetection(
            lat_col=found_lat,
            lon_col=found_lon,
            wkt_col=found_wkt,
            is_spatial=is_spatial,
        )

    @staticmethod
    def detect_time_dimensions(df: pl.DataFrame) -> List[TimeSeriesCandidate]:
        """Detect date/time columns and eligible numeric metrics for time-series analysis."""
        time_cols = []
        numeric_cols = [c for c in df.columns if df[c].dtype.is_numeric()]

        for c in df.columns:
            dtype = df[c].dtype
            if dtype in (pl.Date, pl.Datetime):
                time_cols.append(TimeSeriesCandidate(time_col=c, dtype=str(dtype), numeric_cols=numeric_cols))
            elif dtype == pl.String:
                cl = c.lower()
                if any(k in cl for k in ("date", "time", "timestamp", "year", "month", "day", "created_at", "updated_at")):
                    time_cols.append(TimeSeriesCandidate(time_col=c, dtype="String (Castable)", numeric_cols=numeric_cols))

        return time_cols

    @staticmethod
    def create_geo_map(
        df: pl.DataFrame,
        lat_col: str,
        lon_col: str,
        color_col: Optional[str] = None,
        size_col: Optional[str] = None,
        map_style: str = "open-street-map",
        max_points: int = 5000,
        dark_mode: bool = True,
    ) -> go.Figure:
        """Create high-performance interactive geospatial scatter plot without pandas."""
        # Clean null coordinates and filter valid bounding coordinates
        clean_df = (
            df.select([c for c in [lat_col, lon_col, color_col, size_col] if c is not None and c in df.columns])
            .filter(
                pl.col(lat_col).is_not_null()
                & pl.col(lon_col).is_not_null()
                & (pl.col(lat_col).cast(pl.Float64) >= -90.0)
                & (pl.col(lat_col).cast(pl.Float64) <= 90.0)
                & (pl.col(lon_col).cast(pl.Float64) >= -180.0)
                & (pl.col(lon_col).cast(pl.Float64) <= 180.0)
            )
            .head(max_points)
        )

        lats = [float(x) for x in clean_df[lat_col].to_list()]
        lons = [float(x) for x in clean_df[lon_col].to_list()]
        
        marker_dict: Dict[str, Any] = {"size": 8, "color": "#6366f1"}
        if color_col and color_col in clean_df.columns:
            if clean_df[color_col].dtype.is_numeric():
                marker_dict["color"] = [float(x) if x is not None else 0.0 for x in clean_df[color_col].to_list()]
                marker_dict["colorscale"] = "Viridis"
                marker_dict["showscale"] = True

        fig = go.Figure()
        
        # Support Plotly 7+ Scattermap or fallback to Scattergeo
        if hasattr(go, "Scattermap"):
            fig.add_trace(
                go.Scattermap(
                    lat=lats,
                    lon=lons,
                    mode="markers",
                    marker=marker_dict,
                )
            )
            fig.update_layout(
                map=dict(
                    style="open-street-map",
                    zoom=1.5,
                    center=dict(lat=sum(lats)/len(lats) if lats else 0, lon=sum(lons)/len(lons) if lons else 0),
                )
            )
        else:
            fig.add_trace(
                go.Scattergeo(
                    lat=lats,
                    lon=lons,
                    mode="markers",
                    marker=marker_dict,
                )
            )

        fig.update_layout(
            margin=dict(l=0, r=0, t=30, b=0),
            paper_bgcolor="rgba(0,0,0,0)",
            plot_bgcolor="rgba(0,0,0,0)",
            height=550,
        )
        return fig

    @staticmethod
    def resample_and_decompose(
        df: pl.DataFrame,
        time_col: str,
        metric_col: str,
        rollup_interval: str = "1d",
        agg_func: str = "sum",
        rolling_window: int = 7,
        anomaly_threshold: float = 2.5,
        dark_mode: bool = True,
    ) -> Tuple[go.Figure, pl.DataFrame, int]:
        """Resample time-series data, calculate moving averages, and identify anomalies."""
        # Cast time column to Datetime if string
        work_df = df.select([time_col, metric_col]).drop_nulls()

        if work_df[time_col].dtype == pl.String:
            try:
                work_df = work_df.with_columns(
                    pl.col(time_col).str.to_datetime(strict=False).alias(time_col)
                ).drop_nulls()
            except Exception:
                try:
                    work_df = work_df.with_columns(
                        pl.col(time_col).str.to_date(strict=False).cast(pl.Datetime).alias(time_col)
                    ).drop_nulls()
                except Exception:
                    pass

        work_df = work_df.sort(time_col)

        # Dynamic aggregation expression
        if agg_func == "mean":
            agg_expr = pl.col(metric_col).mean().alias("value")
        elif agg_func == "min":
            agg_expr = pl.col(metric_col).min().alias("value")
        elif agg_func == "max":
            agg_expr = pl.col(metric_col).max().alias("value")
        elif agg_func == "count":
            agg_expr = pl.col(metric_col).count().alias("value")
        else:
            agg_expr = pl.col(metric_col).sum().alias("value")

        # Rollup aggregation
        resampled = (
            work_df.group_by_dynamic(time_col, every=rollup_interval)
            .agg(agg_expr)
            .sort(time_col)
        )

        # Calculate moving average, rolling standard deviation, and Z-score
        series_std = float(resampled["value"].std() or 1.0)
        analyzed = (
            resampled.with_columns([
                pl.col("value").rolling_mean(window_size=rolling_window).alias("moving_avg"),
                pl.col("value").rolling_std(window_size=rolling_window).alias("rolling_std"),
            ])
            .with_columns([
                (pl.col("moving_avg").fill_null(pl.col("value")) + (anomaly_threshold * pl.col("rolling_std").fill_null(series_std))).alias("upper_band"),
                (pl.col("moving_avg").fill_null(pl.col("value")) - (anomaly_threshold * pl.col("rolling_std").fill_null(series_std))).alias("lower_band"),
            ])
            .with_columns([
                (
                    (pl.col("value") > pl.col("upper_band"))
                    | (pl.col("value") < pl.col("lower_band"))
                    | ((pl.col("value") - pl.col("moving_avg")).abs() > (anomaly_threshold * series_std))
                ).fill_null(False).alias("is_anomaly")
            ])
        )

        anomalies_count = int(analyzed.filter(pl.col("is_anomaly")).shape[0])

        # Build multi-trace interactive Plotly chart with native python lists
        fig = go.Figure()

        time_list = [str(x) for x in analyzed[time_col].to_list()]
        val_list = [float(x) if x is not None else 0.0 for x in analyzed["value"].to_list()]
        ma_list = [float(x) if x is not None else None for x in analyzed["moving_avg"].to_list()]
        upper_list = [float(x) if x is not None else None for x in analyzed["upper_band"].to_list()]
        lower_list = [float(x) if x is not None else None for x in analyzed["lower_band"].to_list()]

        # 1. Raw aggregated metric trace
        fig.add_trace(
            go.Scatter(
                x=time_list,
                y=val_list,
                mode="lines",
                name=f"{metric_col} ({agg_func.title()})",
                line=dict(color="#6366f1", width=2),
            )
        )

        # 2. Moving average trace
        fig.add_trace(
            go.Scatter(
                x=time_list,
                y=ma_list,
                mode="lines",
                name=f"{rolling_window}-Period Moving Avg",
                line=dict(color="#f59e0b", width=2, dash="dash"),
            )
        )

        # 3. Upper & Lower Bollinger confidence bands
        fig.add_trace(
            go.Scatter(
                x=time_list,
                y=upper_list,
                mode="lines",
                line=dict(width=0),
                showlegend=False,
                hoverinfo="skip",
            )
        )
        fig.add_trace(
            go.Scatter(
                x=time_list,
                y=lower_list,
                mode="lines",
                line=dict(width=0),
                fill="tonexty",
                fillcolor="rgba(99, 102, 241, 0.12)",
                name=f"±{anomaly_threshold}σ Envelope",
            )
        )

        # 4. Highlight anomaly markers
        anomaly_df = analyzed.filter(pl.col("is_anomaly"))
        if len(anomaly_df) > 0:
            anom_times = [str(x) for x in anomaly_df[time_col].to_list()]
            anom_vals = [float(x) for x in anomaly_df["value"].to_list()]
            fig.add_trace(
                go.Scatter(
                    x=anom_times,
                    y=anom_vals,
                    mode="markers",
                    name=f"Anomalies ({anomalies_count})",
                    marker=dict(color="#ef4444", size=9, symbol="diamond"),
                )
            )

        apply_theme_and_grid(fig, grid_style="Subtle Grid", dark_mode=dark_mode, title=f"Time-Series Decomposition: {metric_col} ({rollup_interval})")

        return fig, analyzed, anomalies_count
