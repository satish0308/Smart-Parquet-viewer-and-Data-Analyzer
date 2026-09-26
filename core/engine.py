"""Polars-based parquet reading engine with lazy loading and pagination."""

import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

import polars as pl
import pyarrow.parquet as pq


@dataclass
class ColumnInfo:
    """Information about a single column."""
    name: str
    dtype: str
    nullable: bool = True
    min_val: Optional[str] = None
    max_val: Optional[str] = None
    null_count: Optional[int] = None


@dataclass
class RowGroupInfo:
    """Information about a single row group."""
    num_rows: int
    total_byte_size: int
    columns: list = field(default_factory=list)


@dataclass
class FileMetadata:
    """Metadata about a parquet file."""
    file_path: str
    num_rows: int
    num_columns: int
    num_row_groups: int
    format_version: str
    created_by: Optional[str]
    schema: list[ColumnInfo] = field(default_factory=list)
    row_groups: list[RowGroupInfo] = field(default_factory=list)
    file_size_bytes: int = 0
    estimated_memory_bytes: int = 0


@dataclass
class DataChunk:
    """A chunk of data for pagination."""
    data: pl.DataFrame
    offset: int
    limit: int
    total_rows: int


class ParquetEngine:
    """High-performance parquet engine using Polars."""

    def __init__(self):
        self._file_handle: Optional[pq.ParquetFile] = None
        self._lazy_frame: Optional[pl.LazyFrame] = None
        self._full_df: Optional[pl.DataFrame] = None
        self._file_path: Optional[str] = None
        self._metadata: Optional[FileMetadata] = None

    @property
    def file_path(self) -> Optional[str]:
        return self._file_path

    @property
    def metadata(self) -> Optional[FileMetadata]:
        return self._metadata

    @property
    def is_loaded(self) -> bool:
        return self._full_df is not None

    @property
    def lazy_frame(self) -> Optional[pl.LazyFrame]:
        return self._lazy_frame

    def extract_metadata(self, file_path: str) -> FileMetadata:
        """Extract metadata from parquet or csv file."""
        file_path = str(Path(file_path).resolve())
        self._file_path = file_path
        is_csv = file_path.lower().endswith(('.csv', '.tsv', '.csv.gz'))
        is_excel = file_path.lower().endswith(('.xlsx', '.xls'))
        is_json = file_path.lower().endswith(('.json', '.jsonl', '.ndjson'))

        if is_excel:
            df = pl.read_excel(file_path, engine='openpyxl')
            schema = [
                ColumnInfo(name=col, dtype=str(dt), nullable=True)
                for col, dt in df.schema.items()
            ]
            num_rows = len(df)
            file_size = os.path.getsize(file_path)
            row_groups = [
                RowGroupInfo(
                    num_rows=num_rows,
                    total_byte_size=file_size,
                    columns=[{"name": c, "compression": "ZIP/XML", "compressed_size": file_size // max(len(schema), 1)} for c in df.columns]
                )
            ]
            self._metadata = FileMetadata(
                file_path=file_path,
                num_rows=num_rows,
                num_columns=len(schema),
                num_row_groups=1,
                format_version="Excel",
                created_by="OpenPyXL Engine",
                schema=schema,
                row_groups=row_groups,
                file_size_bytes=file_size,
                estimated_memory_bytes=file_size * 3,
            )
            return self._metadata

        if is_json:
            file_size = os.path.getsize(file_path)
            if file_path.lower().endswith(('.jsonl', '.ndjson')):
                lf = pl.scan_ndjson(file_path)
                schema_dict = lf.collect_schema()
                schema = [
                    ColumnInfo(name=col, dtype=str(dt), nullable=True)
                    for col, dt in schema_dict.items()
                ]
                try:
                    num_rows = lf.select(pl.len()).collect().item()
                except Exception:
                    num_rows = 0
            else:
                df = pl.read_json(file_path)
                schema = [
                    ColumnInfo(name=col, dtype=str(dt), nullable=True)
                    for col, dt in df.schema.items()
                ]
                num_rows = len(df)

            row_groups = [
                RowGroupInfo(
                    num_rows=num_rows,
                    total_byte_size=file_size,
                    columns=[{"name": c.name, "compression": "NONE", "compressed_size": file_size // max(len(schema), 1)} for c in schema]
                )
            ]
            self._metadata = FileMetadata(
                file_path=file_path,
                num_rows=num_rows,
                num_columns=len(schema),
                num_row_groups=1,
                format_version="JSON",
                created_by="Polars JSON Engine",
                schema=schema,
                row_groups=row_groups,
                file_size_bytes=file_size,
                estimated_memory_bytes=file_size * 2,
            )
            return self._metadata

        if is_csv:
            sep = '\t' if file_path.lower().endswith('.tsv') else ','
            lf = pl.scan_csv(file_path, separator=sep, infer_schema_length=10000, ignore_errors=True)
            schema_dict = lf.collect_schema()
            schema = [
                ColumnInfo(name=col, dtype=str(dt), nullable=True)
                for col, dt in schema_dict.items()
            ]
            try:
                num_rows = lf.select(pl.len()).collect().item()
            except Exception:
                num_rows = 0

            file_size = os.path.getsize(file_path)
            row_groups = [
                RowGroupInfo(
                    num_rows=num_rows,
                    total_byte_size=file_size,
                    columns=[{"name": c, "compression": "NONE", "compressed_size": file_size // max(len(schema), 1)} for c in schema_dict.keys()]
                )
            ]
            self._metadata = FileMetadata(
                file_path=file_path,
                num_rows=num_rows,
                num_columns=len(schema),
                num_row_groups=1,
                format_version="CSV",
                created_by="Polars CSV Engine",
                schema=schema,
                row_groups=row_groups,
                file_size_bytes=file_size,
                estimated_memory_bytes=file_size * 2,
            )
            return self._metadata

        pf = pq.ParquetFile(file_path, memory_map=True)
        self._file_handle = pf

        row_groups = []
        num_cols = pf.metadata.num_columns
        col_mins = {j: [] for j in range(num_cols)}
        col_maxs = {j: [] for j in range(num_cols)}
        col_nulls = {j: 0 for j in range(num_cols)}
        has_stats = {j: False for j in range(num_cols)}

        for i in range(pf.metadata.num_row_groups):
            rg = pf.metadata.row_group(i)
            columns = []
            for j in range(rg.num_columns):
                col = rg.column(j)
                col_info = {
                    "name": col.path_in_schema,
                    "compression": str(col.compression),
                    "physical_type": str(col.physical_type),
                    "compressed_size": col.total_compressed_size,
                    "uncompressed_size": col.total_uncompressed_size,
                }
                if col.is_stats_set:
                    has_stats[j] = True
                    s_min = str(col.statistics.min) if col.statistics.min is not None else None
                    s_max = str(col.statistics.max) if col.statistics.max is not None else None
                    s_null = col.statistics.null_count
                    col_info["min"] = s_min
                    col_info["max"] = s_max
                    col_info["null_count"] = s_null

                    if col.statistics.min is not None:
                        col_mins[j].append(col.statistics.min)
                    if col.statistics.max is not None:
                        col_maxs[j].append(col.statistics.max)
                    if s_null is not None:
                        col_nulls[j] += s_null
                columns.append(col_info)
            row_groups.append(RowGroupInfo(
                num_rows=rg.num_rows,
                total_byte_size=rg.total_byte_size,
                columns=columns,
            ))

        schema = []
        for j, field in enumerate(pf.schema_arrow):
            c_min = str(min(col_mins[j])) if col_mins[j] else None
            c_max = str(max(col_maxs[j])) if col_maxs[j] else None
            c_null = col_nulls[j] if has_stats[j] else None
            schema.append(ColumnInfo(
                name=field.name,
                dtype=str(field.type),
                nullable=field.nullable,
                min_val=c_min,
                max_val=c_max,
                null_count=c_null,
            ))

        # Estimate memory usage (rough approximation)
        estimated_memory = sum(
            col["uncompressed_size"] for rg in row_groups for col in rg.columns
        )

        self._metadata = FileMetadata(
            file_path=file_path,
            num_rows=pf.metadata.num_rows,
            num_columns=pf.metadata.num_columns,
            num_row_groups=pf.metadata.num_row_groups,
            format_version=str(pf.metadata.format_version),
            created_by=pf.metadata.created_by,
            schema=schema,
            row_groups=row_groups,
            file_size_bytes=os.path.getsize(file_path),
            estimated_memory_bytes=estimated_memory,
        )
        return self._metadata

    def load_lazy(self, file_path: Optional[str] = None) -> pl.LazyFrame:
        """Load file as a lazy frame for memory-efficient processing."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")
        self._file_path = str(Path(path).resolve())
        path = self._file_path

        if path.lower().endswith(('.xlsx', '.xls')):
            df = pl.read_excel(path, engine='openpyxl')
            self._lazy_frame = df.lazy()
        elif path.lower().endswith(('.jsonl', '.ndjson')):
            self._lazy_frame = pl.scan_ndjson(path)
        elif path.lower().endswith('.json'):
            df = pl.read_json(path)
            self._lazy_frame = df.lazy()
        elif path.lower().endswith(('.csv', '.tsv', '.csv.gz')):
            sep = '\t' if path.lower().endswith('.tsv') else ','
            self._lazy_frame = pl.scan_csv(path, separator=sep, infer_schema_length=10000, ignore_errors=True)
        else:
            self._lazy_frame = pl.scan_parquet(path)
        return self._lazy_frame

    def load_chunk(
        self,
        offset: int = 0,
        limit: int = 1000,
        file_path: Optional[str] = None,
    ) -> DataChunk:
        """Load a chunk of data for pagination."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")
        self._file_path = str(Path(path).resolve())
        path = self._file_path

        lf = self.load_lazy(path)
        df = lf.slice(offset, limit).collect()
        total = self.metadata.num_rows if self.metadata else len(df)
        return DataChunk(
            data=df,
            offset=offset,
            limit=limit,
            total_rows=total,
        )

    def load_full(self, file_path: Optional[str] = None) -> pl.DataFrame:
        """Load entire file into memory."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")
        self._file_path = str(Path(path).resolve())
        path = self._file_path

        if path.lower().endswith(('.xlsx', '.xls')):
            self._full_df = pl.read_excel(path, engine='openpyxl')
        elif path.lower().endswith(('.jsonl', '.ndjson')):
            self._full_df = pl.read_ndjson(path)
        elif path.lower().endswith('.json'):
            self._full_df = pl.read_json(path)
        elif path.lower().endswith(('.csv', '.tsv', '.csv.gz')):
            sep = '\t' if path.lower().endswith('.tsv') else ','
            self._full_df = pl.read_csv(path, separator=sep, infer_schema_length=10000, ignore_errors=True)
        else:
            self._full_df = pl.read_parquet(path)
        self._lazy_frame = self._full_df.lazy()
        return self._full_df

    def load_sample(
        self,
        n_rows: int = 1000,
        file_path: Optional[str] = None,
    ) -> pl.DataFrame:
        """Load a sample of rows."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")
        self._file_path = str(Path(path).resolve())
        path = self._file_path

        total_rows = self.metadata.num_rows if self.metadata else None
        if total_rows and n_rows >= total_rows:
            return self.load_full(path)

        lf = self.load_lazy(path)
        return lf.limit(n_rows).collect()

    def filter_data(
        self,
        predicates: list[tuple],
        offset: int = 0,
        limit: int = 1000,
    ) -> DataChunk:
        """
        Apply filters and return paginated results.
        predicates: list of (column, operator, value) tuples
        """
        lf = self._get_lazy_frame()

        for col, op, val in predicates:
            match op:
                case "=":
                    lf = lf.filter(pl.col(col) == val)
                case "!=":
                    lf = lf.filter(pl.col(col) != val)
                case ">":
                    lf = lf.filter(pl.col(col) > val)
                case "<":
                    lf = lf.filter(pl.col(col) < val)
                case ">=":
                    lf = lf.filter(pl.col(col) >= val)
                case "<=":
                    lf = lf.filter(pl.col(col) <= val)
                case "contains":
                    lf = lf.filter(pl.col(col).str.contains(val))
                case "in":
                    lf = lf.filter(pl.col(col).is_in(val))

        total = lf.count().collect().item()
        df = lf.slice(offset, limit).collect()
        return DataChunk(
            data=df,
            offset=offset,
            limit=limit,
            total_rows=total,
        )

    def get_dtypes(self) -> dict[str, str]:
        """Get column dtypes from loaded data."""
        if self._full_df is not None:
            return {col: str(self._full_df[col].dtype) for col in self._full_df.columns}
        if self._metadata is not None:
            return {col.name: col.dtype for col in self._metadata.schema}
        raise ValueError("No data loaded")

    def get_column_names(self) -> list[str]:
        """Get column names from loaded data."""
        if self._full_df is not None:
            return self._full_df.columns
        if self._metadata is not None:
            return [col.name for col in self._metadata.schema]
        raise ValueError("No data loaded")

    def _get_lazy_frame(self) -> pl.LazyFrame:
        """Get or create lazy frame."""
        if self._lazy_frame is None:
            if self._file_path:
                self.load_lazy()
            else:
                raise ValueError("No file loaded")
        return self._lazy_frame

    def to_polars_df(self) -> pl.DataFrame:
        """Get data as Polars DataFrame."""
        if self._full_df is not None:
            return self._full_df
        if self._file_path:
            return self.load_full()
        raise ValueError("No data loaded")

    def reset(self):
        """Reset the engine state."""
        self._file_handle = None
        self._lazy_frame = None
        self._full_df = None
        self._file_path = None
        self._metadata = None
