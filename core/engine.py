"""Polars-based parquet reading engine with lazy loading and pagination."""

import os
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional, Union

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
            lf = pl.scan_csv(file_path, separator=sep, infer_schema_length=10000, ignore_errors=True, truncate_ragged_lines=True)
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

    def extract_multi_file_metadata(self, file_paths: list[str]) -> FileMetadata:
        """Extract combined metadata across a collection of files (e.g. partitioned dataset)."""
        if not file_paths:
            raise ValueError("No file paths provided")
        clean_paths = [str(Path(p).resolve()) for p in file_paths]
        self._file_path = clean_paths

        first_path = clean_paths[0]
        is_csv = first_path.lower().endswith(('.csv', '.tsv', '.csv.gz'))
        is_excel = first_path.lower().endswith(('.xlsx', '.xls'))
        is_json = first_path.lower().endswith(('.json', '.jsonl', '.ndjson'))

        total_size = sum(os.path.getsize(p) for p in clean_paths if os.path.exists(p))

        if is_excel:
            dfs = [pl.read_excel(p, engine='openpyxl') for p in clean_paths]
            combined = pl.concat(dfs, how='diagonal_relaxed')
            schema = [
                ColumnInfo(name=col, dtype=str(dt), nullable=True)
                for col, dt in combined.schema.items()
            ]
            self._metadata = FileMetadata(
                file_path=clean_paths[0],
                num_rows=len(combined),
                num_columns=len(schema),
                num_row_groups=len(clean_paths),
                format_version="Excel (Multi-file)",
                created_by=f"OpenPyXL ({len(clean_paths)} files)",
                schema=schema,
                file_size_bytes=total_size,
                estimated_memory_bytes=total_size * 3,
            )
            return self._metadata

        if is_csv:
            sep = '\t' if first_path.lower().endswith('.tsv') else ','
            try:
                lf = pl.concat(
                    [pl.scan_csv(p, separator=sep, infer_schema_length=10000, ignore_errors=True, truncate_ragged_lines=True) for p in clean_paths],
                    how='diagonal_relaxed'
                )
            except Exception:
                lf = pl.scan_csv(clean_paths, separator=sep, infer_schema_length=10000, ignore_errors=True, truncate_ragged_lines=True)
            schema_dict = lf.collect_schema()
            schema = [
                ColumnInfo(name=col, dtype=str(dt), nullable=True)
                for col, dt in schema_dict.items()
            ]
            try:
                num_rows = lf.select(pl.len()).collect().item()
            except Exception:
                num_rows = 0
            self._metadata = FileMetadata(
                file_path=clean_paths[0],
                num_rows=num_rows,
                num_columns=len(schema),
                num_row_groups=len(clean_paths),
                format_version="CSV (Multi-file)",
                created_by=f"Polars CSV ({len(clean_paths)} files)",
                schema=schema,
                file_size_bytes=total_size,
                estimated_memory_bytes=total_size * 2,
            )
            return self._metadata

        if is_json:
            if first_path.lower().endswith(('.jsonl', '.ndjson')):
                try:
                    lf = pl.concat([pl.scan_ndjson(p) for p in clean_paths], how='diagonal_relaxed')
                except Exception:
                    lf = pl.scan_ndjson(clean_paths)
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
                dfs = [pl.read_json(p) for p in clean_paths]
                combined = pl.concat(dfs, how='diagonal_relaxed')
                schema = [
                    ColumnInfo(name=col, dtype=str(dt), nullable=True)
                    for col, dt in combined.schema.items()
                ]
                num_rows = len(combined)
            self._metadata = FileMetadata(
                file_path=clean_paths[0],
                num_rows=num_rows,
                num_columns=len(schema),
                num_row_groups=len(clean_paths),
                format_version="JSON (Multi-file)",
                created_by=f"Polars JSON ({len(clean_paths)} files)",
                schema=schema,
                file_size_bytes=total_size,
                estimated_memory_bytes=total_size * 2,
            )
            return self._metadata

        # Parquet multi-file
        total_rows = 0
        total_groups = 0
        first_pf = None
        seen_cols: dict[str, ColumnInfo] = {}
        for p in clean_paths:
            try:
                pf = pq.ParquetFile(p, memory_map=True)
                if first_pf is None:
                    first_pf = pf
                total_rows += pf.metadata.num_rows
                total_groups += pf.metadata.num_row_groups
                for field in pf.schema_arrow:
                    if field.name not in seen_cols:
                        seen_cols[field.name] = ColumnInfo(
                            name=field.name,
                            dtype=str(field.type),
                            nullable=True,
                        )
            except Exception as ex:
                print(f"Error inspecting parquet file {p}: {ex}")

        if first_pf is None:
            raise ValueError("Could not read any valid parquet files")

        schema = list(seen_cols.values())

        self._metadata = FileMetadata(
            file_path=clean_paths[0],
            num_rows=total_rows,
            num_columns=len(schema),
            num_row_groups=total_groups,
            format_version=str(first_pf.metadata.format_version),
            created_by=f"PyArrow Multi-file ({len(clean_paths)} partitions)",
            schema=schema,
            file_size_bytes=total_size,
            estimated_memory_bytes=total_size * 2,
        )
        return self._metadata

    def load_lazy(self, file_path: Optional[Union[str, list[str]]] = None) -> pl.LazyFrame:
        """Load file or list of files as a lazy frame for memory-efficient processing."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")

        if isinstance(path, (list, tuple)):
            clean_paths = [str(Path(p).resolve()) for p in path]
            self._file_path = clean_paths
            first = clean_paths[0]
            if first.lower().endswith(('.xlsx', '.xls')):
                dfs = [pl.read_excel(p, engine='openpyxl') for p in clean_paths]
                self._full_df = pl.concat(dfs, how='diagonal_relaxed')
                self._lazy_frame = self._full_df.lazy()
            elif first.lower().endswith(('.jsonl', '.ndjson')):
                try:
                    self._lazy_frame = pl.concat([pl.scan_ndjson(p) for p in clean_paths], how='diagonal_relaxed')
                except Exception:
                    self._lazy_frame = pl.scan_ndjson(clean_paths)
            elif first.lower().endswith('.json'):
                dfs = [pl.read_json(p) for p in clean_paths]
                self._full_df = pl.concat(dfs, how='diagonal_relaxed')
                self._lazy_frame = self._full_df.lazy()
            elif first.lower().endswith(('.csv', '.tsv', '.csv.gz')):
                sep = '\t' if first.lower().endswith('.tsv') else ','
                try:
                    self._lazy_frame = pl.concat(
                        [pl.scan_csv(p, separator=sep, infer_schema_length=10000, ignore_errors=True, truncate_ragged_lines=True) for p in clean_paths],
                        how='diagonal_relaxed'
                    )
                except Exception:
                    self._lazy_frame = pl.scan_csv(clean_paths, separator=sep, infer_schema_length=10000, ignore_errors=True, truncate_ragged_lines=True)
            else:
                try:
                    self._lazy_frame = pl.concat([pl.scan_parquet(p) for p in clean_paths], how='diagonal_relaxed')
                except Exception:
                    self._lazy_frame = pl.scan_parquet(clean_paths)
            return self._lazy_frame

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
            self._lazy_frame = pl.scan_csv(path, separator=sep, infer_schema_length=10000, ignore_errors=True, truncate_ragged_lines=True)
        else:
            self._lazy_frame = pl.scan_parquet(path)
        return self._lazy_frame

    def load_chunk(
        self,
        offset: int = 0,
        limit: int = 1000,
        file_path: Optional[Union[str, list[str]]] = None,
    ) -> DataChunk:
        """Load a chunk of data for pagination."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")

        lf = self.load_lazy(path)
        df = lf.slice(offset, limit).collect()
        total = self.metadata.num_rows if self.metadata else len(df)
        return DataChunk(
            data=df,
            offset=offset,
            limit=limit,
            total_rows=total,
        )

    def load_full(self, file_path: Optional[Union[str, list[str]]] = None) -> pl.DataFrame:
        """Load entire file or files into memory."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")

        if isinstance(path, (list, tuple)):
            lf = self.load_lazy(path)
            self._full_df = lf.collect()
            return self._full_df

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
            self._full_df = pl.read_csv(path, separator=sep, infer_schema_length=10000, ignore_errors=True, truncate_ragged_lines=True)
        else:
            self._full_df = pl.read_parquet(path)
        self._lazy_frame = self._full_df.lazy()
        return self._full_df

    def load_sample(
        self,
        n_rows: int = 1000,
        file_path: Optional[Union[str, list[str]]] = None,
    ) -> pl.DataFrame:
        """Load a sample of rows."""
        path = file_path or self._file_path
        if not path:
            raise ValueError("No file path provided")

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
