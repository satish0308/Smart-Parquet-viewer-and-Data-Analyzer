"""SQL query engine using DuckDB with Polars backend."""

from typing import Optional, Union
from pathlib import Path
import re

import duckdb
import polars as pl


class SQLQueryEngine:
    """DuckDB SQL query engine with Polars DataFrames and native Parquet/CSV file views."""

    def __init__(self):
        self._conn: Optional[duckdb.DuckDBPyConnection] = None
        self._temp_tables: dict[str, pl.DataFrame] = {}
        self._file_views: dict[str, str] = {}
        self._table_meta: dict[str, dict] = {}

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        if self._conn is None:
            self._conn = duckdb.connect()
        return self._conn

    def register_table(self, name: str, df: pl.DataFrame):
        """Register a Polars DataFrame as a DuckDB table."""
        # Initialize connection if not already done
        if self._conn is None:
            self._conn = duckdb.connect()

        # Handle empty dataframes (0 columns) - DuckDB requires at least one column
        if len(df.columns) == 0:
            # Create a dummy dataframe with a placeholder column
            df = pl.DataFrame({"_placeholder": [None]})

        # If it was previously a file view, remove it
        self._file_views.pop(name, None)
        self._conn.register(name, df)
        self._temp_tables[name] = df
        self._table_meta[name] = {
            "name": name,
            "rows": len(df),
            "columns": len(df.columns),
            "dtypes": {col: str(df[col].dtype) for col in df.columns},
        }

    def register_file_view(
        self,
        name: str,
        file_path: Union[str, list[str]],
        preview_df: Optional[pl.DataFrame] = None,
        total_rows: Optional[int] = None,
    ):
        """Register a Parquet or CSV file directly as a DuckDB VIEW for zero-memory, disk-speed querying."""
        if self._conn is None:
            self._conn = duckdb.connect()

        if isinstance(file_path, (list, tuple)):
            clean_paths = [str(Path(p).resolve()) for p in file_path]
            first_path = clean_paths[0] if clean_paths else ""
            escaped_items = ["'" + p.replace("'", "''") + "'" for p in clean_paths]
            escaped_list = "[" + ", ".join(escaped_items) + "]"

            if first_path.lower().endswith(('.csv', '.tsv', '.csv.gz')):
                sep = '\t' if first_path.lower().endswith('.tsv') else ','
                self._conn.execute(
                    f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_csv_auto({escaped_list}, delim=\'{sep}\', header=true, null_padding=true, ignore_errors=true, union_by_name=true);'
                )
            elif first_path.lower().endswith(('.json', '.jsonl', '.ndjson')):
                self._conn.execute(
                    f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_json_auto({escaped_list}, union_by_name=true);'
                )
            else:
                self._conn.execute(
                    f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_parquet({escaped_list}, union_by_name=true);'
                )
            self._file_views[name] = clean_paths
        else:
            clean_path = str(Path(file_path).resolve())
            escaped_path = clean_path.replace("'", "''")

            if clean_path.lower().endswith(('.csv', '.tsv', '.csv.gz')):
                sep = '\t' if clean_path.lower().endswith('.tsv') else ','
                self._conn.execute(
                    f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_csv_auto(\'{escaped_path}\', delim=\'{sep}\', header=true, null_padding=true, ignore_errors=true, union_by_name=true);'
                )
            elif clean_path.lower().endswith(('.json', '.jsonl', '.ndjson')):
                self._conn.execute(
                    f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_json_auto(\'{escaped_path}\', union_by_name=true);'
                )
            else:
                self._conn.execute(
                    f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_parquet(\'{escaped_path}\', union_by_name=true);'
                )
            self._file_views[name] = clean_path


        # If preview_df is provided, store for column normalization & schema checks
        if preview_df is not None:
            self._temp_tables[name] = preview_df
            self._table_meta[name] = {
                "name": name,
                "rows": total_rows if total_rows is not None else len(preview_df),
                "columns": len(preview_df.columns),
                "dtypes": {col: str(preview_df[col].dtype) for col in preview_df.columns},
            }
        else:
            # Query DuckDB schema directly
            try:
                desc = self._conn.execute(f'DESCRIBE "{name}"').fetchall()
                dtypes = {r[0]: r[1] for r in desc}
                cnt = total_rows
                if cnt is None:
                    cnt = self._conn.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
                self._table_meta[name] = {
                    "name": name,
                    "rows": cnt,
                    "columns": len(dtypes),
                    "dtypes": dtypes,
                }
            except Exception:
                pass

    def unregister_table(self, name: str):
        """Unregister a table or view."""
        if self._conn is not None:
            try:
                self._conn.execute(f'DROP VIEW IF EXISTS "{name}"')
            except Exception:
                pass
            try:
                self._conn.unregister(name)
            except Exception:
                pass
        self._temp_tables.pop(name, None)
        self._file_views.pop(name, None)
        self._table_meta.pop(name, None)

    def normalize_query(self, query: str) -> str:
        """Normalize query to support backticks, SQL Server brackets, and special column names."""
        if not query or not query.strip():
            return query

        clean = query.strip()

        # 1. Gather all known columns across all registered tables
        known_cols = []
        for df in self._temp_tables.values():
            known_cols.extend(list(df.columns))
        for m in self._table_meta.values():
            if 'dtypes' in m:
                known_cols.extend(list(m['dtypes'].keys()))

        known_cols = list(dict.fromkeys(known_cols))

        # 2. Normalize MySQL/BigQuery backticks: `Item.[L2]` -> "Item.[L2]"
        clean = re.sub(r'`([^`]+)`', lambda m: f'"{m.group(1)}"', clean)

        # 3. Convert bracket identifiers if matching known cols: [Item.[L2]] -> "Item.[L2]"
        for c in known_cols:
            bracketed = f"[{c}]"
            if bracketed in clean:
                clean = clean.replace(bracketed, f'"{c}"')

        # 4. Auto-quote unquoted known columns with special chars (. [ ] spaces - / : % # ( ))
        special_chars = ('.', '[', ']', ' ', '-', '/', ':', '%', '#', '(', ')', '$')
        special_cols = [c for c in set(known_cols) if any(ch in c for ch in special_chars)]
        special_cols.sort(key=len, reverse=True)
        for c in special_cols:
            quoted = f'"{c}"'
            if c in clean:
                parts = clean.split(quoted)
                new_parts = [part.replace(c, quoted) for part in parts]
                clean = quoted.join(new_parts)

        return clean

    def execute(self, query: str, max_rows: Optional[int] = None) -> pl.DataFrame:
        """Execute a SQL query and return results as Polars DataFrame.

        If max_rows is provided, uses streaming arrow reader to fetch only up to max_rows
        without loading the entire result into memory, preventing event loop blocking and connection loss.
        """
        if self._conn is None:
            self._conn = duckdb.connect()

        # Sync temp tables (only if not a file view)
        for name, df in self._temp_tables.items():
            if name not in self._file_views:
                try:
                    self._conn.register(name, df)
                except Exception:
                    pass

        # Sync file views (ensure DuckDB view exists)
        for name, file_path in self._file_views.items():
            try:
                self._conn.execute(f'SELECT 1 FROM "{name}" LIMIT 0')
            except Exception:
                try:
                    if isinstance(file_path, (list, tuple)):
                        clean_paths = [str(Path(p).resolve()) for p in file_path]
                        first_path = clean_paths[0] if clean_paths else ""
                        escaped_items = ["'" + p.replace("'", "''") + "'" for p in clean_paths]
                        escaped_list = "[" + ", ".join(escaped_items) + "]"
                        if first_path.lower().endswith(('.csv', '.tsv', '.csv.gz')):
                            sep = '\t' if first_path.lower().endswith('.tsv') else ','
                            self._conn.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_csv_auto({escaped_list}, delim=\'{sep}\', header=true, null_padding=true, ignore_errors=true, union_by_name=true);')
                        elif first_path.lower().endswith(('.json', '.jsonl', '.ndjson')):
                            self._conn.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_json_auto({escaped_list}, union_by_name=true);')
                        else:
                            self._conn.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_parquet({escaped_list}, union_by_name=true);')
                    else:
                        escaped_path = str(file_path).replace("'", "''")
                        if file_path.lower().endswith(('.csv', '.tsv', '.csv.gz')):
                            sep = '\t' if file_path.lower().endswith('.tsv') else ','
                            self._conn.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_csv_auto(\'{escaped_path}\', delim=\'{sep}\', header=true, null_padding=true, ignore_errors=true, union_by_name=true);')
                        elif file_path.lower().endswith(('.json', '.jsonl', '.ndjson')):
                            self._conn.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_json_auto(\'{escaped_path}\', union_by_name=true);')
                        else:
                            self._conn.execute(f'CREATE OR REPLACE VIEW "{name}" AS SELECT * FROM read_parquet(\'{escaped_path}\', union_by_name=true);')
                except Exception:
                    pass


        normalized_query = self.normalize_query(query)
        try:
            result = self._conn.execute(normalized_query)
        except Exception as ex:
            err_msg = str(ex)
            if "does not exist" in err_msg and "Table with name" in err_msg:
                tables = self.get_tables()
                tbl_list = ", ".join(f"'{t}'" for t in tables) if tables else "None"
                match = re.search(r'Table with name (\S+) does not exist', err_msg)
                missing = match.group(1) if match else "specified"
                raise RuntimeError(
                    f"Table '{missing}' does not exist in DuckDB. Available tables: [{tbl_list}]. "
                    f"Tip: You can query the active dataset using 'parquet_data' or check the tables bar above."
                ) from ex
            raise

        if max_rows is not None and max_rows > 0:
            try:
                reader = result.to_arrow_reader(batch_size=max_rows)
                batches = []
                count = 0
                while count < max_rows:
                    try:
                        batch = reader.read_next_batch()
                        batches.append(batch)
                        count += batch.num_rows
                    except StopIteration:
                        break
                if batches:
                    import pyarrow as pa
                    arrow_table = pa.Table.from_batches(batches)
                    if len(arrow_table) > max_rows:
                        arrow_table = arrow_table.slice(0, max_rows)
                    return pl.from_arrow(arrow_table)
                else:
                    return pl.DataFrame()
            except Exception:
                pass

        # DuckDB can return Arrow result directly
        arrow_table = result.to_arrow_table() if hasattr(result, 'to_arrow_table') else result.fetch_arrow_table()
        return pl.from_arrow(arrow_table)

    def get_tables(self) -> list[str]:
        """Get list of registered tables."""
        return list(dict.fromkeys(list(self._temp_tables.keys()) + list(self._file_views.keys())))

    def get_table_info(self, name: str) -> dict:
        """Get info about a registered table."""
        if name in self._table_meta:
            return self._table_meta[name]

        if name in self._temp_tables and name not in self._file_views:
            df = self._temp_tables[name]
            return {
                "name": name,
                "rows": len(df),
                "columns": len(df.columns),
                "dtypes": {col: str(df[col].dtype) for col in df.columns},
            }

        if name in self._file_views or name in self.get_tables():
            try:
                desc = self.connection.execute(f'DESCRIBE "{name}"').fetchall()
                dtypes = {r[0]: r[1] for r in desc}
                cnt = self.connection.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
                return {
                    "name": name,
                    "rows": cnt,
                    "columns": len(dtypes),
                    "dtypes": dtypes,
                }
            except Exception:
                pass

        if name in self._temp_tables:
            df = self._temp_tables[name]
            return {
                "name": name,
                "rows": len(df),
                "columns": len(df.columns),
                "dtypes": {col: str(df[col].dtype) for col in df.columns},
            }

        raise ValueError(f"Table '{name}' not found")

    def reset(self):
        """Reset the engine."""
        self._conn = None
        self._temp_tables = {}
        self._file_views = {}
        self._table_meta = {}
