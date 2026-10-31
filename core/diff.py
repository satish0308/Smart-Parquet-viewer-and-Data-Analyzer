"""Dataset Comparison & Snapshot Diffing Engine.

Compares two datasets or snapshot versions, computing schema drift, row deltas,
key-based record mutations (added, deleted, modified), and generating drilldown SQL queries.
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple, Set
import polars as pl
from core.query import SQLQueryEngine


@dataclass
class ColumnDiff:
    """Comparison of a single column between two datasets."""
    column: str
    status: str  # 'MATCH', 'TYPE_MISMATCH', 'ONLY_IN_A', 'ONLY_IN_B'
    dtype_a: Optional[str] = None
    dtype_b: Optional[str] = None


@dataclass
class RowChangeDetail:
    """Details of a single modified row."""
    key_value: Any
    column: str
    val_a: Any
    val_b: Any


@dataclass
class DiffReport:
    """Comprehensive diff result between Table A and Table B."""
    table_a: str
    table_b: str
    rows_a: int
    rows_b: int
    row_delta: int
    row_delta_pct: float
    cols_a: int
    cols_b: int
    key_column: Optional[str]
    column_diffs: List[ColumnDiff] = field(default_factory=list)
    common_columns: List[str] = field(default_factory=list)
    added_keys_count: int = 0
    deleted_keys_count: int = 0
    modified_rows_count: int = 0
    identical_rows_count: int = 0
    sample_changes: List[RowChangeDetail] = field(default_factory=list)
    drilldown_sql_added: str = ""
    drilldown_sql_deleted: str = ""
    drilldown_sql_modified: str = ""


class DatasetDiffer:
    """High-performance dataset comparison using DuckDB and Polars."""

    def __init__(self, query_engine: SQLQueryEngine):
        self.engine = query_engine

    def diff_tables(
        self,
        table_a: str,
        table_b: str,
        key_column: Optional[str] = None,
        max_samples: int = 100,
    ) -> DiffReport:
        """Run full schema and value-level diff between two registered tables."""
        conn = self.engine.connection

        # 1. Row counts
        res_a = conn.execute(f'SELECT COUNT(*) FROM "{table_a}"').fetchone()[0]
        res_b = conn.execute(f'SELECT COUNT(*) FROM "{table_b}"').fetchone()[0]
        rows_a = int(res_a)
        rows_b = int(res_b)
        row_delta = rows_b - rows_a
        row_delta_pct = round((row_delta / rows_a * 100) if rows_a > 0 else 0.0, 2)

        # 2. Schema comparison
        schema_a_df = conn.execute(f'DESCRIBE SELECT * FROM "{table_a}" LIMIT 0').pl()
        schema_b_df = conn.execute(f'DESCRIBE SELECT * FROM "{table_b}" LIMIT 0').pl()

        cols_a_map = {row["column_name"]: row["column_type"] for row in schema_a_df.iter_rows(named=True)}
        cols_b_map = {row["column_name"]: row["column_type"] for row in schema_b_df.iter_rows(named=True)}

        all_col_names = sorted(list(set(cols_a_map.keys()) | set(cols_b_map.keys())))
        column_diffs: List[ColumnDiff] = []
        common_cols: List[str] = []

        for col in all_col_names:
            in_a = col in cols_a_map
            in_b = col in cols_b_map
            dt_a = cols_a_map.get(col)
            dt_b = cols_b_map.get(col)

            if in_a and in_b:
                common_cols.append(col)
                if dt_a == dt_b:
                    column_diffs.append(ColumnDiff(col, "MATCH", dt_a, dt_b))
                else:
                    column_diffs.append(ColumnDiff(col, "TYPE_MISMATCH", dt_a, dt_b))
            elif in_a and not in_b:
                column_diffs.append(ColumnDiff(col, "ONLY_IN_A", dt_a, None))
            else:
                column_diffs.append(ColumnDiff(col, "ONLY_IN_B", None, dt_b))

        # Check key column
        if not key_column or key_column not in common_cols:
            # Auto-detect potential key column
            candidates = [c for c in common_cols if any(k in c.lower() for k in ("id", "key", "code", "sku"))]
            key_column = candidates[0] if candidates else (common_cols[0] if common_cols else None)

        report = DiffReport(
            table_a=table_a,
            table_b=table_b,
            rows_a=rows_a,
            rows_b=rows_b,
            row_delta=row_delta,
            row_delta_pct=row_delta_pct,
            cols_a=len(cols_a_map),
            cols_b=len(cols_b_map),
            key_column=key_column,
            column_diffs=column_diffs,
            common_columns=common_cols,
        )

        if not key_column or not common_cols:
            return report

        # 3. Value & Key Level Comparison using DuckDB
        drill_added = f'SELECT b.* FROM "{table_b}" b LEFT JOIN "{table_a}" a ON b."{key_column}" = a."{key_column}" WHERE a."{key_column}" IS NULL'
        drill_deleted = f'SELECT a.* FROM "{table_a}" a LEFT JOIN "{table_b}" b ON a."{key_column}" = b."{key_column}" WHERE b."{key_column}" IS NULL'

        added_cnt = conn.execute(f"SELECT COUNT(*) FROM ({drill_added}) t").fetchone()[0]
        deleted_cnt = conn.execute(f"SELECT COUNT(*) FROM ({drill_deleted}) t").fetchone()[0]

        report.added_keys_count = int(added_cnt)
        report.deleted_keys_count = int(deleted_cnt)
        report.drilldown_sql_added = drill_added + " LIMIT 50;"
        report.drilldown_sql_deleted = drill_deleted + " LIMIT 50;"

        # Check modifications on common non-key columns
        compare_cols = [c for c in common_cols if c != key_column]
        if compare_cols:
            mismatch_clauses = [
                f'(a."{c}" IS DISTINCT FROM b."{c}")'
                for c in compare_cols
            ]
            mismatch_filter = " OR ".join(mismatch_clauses)
            drill_modified = f"""SELECT a."{key_column}", 
{', '.join(f'a."{c}" AS "a_{c}", b."{c}" AS "b_{c}"' for c in compare_cols[:5])}
FROM "{table_a}" a
JOIN "{table_b}" b ON a."{key_column}" = b."{key_column}"
WHERE {mismatch_filter}"""

            mod_cnt = conn.execute(
                f'SELECT COUNT(*) FROM "{table_a}" a JOIN "{table_b}" b ON a."{key_column}" = b."{key_column}" WHERE {mismatch_filter}'
            ).fetchone()[0]
            report.modified_rows_count = int(mod_cnt)
            report.drilldown_sql_modified = drill_modified + " LIMIT 50;"

            # Extract sample changes
            sample_df = conn.execute(drill_modified + f" LIMIT {max_samples}").pl()
            sample_changes: List[RowChangeDetail] = []
            for row in sample_df.iter_rows(named=True):
                k_val = row[key_column]
                for c in compare_cols[:5]:
                    va = row.get(f"a_{c}")
                    vb = row.get(f"b_{c}")
                    if va != vb:
                        sample_changes.append(RowChangeDetail(
                            key_value=k_val,
                            column=c,
                            val_a=va,
                            val_b=vb,
                        ))
            report.sample_changes = sample_changes[:max_samples]

            # Common keys matched with identical values
            total_joined = conn.execute(
                f'SELECT COUNT(*) FROM "{table_a}" a JOIN "{table_b}" b ON a."{key_column}" = b."{key_column}"'
            ).fetchone()[0]
            report.identical_rows_count = int(total_joined) - report.modified_rows_count

        return report
