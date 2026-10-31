"""No-Code Visual Data Wrangling & Transformation Pipeline Engine.

Supports interactive transformation steps, Polars expression formula calculations,
and multi-target pipeline code generation (Python Polars, SQL CTEs, and dbt models).
"""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple, Union
import json
import re

import polars as pl


class TransformAction(str, Enum):
    RENAME = "rename"
    CAST = "cast"
    DROP = "drop"
    FILL_NULL = "fill_null"
    TRIM_STRINGS = "trim_strings"
    REPLACE_VALUE = "replace_value"
    FILTER = "filter"
    CALCULATED_COL = "calculated_col"


@dataclass
class TransformStep:
    """A single transformation operation in a wrangling recipe."""
    id: str
    action: TransformAction
    params: Dict[str, Any]
    enabled: bool = True
    description: str = ""

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "action": self.action.value,
            "params": self.params,
            "enabled": self.enabled,
            "description": self.description,
        }

    @classmethod
    def from_dict(cls, data: dict) -> "TransformStep":
        return cls(
            id=data["id"],
            action=TransformAction(data["action"]),
            params=data.get("params", {}),
            enabled=data.get("enabled", True),
            description=data.get("description", ""),
        )


class WranglerEngine:
    """Applies sequential transformation steps to Polars DataFrames and generates code."""

    @staticmethod
    def get_supported_dtypes() -> List[str]:
        return [
            "String",
            "Int64",
            "Int32",
            "Float64",
            "Float32",
            "Boolean",
            "Date",
            "Datetime",
        ]

    @staticmethod
    def _parse_dtype(dtype_str: str) -> pl.DataType:
        dtype_map = {
            "string": pl.String,
            "str": pl.String,
            "int64": pl.Int64,
            "int": pl.Int64,
            "int32": pl.Int32,
            "float64": pl.Float64,
            "float": pl.Float64,
            "float32": pl.Float32,
            "boolean": pl.Boolean,
            "bool": pl.Boolean,
            "date": pl.Date,
            "datetime": pl.Datetime,
        }
        return dtype_map.get(dtype_str.lower(), pl.String)

    def apply_step(self, df: pl.DataFrame, step: TransformStep) -> pl.DataFrame:
        """Apply a single transformation step to a Polars DataFrame."""
        if not step.enabled:
            return df

        action = step.action
        params = step.params

        if action == TransformAction.RENAME:
            old_name = params.get("old_col")
            new_name = params.get("new_col")
            if old_name and new_name and old_name in df.columns:
                return df.rename({old_name: new_name})

        elif action == TransformAction.CAST:
            col = params.get("col")
            target_dtype_str = params.get("dtype", "String")
            if col and col in df.columns:
                target_dtype = self._parse_dtype(target_dtype_str)
                try:
                    return df.with_columns(pl.col(col).cast(target_dtype, strict=False))
                except Exception:
                    # Fallback for string-to-date or loose conversion
                    return df.with_columns(pl.col(col).cast(pl.String).cast(target_dtype, strict=False))

        elif action == TransformAction.DROP:
            cols_to_drop = params.get("cols", [])
            valid_cols = [c for c in cols_to_drop if c in df.columns]
            if valid_cols:
                return df.drop(valid_cols)

        elif action == TransformAction.FILL_NULL:
            col = params.get("col")
            strategy = params.get("strategy", "constant")
            fill_val = params.get("value", "")
            if col and col in df.columns:
                if strategy == "forward":
                    return df.with_columns(pl.col(col).forward_fill())
                elif strategy == "backward":
                    return df.with_columns(pl.col(col).backward_fill())
                elif strategy == "mean" and df[col].dtype.is_numeric():
                    mean_val = df[col].mean()
                    return df.with_columns(pl.col(col).fill_null(mean_val))
                elif strategy == "zero":
                    return df.with_columns(pl.col(col).fill_null(0))
                else:
                    # Constant value
                    typed_val = fill_val
                    if df[col].dtype.is_numeric():
                        try:
                            typed_val = float(fill_val) if "." in str(fill_val) else int(fill_val)
                        except (ValueError, TypeError):
                            typed_val = 0
                    elif df[col].dtype == pl.Boolean:
                        typed_val = str(fill_val).lower() in ("true", "1", "yes")
                    return df.with_columns(pl.col(col).fill_null(typed_val))

        elif action == TransformAction.TRIM_STRINGS:
            cols = params.get("cols", [])
            mode = params.get("mode", "both")
            valid_cols = [c for c in cols if c in df.columns and df[c].dtype == pl.String]
            if not valid_cols:
                # If no cols specified, apply to all string columns
                valid_cols = [c for c in df.columns if df[c].dtype == pl.String]
            
            exprs = []
            for c in valid_cols:
                if mode == "left":
                    exprs.append(pl.col(c).str.strip_chars_start().alias(c))
                elif mode == "right":
                    exprs.append(pl.col(c).str.strip_chars_end().alias(c))
                else:
                    exprs.append(pl.col(c).str.strip_chars().alias(c))
            if exprs:
                return df.with_columns(exprs)

        elif action == TransformAction.REPLACE_VALUE:
            col = params.get("col")
            find_val = params.get("find_value")
            replace_val = params.get("replace_value", "")
            if col and col in df.columns:
                if df[col].dtype == pl.String:
                    return df.with_columns(
                        pl.col(col).str.replace_all(re.escape(str(find_val)), str(replace_val)).alias(col)
                    )
                else:
                    return df.with_columns(
                        pl.when(pl.col(col) == find_val).then(replace_val).otherwise(pl.col(col)).alias(col)
                    )

        elif action == TransformAction.FILTER:
            col = params.get("col")
            op = params.get("op", "==")
            val = params.get("value")
            if col and col in df.columns:
                if op == "is_null":
                    return df.filter(pl.col(col).is_null())
                elif op == "is_not_null":
                    return df.filter(pl.col(col).is_not_null())
                elif op == "contains" and df[col].dtype == pl.String:
                    return df.filter(pl.col(col).str.contains(str(val)))
                else:
                    if df[col].dtype.is_numeric():
                        try:
                            val = float(val) if "." in str(val) else int(val)
                        except (ValueError, TypeError):
                            pass
                    if op == "==":
                        return df.filter(pl.col(col) == val)
                    elif op == "!=":
                        return df.filter(pl.col(col) != val)
                    elif op == ">":
                        return df.filter(pl.col(col) > val)
                    elif op == ">=":
                        return df.filter(pl.col(col) >= val)
                    elif op == "<":
                        return df.filter(pl.col(col) < val)
                    elif op == "<=":
                        return df.filter(pl.col(col) <= val)

        elif action == TransformAction.CALCULATED_COL:
            new_col = params.get("new_col")
            expr_str = params.get("expr", "").strip()
            if new_col and expr_str:
                # Safely evaluate a Polars expression
                safe_globals = {
                    "pl": pl,
                    "col": pl.col,
                    "lit": pl.lit,
                    "when": pl.when,
                }
                parsed_expr = eval(expr_str, {"__builtins__": {}}, safe_globals)
                if isinstance(parsed_expr, pl.Expr):
                    return df.with_columns(parsed_expr.alias(new_col))

        return df

    def apply_pipeline(
        self, df: pl.DataFrame, steps: List[TransformStep]
    ) -> Tuple[pl.DataFrame, Optional[str]]:
        """Apply a sequence of steps. Returns (result_df, error_message)."""
        current_df = df
        for idx, step in enumerate(steps):
            try:
                current_df = self.apply_step(current_df, step)
            except Exception as e:
                return current_df, f"Error at step {idx + 1} ({step.action.value}): {str(e)}"
        return current_df, None

    def generate_polars_code(self, table_name: str, steps: List[TransformStep]) -> str:
        """Generate ready-to-run Python Polars script from transformation recipe."""
        lines = [
            "# ==============================================================================",
            "# Polars Data Transformation Pipeline",
            f"# Source Table: {table_name}",
            "# Generated by Parquet Explorer Fast - Visual Wrangling Studio",
            "# ==============================================================================",
            "import polars as pl",
            "",
            f"# Load source dataset: '{table_name}'",
            f"df = pl.read_parquet('{table_name}.parquet')  # Or your input source",
            "",
            "# Transformation Pipeline Steps",
        ]

        active_steps = [s for s in steps if s.enabled]
        if not active_steps:
            lines.append("# (No active transformation steps)")
            lines.append("result_df = df")
            return "\n".join(lines)

        for i, step in enumerate(active_steps, 1):
            action = step.action
            params = step.params
            lines.append(f"# Step {i}: {step.description or action.value}")

            if action == TransformAction.RENAME:
                lines.append(f"df = df.rename({{{json.dumps(params.get('old_col'))}: {json.dumps(params.get('new_col'))}}})")
            elif action == TransformAction.CAST:
                lines.append(f"df = df.with_columns(pl.col({json.dumps(params.get('col'))}).cast(pl.{params.get('dtype', 'String')}, strict=False))")
            elif action == TransformAction.DROP:
                lines.append(f"df = df.drop({json.dumps(params.get('cols', []))})")
            elif action == TransformAction.FILL_NULL:
                col = params.get('col')
                strat = params.get('strategy', 'constant')
                if strat == "forward":
                    lines.append(f"df = df.with_columns(pl.col({json.dumps(col)}).forward_fill())")
                elif strat == "backward":
                    lines.append(f"df = df.with_columns(pl.col({json.dumps(col)}).backward_fill())")
                elif strat == "mean":
                    lines.append(f"df = df.with_columns(pl.col({json.dumps(col)}).fill_null(pl.col({json.dumps(col)}).mean()))")
                elif strat == "zero":
                    lines.append(f"df = df.with_columns(pl.col({json.dumps(col)}).fill_null(0))")
                else:
                    lines.append(f"df = df.with_columns(pl.col({json.dumps(col)}).fill_null({json.dumps(params.get('value'))}))")
            elif action == TransformAction.TRIM_STRINGS:
                cols = params.get('cols', [])
                mode = params.get('mode', 'both')
                strip_fn = "strip_chars" if mode == "both" else ("strip_chars_start" if mode == "left" else "strip_chars_end")
                if cols:
                    lines.append(f"df = df.with_columns([pl.col(c).str.{strip_fn}() for c in {json.dumps(cols)}])")
                else:
                    lines.append(f"df = df.with_columns([pl.col(pl.String).str.{strip_fn}()])")
            elif action == TransformAction.REPLACE_VALUE:
                col = params.get('col')
                lines.append(f"df = df.with_columns(pl.col({json.dumps(col)}).str.replace_all({json.dumps(str(params.get('find_value')))}, {json.dumps(str(params.get('replace_value')))}))")
            elif action == TransformAction.FILTER:
                col = params.get('col')
                op = params.get('op', '==')
                val = params.get('value')
                if op == "is_null":
                    lines.append(f"df = df.filter(pl.col({json.dumps(col)}).is_null())")
                elif op == "is_not_null":
                    lines.append(f"df = df.filter(pl.col({json.dumps(col)}).is_not_null())")
                elif op == "contains":
                    lines.append(f"df = df.filter(pl.col({json.dumps(col)}).str.contains({json.dumps(str(val))}))")
                else:
                    lines.append(f"df = df.filter(pl.col({json.dumps(col)}) {op} {repr(val)})")
            elif action == TransformAction.CALCULATED_COL:
                lines.append(f"df = df.with_columns(({params.get('expr')}).alias({json.dumps(params.get('new_col'))}))")
            lines.append("")

        lines.extend([
            "result_df = df",
            "print(f'Transformed dataset: {result_df.shape[0]:,} rows, {result_df.shape[1]} columns')",
            "print(result_df.head(10))",
        ])
        return "\n".join(lines)

    def generate_sql_code(self, table_name: str, steps: List[TransformStep]) -> str:
        """Generate ANSI SQL CTE queries representing the transformation pipeline."""
        active_steps = [s for s in steps if s.enabled]
        if not active_steps:
            return f'SELECT * FROM "{table_name}";'

        cte_blocks = []
        prev_table = f'"{table_name}"'

        for i, step in enumerate(active_steps, 1):
            action = step.action
            params = step.params
            step_name = f"step_{i}"

            if action == TransformAction.RENAME:
                old_c = params.get("old_col")
                new_c = params.get("new_col")
                sql = f"SELECT * EXCLUDE (\"{old_c}\"), \"{old_c}\" AS \"{new_c}\" FROM {prev_table}"
            elif action == TransformAction.CAST:
                c = params.get("col")
                t = params.get("dtype", "VARCHAR").upper()
                if t == "STRING":
                    t = "VARCHAR"
                sql = f"SELECT * EXCLUDE (\"{c}\"), CAST(\"{c}\" AS {t}) AS \"{c}\" FROM {prev_table}"
            elif action == TransformAction.DROP:
                cols = ", ".join(f'"{c}"' for c in params.get("cols", []))
                sql = f"SELECT * EXCLUDE ({cols}) FROM {prev_table}"
            elif action == TransformAction.FILL_NULL:
                c = params.get("col")
                v = params.get("value")
                sql = f"SELECT * EXCLUDE (\"{c}\"), COALESCE(\"{c}\", '{v}') AS \"{c}\" FROM {prev_table}"
            elif action == TransformAction.TRIM_STRINGS:
                cols = params.get("cols", [])
                if cols:
                    trims = ", ".join(f'TRIM("{c}") AS "{c}"' for c in cols)
                    quoted_cols = ", ".join(f'"{c}"' for c in cols)
                    sql = f"SELECT * EXCLUDE ({quoted_cols}), {trims} FROM {prev_table}"
                else:
                    sql = f"SELECT * FROM {prev_table}"
            elif action == TransformAction.FILTER:
                c = params.get("col")
                op = params.get("op", "=")
                v = params.get("value")
                if op == "==":
                    op = "="
                if op == "is_null":
                    sql = f"SELECT * FROM {prev_table} WHERE \"{c}\" IS NULL"
                elif op == "is_not_null":
                    sql = f"SELECT * FROM {prev_table} WHERE \"{c}\" IS NOT NULL"
                elif op == "contains":
                    sql = f"SELECT * FROM {prev_table} WHERE \"{c}\" LIKE '%{v}%'"
                else:
                    sql = f"SELECT * FROM {prev_table} WHERE \"{c}\" {op} '{v}'"
            elif action == TransformAction.CALCULATED_COL:
                new_c = params.get("new_col")
                expr = params.get("expr", "NULL")
                sql = f"SELECT *, {expr} AS \"{new_c}\" FROM {prev_table}"
            else:
                sql = f"SELECT * FROM {prev_table}"

            cte_blocks.append(f"{step_name} AS (\n    {sql}\n)")
            prev_table = step_name

        return "WITH " + ",\n".join(cte_blocks) + f"\nSELECT * FROM {prev_table};"

    def generate_dbt_model(self, table_name: str, steps: List[TransformStep]) -> str:
        """Generate dbt model SQL with {{ ref(...) }} syntax."""
        sql = self.generate_sql_code(table_name, steps)
        # Replace the first source table reference with {{ ref('table_name') }}
        return sql.replace(f'"{table_name}"', f"{{{{ ref('{table_name}') }}}}")
