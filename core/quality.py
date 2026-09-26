"""Automated Data Quality & Health Scorecard Engine powered by DuckDB & Polars."""

from dataclasses import dataclass, field
from typing import Optional, Any
import math

import polars as pl
from core.query import SQLQueryEngine


@dataclass
class QualityIssue:
    """Detailed record of a single data quality anomaly."""
    dimension: str  # Completeness, Uniqueness, Consistency, String Hygiene, Storage
    column: str
    severity: str   # HIGH, MEDIUM, LOW, INFO
    title: str
    description: str
    affected_count: int
    affected_pct: float
    drilldown_sql: str


@dataclass
class QualityReport:
    """Comprehensive data health audit report."""
    table_name: str
    total_rows: int
    total_columns: int
    overall_score: int  # 0 to 100
    grade: str          # A+, A, B, C, D, F
    completeness_score: int
    uniqueness_score: int
    consistency_score: int
    hygiene_score: int
    efficiency_score: int
    issues: list[QualityIssue] = field(default_factory=list)
    column_health: list[dict] = field(default_factory=list)
    audit_duration_ms: float = 0.0
    is_sampled: bool = False
    sample_rows: int = 0


class DataQualityAuditor:
    """High-performance data quality auditor with DuckDB pushdown execution."""

    def __init__(self, query_engine: SQLQueryEngine):
        self.engine = query_engine

    def audit_table(self, table_name: str, sample_limit: Optional[int] = None) -> QualityReport:
        """Execute comprehensive multi-dimensional data quality audit on a table."""
        import time
        t0 = time.perf_counter()

        info = self.engine.get_table_info(table_name)
        total_rows = info["rows"]
        columns_dict = info["dtypes"]
        col_names = list(columns_dict.keys())

        if total_rows == 0:
            return QualityReport(
                table_name=table_name,
                total_rows=0,
                total_columns=len(col_names),
                overall_score=100,
                grade="N/A",
                completeness_score=100,
                uniqueness_score=100,
                consistency_score=100,
                hygiene_score=100,
                efficiency_score=100,
                audit_duration_ms=0.0
            )

        # Smart Sampling for large datasets (>50k rows) to guarantee instant results without freezing
        is_sampled = False
        sample_rows = total_rows
        target_table = table_name
        temp_view_name = None

        if total_rows > 50000:
            is_sampled = True
            sample_rows = sample_limit or 50000
            temp_view_name = f"_audit_sample_{int(time.time()*1000)}"
            try:
                self.engine.connection.execute(
                    f'CREATE TEMPORARY VIEW "{temp_view_name}" AS SELECT * FROM "{table_name}" LIMIT {sample_rows};'
                )
                target_table = temp_view_name
            except Exception:
                is_sampled = False
                target_table = table_name
                temp_view_name = None

        scale_factor = (total_rows / sample_rows) if is_sampled else 1.0

        try:
            issues: list[QualityIssue] = []
            column_health = []

            # 1. COMPLETENESS & NULL AUDIT (Vectorized in DuckDB)
            null_counts = {}
            null_exprs = [f'COUNT(CASE WHEN "{c}" IS NULL THEN 1 END) AS "null_{i}"' for i, c in enumerate(col_names)]
            null_query = f'SELECT {", ".join(null_exprs)} FROM "{target_table}"'
            try:
                null_res = self.engine.execute(null_query)
                for i, c in enumerate(col_names):
                    s_nc = int(null_res[f"null_{i}"][0])
                    null_counts[c] = int(s_nc * scale_factor)
            except Exception:
                # Fallback per-column
                for c in col_names:
                    try:
                        q = f'SELECT COUNT(*) - COUNT("{c}") FROM "{target_table}"'
                        s_nc = int(self.engine.execute(q)[0, 0])
                        null_counts[c] = int(s_nc * scale_factor)
                    except Exception:
                        null_counts[c] = 0

            total_cells = total_rows * len(col_names)
            total_nulls = sum(null_counts.values())
            completeness_pct = max(0.0, 100.0 - (total_nulls / max(total_cells, 1) * 100.0))

            for c, nc in null_counts.items():
                pct = round((nc / total_rows) * 100.0, 2)
                if pct > 0:
                    sev = "HIGH" if pct > 30 else ("MEDIUM" if pct > 10 else "LOW")
                    issues.append(QualityIssue(
                        dimension="Completeness",
                        column=c,
                        severity=sev,
                        title=f"Missing Values: {nc:,} nulls ({pct}%)",
                        description=f"Column '{c}' contains {nc:,} missing or null values.",
                        affected_count=nc,
                        affected_pct=pct,
                        drilldown_sql=f'SELECT * FROM "{table_name}" WHERE "{c}" IS NULL LIMIT 100;'
                    ))

            # 2. UNIQUENESS & DUPLICATE ROW AUDIT
            duplicate_rows = 0
            try:
                dup_cols = ", ".join([f'"{c}"' for c in col_names[:10]])
                dup_q = f'SELECT (SELECT COUNT(*) FROM "{target_table}") - (SELECT COUNT(*) FROM (SELECT DISTINCT {dup_cols} FROM "{target_table}")) AS dupes'
                dup_res = self.engine.execute(dup_q)
                s_dupes = max(0, int(dup_res[0, 0]))
                duplicate_rows = int(s_dupes * scale_factor)
            except Exception:
                duplicate_rows = 0

            dup_pct = round((duplicate_rows / total_rows) * 100.0, 2)
            uniqueness_pct = max(0.0, 100.0 - dup_pct)
            if duplicate_rows > 0:
                sev = "HIGH" if dup_pct > 10 else "MEDIUM"
                first_cols = ", ".join([f'"{c}"' for c in col_names[:3]])
                issues.append(QualityIssue(
                    dimension="Uniqueness",
                    column="(Entire Row)",
                    severity=sev,
                    title=f"Duplicate Records: {duplicate_rows:,} ({dup_pct}%)",
                    description=f"Detected {duplicate_rows:,} non-unique rows matching on core keys.",
                    affected_count=duplicate_rows,
                    affected_pct=dup_pct,
                    drilldown_sql=f'SELECT {first_cols}, COUNT(*) AS cnt FROM "{table_name}" GROUP BY {first_cols} HAVING COUNT(*) > 1 ORDER BY cnt DESC LIMIT 100;'
                ))

            # 3. STRING HYGIENE AUDIT (Whitespace, Empty Strings)
            string_cols = [c for c, dt in columns_dict.items() if any(t in dt.lower() for t in ('str', 'char', 'varchar', 'utf8', 'text'))]
            hygiene_issues_count = 0
            for c in string_cols[:15]:
                try:
                    q = f'''
                        SELECT
                            COUNT(CASE WHEN "{c}" != TRIM("{c}") THEN 1 END) AS whitespace_count,
                            COUNT(CASE WHEN "{c}" = '' THEN 1 END) AS empty_count
                        FROM "{target_table}"
                        WHERE "{c}" IS NOT NULL
                    '''
                    res = self.engine.execute(q)
                    s_ws = int(res["whitespace_count"][0])
                    s_em = int(res["empty_count"][0])
                    ws_cnt = int(s_ws * scale_factor)
                    empty_cnt = int(s_em * scale_factor)
                    hygiene_issues_count += ws_cnt + empty_cnt

                    if ws_cnt > 0:
                        ws_pct = round((ws_cnt / total_rows) * 100.0, 2)
                        issues.append(QualityIssue(
                            dimension="String Hygiene",
                            column=c,
                            severity="LOW",
                            title=f"Whitespace Padding in '{c}'",
                            description=f"{ws_cnt:,} values ({ws_pct}%) have untrimmed leading or trailing whitespace.",
                            affected_count=ws_cnt,
                            affected_pct=ws_pct,
                            drilldown_sql=f'SELECT "{c}", LENGTH("{c}") AS raw_len, LENGTH(TRIM("{c}")) AS trimmed_len FROM "{table_name}" WHERE "{c}" != TRIM("{c}") LIMIT 100;'
                        ))
                    if empty_cnt > 0:
                        em_pct = round((empty_cnt / total_rows) * 100.0, 2)
                        issues.append(QualityIssue(
                            dimension="String Hygiene",
                            column=c,
                            severity="LOW",
                            title=f"Empty Strings (\"\") in '{c}'",
                            description=f"{empty_cnt:,} values ({em_pct}%) are empty strings instead of standardized NULLs.",
                            affected_count=empty_cnt,
                            affected_pct=em_pct,
                            drilldown_sql=f'SELECT * FROM "{table_name}" WHERE "{c}" = \'\' LIMIT 100;'
                        ))
                except Exception:
                    pass

            hygiene_pct = max(0.0, 100.0 - min(100.0, (hygiene_issues_count / max(total_rows, 1)) * 50.0))

            # 4. STORAGE EFFICIENCY & ZERO VARIANCE (Constant Columns)
            constant_cols_count = 0
            distinct_counts = {}
            for c in col_names:
                try:
                    q = f'SELECT COUNT(DISTINCT "{c}") FROM "{target_table}"'
                    s_dc = int(self.engine.execute(q)[0, 0])
                    distinct_counts[c] = min(total_rows, int(s_dc * scale_factor)) if is_sampled and s_dc > 1 else s_dc
                    if s_dc <= 1:
                        constant_cols_count += 1
                        issues.append(QualityIssue(
                            dimension="Storage & Schema",
                            column=c,
                            severity="MEDIUM" if s_dc == 1 else "HIGH",
                            title=f"Constant / Zero-Variance Column: '{c}'",
                            description=f"Column has only {s_dc} unique value across all rows (wastes memory & bandwidth).",
                            affected_count=total_rows,
                            affected_pct=100.0,
                            drilldown_sql=f'SELECT DISTINCT "{c}" FROM "{table_name}";'
                        ))
                except Exception:
                    distinct_counts[c] = total_rows

            efficiency_pct = max(0.0, 100.0 - (constant_cols_count / max(len(col_names), 1) * 100.0))

            # 5. CONSISTENCY & NUMERIC OUTLIERS (IQR Method)
            numeric_cols = [c for c, dt in columns_dict.items() if any(t in dt.lower() for t in ('int', 'float', 'double', 'decimal', 'numeric', 'real'))]
            outlier_issues_count = 0
            for c in numeric_cols[:10]:
                try:
                    stat_q = f'''
                        SELECT
                            PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY "{c}") AS q1,
                            PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY "{c}") AS q3
                        FROM "{target_table}"
                        WHERE "{c}" IS NOT NULL
                    '''
                    stat_res = self.engine.execute(stat_q)
                    q1 = float(stat_res["q1"][0]) if stat_res["q1"][0] is not None else None
                    q3 = float(stat_res["q3"][0]) if stat_res["q3"][0] is not None else None
                    if q1 is not None and q3 is not None and not (math.isnan(q1) or math.isnan(q3)):
                        iqr = q3 - q1
                        if iqr > 0:
                            lower_bound = q1 - 1.5 * iqr
                            upper_bound = q3 + 1.5 * iqr
                            outlier_q = f'''
                                SELECT COUNT(*)
                                FROM "{target_table}"
                                WHERE "{c}" < {lower_bound} OR "{c}" > {upper_bound}
                            '''
                            outlier_res = self.engine.execute(outlier_q)
                            s_outliers = int(outlier_res[0, 0])
                            outliers = int(s_outliers * scale_factor)
                            if outliers > 0:
                                outlier_issues_count += outliers
                                out_pct = round((outliers / total_rows) * 100.0, 2)
                                if out_pct > 1.0:
                                    issues.append(QualityIssue(
                                        dimension="Consistency",
                                        column=c,
                                        severity="LOW" if out_pct < 5.0 else "MEDIUM",
                                        title=f"Statistical Outliers in '{c}': {outliers:,} ({out_pct}%)",
                                        description=f"Values outside IQR bounds [{lower_bound:.2f}, {upper_bound:.2f}].",
                                        affected_count=outliers,
                                        affected_pct=out_pct,
                                        drilldown_sql=f'SELECT * FROM "{table_name}" WHERE "{c}" < {lower_bound} OR "{c}" > {upper_bound} ORDER BY "{c}" DESC LIMIT 100;'
                                    ))
                except Exception:
                    pass

            consistency_pct = max(0.0, 100.0 - min(100.0, (outlier_issues_count / max(total_rows, 1)) * 30.0))

            # Overall Weighted Score (0 to 100)
            overall_score = int(round(
                (completeness_pct * 0.35) +
                (uniqueness_pct * 0.25) +
                (consistency_pct * 0.15) +
                (hygiene_pct * 0.15) +
                (efficiency_pct * 0.10)
            ))
            overall_score = max(0, min(100, overall_score))

            # Letter Grade
            if overall_score >= 95:
                grade = "A+"
            elif overall_score >= 90:
                grade = "A"
            elif overall_score >= 80:
                grade = "B"
            elif overall_score >= 70:
                grade = "C"
            elif overall_score >= 60:
                grade = "D"
            else:
                grade = "F"

            # Build column-by-column breakdown
            for c in col_names:
                nc = null_counts.get(c, 0)
                dc = distinct_counts.get(c, total_rows)
                null_pct = round((nc / total_rows) * 100.0, 1)
                dist_pct = round((dc / total_rows) * 100.0, 1)
                col_health = 100 - int(null_pct * 0.7) - (30 if dc <= 1 else 0)
                col_health = max(0, min(100, col_health))
                column_health.append({
                    "column": c,
                    "dtype": columns_dict[c],
                    "null_count": nc,
                    "null_pct": f"{null_pct}%",
                    "unique_count": dc,
                    "unique_pct": f"{dist_pct}%",
                    "health_score": col_health,
                    "status": "PASS" if col_health >= 90 else ("WARN" if col_health >= 60 else "FAIL")
                })

            duration = (time.perf_counter() - t0) * 1000

            # Sort issues by severity (HIGH, MEDIUM, LOW)
            sev_order = {"HIGH": 0, "MEDIUM": 1, "LOW": 2, "INFO": 3}
            issues.sort(key=lambda x: (sev_order.get(x.severity, 4), -x.affected_pct))

            return QualityReport(
                table_name=table_name,
                total_rows=total_rows,
                total_columns=len(col_names),
                overall_score=overall_score,
                grade=grade,
                completeness_score=int(round(completeness_pct)),
                uniqueness_score=int(round(uniqueness_pct)),
                consistency_score=int(round(consistency_pct)),
                hygiene_score=int(round(hygiene_pct)),
                efficiency_score=int(round(efficiency_pct)),
                issues=issues,
                column_health=column_health,
                audit_duration_ms=round(duration, 1),
                is_sampled=is_sampled,
                sample_rows=sample_rows
            )
        finally:
            if temp_view_name:
                try:
                    self.engine.connection.execute(f'DROP VIEW IF EXISTS "{temp_view_name}";')
                except Exception:
                    pass
