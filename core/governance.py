"""PII (Personally Identifiable Information) Detection & Privacy Masking Engine.

Scans datasets for sensitive data (Emails, Phone numbers, SSNs, Credit Cards, IP addresses),
evaluates privacy risk, and executes high-speed vectorized masking and SHA-256 tokenization.
"""

from dataclasses import dataclass, field
from enum import Enum
import hashlib
import re
from typing import Any, Dict, List, Optional, Tuple

import polars as pl
from core.query import SQLQueryEngine


class PIIType(str, Enum):
    EMAIL = "Email"
    PHONE = "Phone"
    SSN = "SSN"
    CREDIT_CARD = "Credit Card"
    IPV4 = "IPv4 Address"
    NONE = "None"


class MaskMethod(str, Enum):
    REDACT_ASTERISK = "Asterisk Mask (***)"
    HASH_SHA256 = "SHA-256 Hash Token"
    PARTIAL_LAST_4 = "Partial Mask (Keep Last 4)"
    NULLIFY = "Nullify (Set to NULL)"


@dataclass
class PIIDetectionResult:
    """Detection findings for a single column."""
    column: str
    detected_type: PIIType
    match_count: int
    match_pct: float
    confidence: str  # HIGH, MEDIUM, LOW
    sample_values: List[str] = field(default_factory=list)
    suggested_mask: MaskMethod = MaskMethod.REDACT_ASTERISK


@dataclass
class PIIAuditReport:
    """Table-level PII audit findings."""
    table_name: str
    total_rows: int
    scanned_columns: int
    pii_columns_count: int
    risk_level: str  # CRITICAL, HIGH, MEDIUM, LOW, CLEAN
    findings: List[PIIDetectionResult] = field(default_factory=list)


# Compiled high-speed regex patterns
EMAIL_REGEX = re.compile(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$")
PHONE_REGEX = re.compile(r"^(\+?\d{1,3}[-.\s]?)?\(?\d{3}\)?[-.\s]?\d{3}[-.\s]?\d{4}$")
SSN_REGEX = re.compile(r"^\d{3}-\d{2}-\d{4}$|^\d{9}$")
IPV4_REGEX = re.compile(r"^((25[0-5]|(2[0-4]|1\d|[1-9]|)\d)\.?\b){4}$")
CC_CANDIDATE_REGEX = re.compile(r"^\d{4}[-\s]?\d{4}[-\s]?\d{4}[-\s]?\d{4}$|^\d{15,16}$")


def _is_luhn_valid(card_str: str) -> bool:
    """Validate credit card number using Luhn algorithm."""
    digits = re.sub(r"\D", "", card_str)
    if len(digits) < 13 or len(digits) > 19:
        return False
    r = [int(ch) for ch in reversed(digits)]
    total = sum(r[0::2]) + sum(sum(divmod(d * 2, 10)) for d in r[1::2])
    return total % 10 == 0


class PIIGovernanceEngine:
    """Vectorized PII detection and masking service."""

    def __init__(self, query_engine: SQLQueryEngine):
        self.engine = query_engine

    def scan_table(self, table_name: str, sample_size: int = 5000) -> PIIAuditReport:
        """Scan active table for PII patterns."""
        conn = self.engine.connection
        total_rows = int(conn.execute(f'SELECT COUNT(*) FROM "{table_name}"').fetchone()[0])
        
        # Read sample slice into Polars for regex scanning
        sample_df = conn.execute(f'SELECT * FROM "{table_name}" LIMIT {sample_size}').pl()
        sample_count = len(sample_df)

        findings: List[PIIDetectionResult] = []

        for col in sample_df.columns:
            series = sample_df[col]
            if series.dtype != pl.String:
                # Numeric column could still be phone/SSN/CC if cast
                if series.dtype in (pl.Int64, pl.Int32):
                    col_str = series.cast(pl.String)
                else:
                    continue
            else:
                col_str = series

            non_null = col_str.drop_nulls()
            if len(non_null) == 0:
                continue

            vals = [str(v) for v in non_null.head(1000).to_list()]
            n_vals = len(vals)

            # Check heuristics by column name
            col_lower = col.lower()
            name_hint = None
            if any(k in col_lower for k in ("email", "mail")):
                name_hint = PIIType.EMAIL
            elif any(k in col_lower for k in ("phone", "mobile", "cell", "tel")):
                name_hint = PIIType.PHONE
            elif any(k in col_lower for k in ("ssn", "social_security", "tax_id")):
                name_hint = PIIType.SSN
            elif any(k in col_lower for k in ("card", "cc_num", "credit")):
                name_hint = PIIType.CREDIT_CARD
            elif any(k in col_lower for k in ("ip", "ipv4", "client_ip")):
                name_hint = PIIType.IPV4

            # Pattern tests
            email_matches = sum(1 for v in vals if EMAIL_REGEX.match(v.strip()))
            phone_matches = sum(1 for v in vals if PHONE_REGEX.match(v.strip()))
            ssn_matches = sum(1 for v in vals if SSN_REGEX.match(v.strip()))
            cc_matches = sum(1 for v in vals if CC_CANDIDATE_REGEX.match(v.strip()) and _is_luhn_valid(v.strip()))
            ip_matches = sum(1 for v in vals if IPV4_REGEX.match(v.strip()))

            match_type = PIIType.NONE
            highest_matches = 0

            counts = [
                (PIIType.EMAIL, email_matches),
                (PIIType.PHONE, phone_matches),
                (PIIType.SSN, ssn_matches),
                (PIIType.CREDIT_CARD, cc_matches),
                (PIIType.IPV4, ip_matches),
            ]

            for p_type, count in counts:
                if count > highest_matches:
                    highest_matches = count
                    match_type = p_type

            # If name hint exists and matches are present or hint is strong
            if name_hint and match_type == PIIType.NONE and highest_matches == 0:
                # Check if sample strings look plausibly like hint
                if name_hint == PIIType.EMAIL and any("@" in v for v in vals[:20]):
                    match_type = PIIType.EMAIL
                    highest_matches = sum(1 for v in vals if "@" in v)

            if match_type != PIIType.NONE and highest_matches > 0:
                pct = round(highest_matches / n_vals * 100, 2)
                conf = "HIGH" if pct > 40 else ("MEDIUM" if pct > 10 else "LOW")
                
                # Recommended masking method
                suggested = MaskMethod.REDACT_ASTERISK
                if match_type in (PIIType.EMAIL, PIIType.PHONE):
                    suggested = MaskMethod.REDACT_ASTERISK
                elif match_type in (PIIType.SSN, PIIType.CREDIT_CARD):
                    suggested = MaskMethod.PARTIAL_LAST_4
                elif match_type == PIIType.IPV4:
                    suggested = MaskMethod.HASH_SHA256

                findings.append(PIIDetectionResult(
                    column=col,
                    detected_type=match_type,
                    match_count=int(highest_matches * (total_rows / max(sample_count, 1))),
                    match_pct=pct,
                    confidence=conf,
                    sample_values=[v for v in vals[:3]],
                    suggested_mask=suggested,
                ))

        risk = "CLEAN"
        if any(f.detected_type in (PIIType.CREDIT_CARD, PIIType.SSN) for f in findings):
            risk = "CRITICAL"
        elif any(f.detected_type in (PIIType.EMAIL, PIIType.PHONE) for f in findings):
            risk = "HIGH"
        elif findings:
            risk = "MEDIUM"

        return PIIAuditReport(
            table_name=table_name,
            total_rows=total_rows,
            scanned_columns=len(sample_df.columns),
            pii_columns_count=len(findings),
            risk_level=risk,
            findings=findings,
        )

    @staticmethod
    def mask_dataframe(
        df: pl.DataFrame,
        mask_rules: Dict[str, MaskMethod],
    ) -> pl.DataFrame:
        """Apply masking transformations to the specified columns of a Polars DataFrame."""
        exprs = []

        for col, method in mask_rules.items():
            if col not in df.columns:
                continue

            orig_col = pl.col(col).cast(pl.String)

            if method == MaskMethod.NULLIFY:
                exprs.append(pl.lit(None).cast(df[col].dtype).alias(col))

            elif method == MaskMethod.HASH_SHA256:
                # SHA-256 tokenization via map_elements with return_dtype=pl.String
                def _hash_val(val: Optional[str]) -> Optional[str]:
                    if val is None or val == "":
                        return None
                    return hashlib.sha256(str(val).encode("utf-8")).hexdigest()[:16]

                exprs.append(
                    orig_col.map_elements(_hash_val, return_dtype=pl.String).alias(col)
                )

            elif method == MaskMethod.PARTIAL_LAST_4:
                # Keep last 4 chars, mask rest with asterisks
                def _last4(val: Optional[str]) -> Optional[str]:
                    if val is None:
                        return None
                    s = str(val)
                    if len(s) <= 4:
                        return "****"
                    return "*" * (len(s) - 4) + s[-4:]

                exprs.append(
                    orig_col.map_elements(_last4, return_dtype=pl.String).alias(col)
                )

            elif method == MaskMethod.REDACT_ASTERISK:
                # Smart asterisk redaction for emails or generic strings
                def _redact_str(val: Optional[str]) -> Optional[str]:
                    if val is None:
                        return None
                    s = str(val).strip()
                    if "@" in s:
                        parts = s.split("@", 1)
                        user, domain = parts[0], parts[1]
                        masked_user = user[0] + "***" if len(user) > 1 else "***"
                        return f"{masked_user}@{domain}"
                    if len(s) <= 2:
                        return "**"
                    return s[0] + "*" * (len(s) - 2) + s[-1]

                exprs.append(
                    orig_col.map_elements(_redact_str, return_dtype=pl.String).alias(col)
                )

        if exprs:
            return df.with_columns(exprs)
        return df
