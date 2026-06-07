"""
data_quality/validators/dq_engine.py

Lightweight data quality engine.
Rules are defined per domain in YAML (see data_quality/rules/).
Inspired by Great Expectations — but zero dependencies beyond pandas.

Rule types supported:
  - not_null        : column must have no NULLs
  - unique          : column must be unique across the dataframe
  - regex           : values must match a regex pattern
  - allowed_values  : values must be in a defined set
  - range           : numeric value must be within [min, max]
  - row_count       : dataframe must have rows within [min, max]
  - referential     : FK-style check against a reference set (passed in)
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


@dataclass
class RuleResult:
    rule_name: str
    column: str | None
    passed: bool
    failing_rows: int
    message: str


@dataclass
class ValidationReport:
    dataset: str
    layer: str
    total_rows: int
    results: list[RuleResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(r.passed for r in self.results)

    @property
    def failure_count(self) -> int:
        return sum(1 for r in self.results if not r.passed)

    def summary(self) -> str:
        status = "✅ PASS" if self.passed else "❌ FAIL"
        lines = [
            f"{status} | {self.dataset} ({self.layer}) | "
            f"{len(self.results)} rules, {self.failure_count} failures"
        ]
        for r in self.results:
            icon = "  ✓" if r.passed else "  ✗"
            lines.append(f"{icon} [{r.rule_name}] {r.column or ''} — {r.message}")
        return "\n".join(lines)


class DQEngine:
    """
    Validates a DataFrame against a list of rule definitions.

    Usage
    -----
    rules = [
        {"type": "not_null",       "column": "email"},
        {"type": "unique",         "column": "customer_nk"},
        {"type": "allowed_values", "column": "customer_segment",
         "values": ["PLATINUM","GOLD","SILVER","BRONZE"]},
        {"type": "regex",          "column": "email",
         "pattern": r"^[^@]+@[^@]+\.[^@]+$"},
    ]
    report = DQEngine(rules).validate(df, dataset="CRM_CUSTOMERS", layer="silver")
    print(report.summary())
    """

    def __init__(self, rules: list[dict[str, Any]]):
        self.rules = rules

    def validate(
        self,
        df: pd.DataFrame,
        dataset: str = "unknown",
        layer: str = "unknown",
        reference_sets: dict[str, set] | None = None,
    ) -> ValidationReport:
        reference_sets = reference_sets or {}
        report = ValidationReport(dataset=dataset, layer=layer, total_rows=len(df))

        for rule in self.rules:
            result = self._apply_rule(df, rule, reference_sets)
            report.results.append(result)
            if not result.passed:
                logger.warning("DQ FAIL [%s] %s", dataset, result.message)

        return report

    # ─────────────────────────────────────────────────────────────
    def _apply_rule(
        self, df: pd.DataFrame, rule: dict, reference_sets: dict
    ) -> RuleResult:
        rtype = rule["type"]
        col = rule.get("column")

        try:
            if rtype == "not_null":
                return self._not_null(df, col)
            if rtype == "unique":
                return self._unique(df, col)
            if rtype == "regex":
                return self._regex(df, col, rule["pattern"])
            if rtype == "allowed_values":
                return self._allowed_values(df, col, set(rule["values"]))
            if rtype == "range":
                return self._range(df, col, rule.get("min"), rule.get("max"))
            if rtype == "row_count":
                return self._row_count(df, rule.get("min", 1), rule.get("max"))
            if rtype == "referential":
                ref = reference_sets.get(rule["reference_set"], set())
                return self._referential(df, col, ref)

            return RuleResult(rtype, col, False, 0, f"Unknown rule type '{rtype}'")
        except Exception as exc:
            return RuleResult(rtype, col, False, 0, f"Rule error: {exc}")

    # ── Individual rule implementations ───────────────────────────

    def _not_null(self, df: pd.DataFrame, col: str) -> RuleResult:
        nulls = int(df[col].isna().sum())
        return RuleResult(
            "not_null", col, nulls == 0, nulls,
            f"{nulls} null values found" if nulls else "No nulls",
        )

    def _unique(self, df: pd.DataFrame, col: str) -> RuleResult:
        dupes = int(df[col].duplicated().sum())
        return RuleResult(
            "unique", col, dupes == 0, dupes,
            f"{dupes} duplicate values found" if dupes else "All values unique",
        )

    def _regex(self, df: pd.DataFrame, col: str, pattern: str) -> RuleResult:
        mask = ~df[col].astype(str).str.match(pattern, na=False)
        failing = int(mask.sum())
        return RuleResult(
            "regex", col, failing == 0, failing,
            f"{failing} values don't match pattern '{pattern}'" if failing else "Pattern OK",
        )

    def _allowed_values(self, df: pd.DataFrame, col: str, values: set) -> RuleResult:
        mask = ~df[col].isin(values) & df[col].notna()
        failing = int(mask.sum())
        return RuleResult(
            "allowed_values", col, failing == 0, failing,
            f"{failing} unexpected values (allowed: {values})" if failing else "Values OK",
        )

    def _range(self, df: pd.DataFrame, col: str, min_val, max_val) -> RuleResult:
        series = pd.to_numeric(df[col], errors="coerce")
        failing = 0
        if min_val is not None:
            failing += int((series < min_val).sum())
        if max_val is not None:
            failing += int((series > max_val).sum())
        return RuleResult(
            "range", col, failing == 0, failing,
            f"{failing} values outside [{min_val}, {max_val}]" if failing else "Range OK",
        )

    def _row_count(self, df: pd.DataFrame, min_rows: int, max_rows) -> RuleResult:
        n = len(df)
        ok = n >= min_rows and (max_rows is None or n <= max_rows)
        return RuleResult(
            "row_count", None, ok, 0 if ok else 1,
            f"Row count {n} (expected [{min_rows}, {max_rows}])",
        )

    def _referential(self, df: pd.DataFrame, col: str, ref_set: set) -> RuleResult:
        mask = ~df[col].isin(ref_set) & df[col].notna()
        failing = int(mask.sum())
        return RuleResult(
            "referential", col, failing == 0, failing,
            f"{failing} orphaned FK values" if failing else "Referential integrity OK",
        )
