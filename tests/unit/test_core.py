"""
tests/unit/test_scd2_transformer.py
tests/unit/test_dq_engine.py

Run:
    pytest tests/unit/ -v
"""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(__file__))))

from datetime import datetime
import pandas as pd
import pytest

from etl.transformers.scd2_transformer import apply_scd2
from data_quality.validators.dq_engine import DQEngine


# ═══════════════════════════════════════════════════════════════
# SCD Type 2 Transformer Tests
# ═══════════════════════════════════════════════════════════════

def _customer(nk, segment="GOLD", email=None):
    return {
        "customer_nk": nk,
        "source_system": "CRM",
        "first_name": "Test",
        "last_name": "User",
        "email": email or f"{nk}@test.com",
        "phone": None,
        "address_line1": "1 Test St",
        "city": "Testville",
        "country_code": "US",
        "customer_segment": segment,
        "account_manager": "Manager A",
        "updated_at": datetime(2024, 1, 1),
    }


class TestSCD2Transformer:

    def test_first_load_inserts_all_rows(self):
        incoming = pd.DataFrame([_customer("C001"), _customer("C002")])
        dim, stats = apply_scd2(incoming, pd.DataFrame())
        assert len(dim) == 2
        assert stats["inserted"] == 2
        assert (dim["is_current"] == True).all()

    def test_no_change_produces_no_insert(self):
        incoming = pd.DataFrame([_customer("C001")])
        dim_v1, _ = apply_scd2(incoming, pd.DataFrame())

        dim_v2, stats = apply_scd2(incoming, dim_v1)
        assert stats["inserted"] == 0
        assert stats["expired"] == 0
        assert stats["unchanged"] == 1
        # Dimension should still have 1 row
        assert len(dim_v2[dim_v2["is_current"] == True]) == 1

    def test_attribute_change_creates_new_version(self):
        original = pd.DataFrame([_customer("C001", segment="GOLD")])
        dim_v1, _ = apply_scd2(original, pd.DataFrame())

        updated = pd.DataFrame([_customer("C001", segment="PLATINUM")])
        dim_v2, stats = apply_scd2(updated, dim_v1)

        assert stats["inserted"] == 1
        assert stats["expired"] == 1

        current_rows = dim_v2[dim_v2["is_current"] == True]
        assert len(current_rows) == 1
        assert current_rows.iloc[0]["customer_segment"] == "PLATINUM"

        history_rows = dim_v2[dim_v2["is_current"] == False]
        assert len(history_rows) == 1
        assert history_rows.iloc[0]["customer_segment"] == "GOLD"

    def test_new_customer_added_alongside_existing(self):
        first = pd.DataFrame([_customer("C001")])
        dim_v1, _ = apply_scd2(first, pd.DataFrame())

        second = pd.DataFrame([_customer("C001"), _customer("C002")])
        dim_v2, stats = apply_scd2(second, dim_v1)

        assert stats["inserted"] == 1  # only C002 is new
        assert stats["unchanged"] == 1  # C001 unchanged
        current = dim_v2[dim_v2["is_current"] == True]
        assert len(current) == 2

    def test_row_hash_changes_on_tracked_column(self):
        r1 = _customer("C001", segment="GOLD")
        r2 = _customer("C001", segment="SILVER")
        incoming1 = pd.DataFrame([r1])
        incoming2 = pd.DataFrame([r2])
        dim_v1, _ = apply_scd2(incoming1, pd.DataFrame())
        dim_v2, stats = apply_scd2(incoming2, dim_v1)
        assert stats["expired"] == 1


# ═══════════════════════════════════════════════════════════════
# Data Quality Engine Tests
# ═══════════════════════════════════════════════════════════════

class TestDQEngine:

    def _sample_df(self, **overrides):
        data = {
            "customer_nk": ["C001", "C002", "C003"],
            "email": ["a@b.com", "c@d.com", "e@f.com"],
            "customer_segment": ["GOLD", "SILVER", "PLATINUM"],
            "country_code": ["US", "GB", "DE"],
        }
        data.update(overrides)
        return pd.DataFrame(data)

    def test_not_null_passes_clean_data(self):
        df = self._sample_df()
        rules = [{"type": "not_null", "column": "customer_nk"}]
        report = DQEngine(rules).validate(df)
        assert report.passed

    def test_not_null_fails_on_nulls(self):
        df = self._sample_df(email=["a@b.com", None, "e@f.com"])
        rules = [{"type": "not_null", "column": "email"}]
        report = DQEngine(rules).validate(df)
        assert not report.passed
        assert report.results[0].failing_rows == 1

    def test_unique_passes_distinct_values(self):
        df = self._sample_df()
        rules = [{"type": "unique", "column": "customer_nk"}]
        report = DQEngine(rules).validate(df)
        assert report.passed

    def test_unique_fails_on_duplicates(self):
        df = self._sample_df(customer_nk=["C001", "C001", "C003"])
        rules = [{"type": "unique", "column": "customer_nk"}]
        report = DQEngine(rules).validate(df)
        assert not report.passed

    def test_regex_validates_email_format(self):
        df = self._sample_df(email=["valid@test.com", "invalid-email", "ok@ok.org"])
        rules = [{"type": "regex", "column": "email", "pattern": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"}]
        report = DQEngine(rules).validate(df)
        assert not report.passed
        assert report.results[0].failing_rows == 1

    def test_allowed_values_passes_valid_segments(self):
        df = self._sample_df()
        rules = [{"type": "allowed_values", "column": "customer_segment",
                  "values": ["PLATINUM", "GOLD", "SILVER", "BRONZE"]}]
        report = DQEngine(rules).validate(df)
        assert report.passed

    def test_allowed_values_fails_unknown_segment(self):
        df = self._sample_df(customer_segment=["GOLD", "DIAMOND", "SILVER"])
        rules = [{"type": "allowed_values", "column": "customer_segment",
                  "values": ["PLATINUM", "GOLD", "SILVER", "BRONZE"]}]
        report = DQEngine(rules).validate(df)
        assert not report.passed

    def test_row_count_passes(self):
        df = self._sample_df()
        rules = [{"type": "row_count", "min": 1, "max": 100}]
        report = DQEngine(rules).validate(df)
        assert report.passed

    def test_row_count_fails_empty_df(self):
        df = pd.DataFrame()
        rules = [{"type": "row_count", "min": 1}]
        report = DQEngine(rules).validate(df)
        assert not report.passed

    def test_full_validation_report_summary(self):
        df = self._sample_df()
        rules = [
            {"type": "not_null", "column": "customer_nk"},
            {"type": "unique", "column": "customer_nk"},
            {"type": "regex", "column": "email", "pattern": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"},
        ]
        report = DQEngine(rules).validate(df, dataset="test", layer="silver")
        assert report.passed
        summary = report.summary()
        assert "PASS" in summary
        assert "test" in summary
