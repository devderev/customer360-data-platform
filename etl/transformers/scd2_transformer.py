"""
etl/transformers/scd2_transformer.py

Pure-Python SCD Type 2 implementation using pandas.
Used by the small-data ETL path. The PySpark equivalent
lives in pyspark/jobs/scd2_customer_merge.py for large scale.

Logic:
  1. Compute a SHA-256 row hash over tracked attributes.
  2. Compare incoming rows against the current dimension state.
  3. Expire rows whose hash has changed (valid_to = now, is_current = 0).
  4. Insert new rows for new customers and changed versions.
  5. Leave unchanged rows untouched.
"""
from __future__ import annotations

import hashlib
import logging
from datetime import datetime

import pandas as pd

logger = logging.getLogger(__name__)

# Attributes that, when changed, trigger a new SCD2 version
SCD2_TRACKED_COLS = [
    "first_name",
    "last_name",
    "email",
    "address_line1",
    "city",
    "country_code",
    "customer_segment",
    "account_manager",
]

FAR_FUTURE = pd.Timestamp("9999-12-31")


def _compute_hash(row: pd.Series, cols: list[str]) -> str:
    """SHA-256 over the concatenated tracked column values."""
    raw = "|".join(str(row.get(c, "")) for c in cols)
    return hashlib.sha256(raw.encode()).hexdigest()


def apply_scd2(
    incoming: pd.DataFrame,
    current_dim: pd.DataFrame,
    natural_key: str = "customer_nk",
    source_key: str = "source_system",
) -> tuple[pd.DataFrame, dict]:
    """
    Applies SCD Type 2 logic.

    Parameters
    ----------
    incoming    : DataFrame of source records (from extractor)
    current_dim : DataFrame of the current dimension table state
    natural_key : column that identifies a real-world entity
    source_key  : column identifying the source system

    Returns
    -------
    updated_dim : Full updated dimension (ready to replace current state)
    stats       : dict with row counts for inserts / expires / no-ops
    """
    now = datetime.utcnow()
    stats = {"inserted": 0, "expired": 0, "unchanged": 0}

    # ── 1. Compute row hashes on incoming data ────────────────────────────────
    incoming = incoming.copy()
    incoming["row_hash"] = incoming.apply(
        lambda r: _compute_hash(r, SCD2_TRACKED_COLS), axis=1
    )

    if current_dim.empty:
        # First load — everything is new
        new_rows = incoming.copy()
        new_rows["valid_from"] = now
        new_rows["valid_to"] = FAR_FUTURE
        new_rows["is_current"] = True
        new_rows["created_at"] = now
        new_rows["updated_at"] = now
        stats["inserted"] = len(new_rows)
        logger.info("First load: inserting %d rows", stats["inserted"])
        return new_rows, stats

    # ── 2. Split current dim into current and historical rows ─────────────────
    current_rows = current_dim[current_dim["is_current"]].copy()
    history_rows = current_dim[~current_dim["is_current"]].copy()

    # ── 3. Join on natural + source key ──────────────────────────────────────
    merged = incoming.merge(
        current_rows[[natural_key, source_key, "row_hash"]],
        on=[natural_key, source_key],
        how="left",
        suffixes=("_new", "_old"),
    )

    # ── 4. Classify each incoming row ────────────────────────────────────────
    is_brand_new = merged["row_hash_old"].isna()
    is_changed = (~is_brand_new) & (merged["row_hash_new"] != merged["row_hash_old"])
    is_unchanged = (~is_brand_new) & (merged["row_hash_new"] == merged["row_hash_old"])

    # ── 5. Expire changed rows in the current snapshot ───────────────────────
    changed_nks = merged.loc[is_changed, natural_key].tolist()
    current_rows.loc[
        current_rows[natural_key].isin(changed_nks), ["valid_to", "is_current", "updated_at"]
    ] = [now, False, now]
    stats["expired"] = len(changed_nks)

    # ── 6. Build new rows to insert (new + changed) ───────────────────────────
    to_insert = incoming[
        incoming[natural_key].isin(merged.loc[is_brand_new | is_changed, natural_key])
    ].copy()
    to_insert["valid_from"] = now
    to_insert["valid_to"] = FAR_FUTURE
    to_insert["is_current"] = True
    to_insert["created_at"] = now
    to_insert["updated_at"] = now
    stats["inserted"] = len(to_insert)

    stats["unchanged"] = int(is_unchanged.sum())

    # ── 7. Reassemble dimension ───────────────────────────────────────────────
    updated_dim = pd.concat([history_rows, current_rows, to_insert], ignore_index=True)

    logger.info(
        "SCD2 complete — inserted: %d, expired: %d, unchanged: %d",
        stats["inserted"],
        stats["expired"],
        stats["unchanged"],
    )
    return updated_dim, stats
