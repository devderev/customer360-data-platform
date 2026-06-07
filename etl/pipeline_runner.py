"""
etl/pipeline_runner.py

Orchestrates the full Customer 360 ETL pipeline:

  Bronze  →  Silver  →  Gold

Each stage:
  1. Extract from source
  2. Validate (data quality rules)
  3. Transform (cleanse, hash, SCD2)
  4. Load to next layer

Run:
    python etl/pipeline_runner.py --env local --date 2024-01-15
"""
from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime

import pandas as pd
import yaml

# Local imports
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from etl.extractors.crm_extractor import CRMExtractor
from etl.transformers.scd2_transformer import apply_scd2
from data_quality.validators.dq_engine import DQEngine

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s — %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("pipeline_runner")


# ─────────────────────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────────────────────
PIPELINE_CONFIG = {
    "local": {
        "crm": {"mode": "synthetic", "synthetic_rows": 200},
        "erp": {"mode": "synthetic", "synthetic_rows": 200},
    },
    "dev": {
        "crm": {"mode": "production", "connection_string": "..."},
        "erp": {"mode": "production", "connection_string": "..."},
    },
}

DQ_RULES_PATH = "data_quality/rules/crm_customers.yaml"


def load_dq_rules(path: str) -> list[dict]:
    try:
        with open(path) as f:
            cfg = yaml.safe_load(f)
        return cfg.get("rules", [])
    except FileNotFoundError:
        logger.warning("DQ rules file not found at %s — skipping validation", path)
        return []


# ─────────────────────────────────────────────────────────────
# Stage runners
# ─────────────────────────────────────────────────────────────
def run_crm_pipeline(env: str, run_date: datetime) -> dict:
    logger.info("=" * 60)
    logger.info("STAGE: CRM → DIM_CUSTOMER")
    logger.info("=" * 60)

    config = PIPELINE_CONFIG[env]["crm"]

    # ── EXTRACT ──────────────────────────────────────────────────
    extractor = CRMExtractor(connection_config=config)
    result = extractor.extract("customers")

    if not result.success:
        logger.error("Extraction failed: %s", result.errors)
        return {"status": "FAILED", "stage": "extract", "errors": result.errors}

    df = result.dataframe
    logger.info("Extracted %d rows from CRM", len(df))

    # ── VALIDATE (Silver quality gate) ───────────────────────────
    rules = load_dq_rules(DQ_RULES_PATH)
    if rules:
        report = DQEngine(rules).validate(df, dataset="crm_customers", layer="silver")
        print(report.summary())
        if not report.passed:
            logger.error("Data quality gate FAILED — aborting pipeline")
            return {"status": "FAILED", "stage": "dq", "failures": report.failure_count}
    else:
        logger.warning("No DQ rules loaded — skipping validation")

    # ── TRANSFORM (SCD2) ─────────────────────────────────────────
    current_dim = pd.DataFrame()   # In production: load from Delta / SQL
    updated_dim, scd_stats = apply_scd2(df, current_dim)

    logger.info(
        "SCD2 stats — inserted: %d, expired: %d, unchanged: %d",
        scd_stats["inserted"], scd_stats["expired"], scd_stats["unchanged"]
    )

    # ── LOAD ─────────────────────────────────────────────────────
    # In production: write to Delta Lake or Azure Synapse SQL pool
    # Here we simulate with a local parquet write
    out_path = f"/tmp/dim_customer_{run_date.date()}.parquet"
    updated_dim.to_parquet(out_path, index=False)
    logger.info("Written %d rows to %s", len(updated_dim), out_path)

    return {
        "status": "SUCCESS",
        "rows_extracted": result.rows_extracted,
        "rows_in_dim": len(updated_dim),
        **scd_stats,
    }


# ─────────────────────────────────────────────────────────────
# Entrypoint
# ─────────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Customer 360 Pipeline Runner")
    parser.add_argument("--env", choices=["local", "dev", "prod"], default="local")
    parser.add_argument("--date", default=datetime.utcnow().strftime("%Y-%m-%d"))
    parser.add_argument("--source", choices=["crm", "erp", "marketing", "support", "all"], default="all")
    args = parser.parse_args()

    run_date = datetime.strptime(args.date, "%Y-%m-%d")
    logger.info("Pipeline run: env=%s, date=%s, source=%s", args.env, args.date, args.source)

    results = {}

    if args.source in ("crm", "all"):
        results["crm"] = run_crm_pipeline(args.env, run_date)

    # ERP, Marketing, Support pipelines follow the same pattern
    # (omitted for brevity — each would have its own extractor + rules)

    failed = [k for k, v in results.items() if v.get("status") != "SUCCESS"]
    if failed:
        logger.error("Pipeline finished with failures: %s", failed)
        sys.exit(1)
    else:
        logger.info("All pipelines completed successfully.")
        for source, stats in results.items():
            logger.info("  %s: %s", source, stats)


if __name__ == "__main__":
    main()
