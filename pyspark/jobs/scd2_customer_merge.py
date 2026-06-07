"""
pyspark/jobs/scd2_customer_merge.py

PySpark implementation of SCD Type 2 merge for DIM_CUSTOMER.
Designed for Azure Databricks / Azure Synapse Spark pools.

Run:
    spark-submit pyspark/jobs/scd2_customer_merge.py \\
        --source-path abfss://bronze@<storage>.dfs.core.windows.net/crm/customers/ \\
        --target-path abfss://gold@<storage>.dfs.core.windows.net/dim_customer/ \\
        --run-date 2024-01-15
"""
from __future__ import annotations

import argparse
import hashlib
import logging
from datetime import datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from pyspark.sql.window import Window

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Columns that trigger a new SCD2 version when changed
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

FAR_FUTURE = "9999-12-31 00:00:00"


def build_spark_session(app_name: str = "Customer360-SCD2") -> SparkSession:
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )


def compute_row_hash(df: DataFrame, cols: list[str]) -> DataFrame:
    """Compute SHA-256 hash over tracked columns for change detection."""
    concat_expr = F.concat_ws("|", *[F.coalesce(F.col(c).cast(StringType()), F.lit("")) for c in cols])
    return df.withColumn("row_hash", F.sha2(concat_expr, 256))


def load_source(spark: SparkSession, source_path: str) -> DataFrame:
    """Read incoming (bronze/silver) customer data."""
    return (
        spark.read
        .format("delta")
        .load(source_path)
        .select(
            "customer_nk",
            "source_system",
            *SCD2_TRACKED_COLS,
            "updated_at",
        )
    )


def load_current_dim(spark: SparkSession, target_path: str) -> DataFrame:
    """Read the existing DIM_CUSTOMER (may be empty on first run)."""
    try:
        return spark.read.format("delta").load(target_path)
    except Exception:
        logger.warning("Target path not found — treating as first load.")
        return spark.createDataFrame([], schema=_dim_schema())


def _dim_schema():
    from pyspark.sql.types import (
        BooleanType, LongType, StringType, StructField, StructType, TimestampType
    )
    return StructType([
        StructField("customer_sk",       LongType(),      False),
        StructField("customer_nk",       StringType(),    False),
        StructField("source_system",     StringType(),    False),
        StructField("first_name",        StringType(),    True),
        StructField("last_name",         StringType(),    True),
        StructField("email",             StringType(),    True),
        StructField("address_line1",     StringType(),    True),
        StructField("city",              StringType(),    True),
        StructField("country_code",      StringType(),    True),
        StructField("customer_segment",  StringType(),    True),
        StructField("account_manager",   StringType(),    True),
        StructField("row_hash",          StringType(),    False),
        StructField("valid_from",        TimestampType(), False),
        StructField("valid_to",          TimestampType(), False),
        StructField("is_current",        BooleanType(),   False),
    ])


def apply_scd2_spark(
    source_df: DataFrame,
    dim_df: DataFrame,
    now: datetime,
) -> DataFrame:
    """
    Core SCD Type 2 logic in PySpark.

    Algorithm
    ---------
    1. Hash source rows over tracked columns.
    2. Join source to current dimension on natural key.
    3. Identify NEW, CHANGED, UNCHANGED rows.
    4. Expire CHANGED rows (set valid_to = now, is_current = false).
    5. Build new rows for NEW and CHANGED.
    6. Union history + expired current + new inserts.
    """
    now_ts = F.lit(now).cast("timestamp")

    # ── 1. Hash incoming rows ────────────────────────────────────────────────
    source_hashed = compute_row_hash(source_df, SCD2_TRACKED_COLS)

    # ── 2. Separate current vs historical dim rows ───────────────────────────
    current = dim_df.filter(F.col("is_current") == True)   # noqa: E712
    history = dim_df.filter(F.col("is_current") == False)  # noqa: E712

    # ── 3. Join to detect changes ────────────────────────────────────────────
    joined = source_hashed.alias("src").join(
        current.select("customer_nk", "source_system", F.col("row_hash").alias("dim_hash")).alias("dim"),
        on=["customer_nk", "source_system"],
        how="left",
    )

    new_rows_src = joined.filter(F.col("dim.dim_hash").isNull())
    changed_rows_src = joined.filter(
        F.col("dim.dim_hash").isNotNull() & (F.col("src.row_hash") != F.col("dim.dim_hash"))
    )
    changed_nks = changed_rows_src.select("customer_nk", "source_system")

    # ── 4. Expire changed rows ───────────────────────────────────────────────
    expired = current.join(changed_nks, on=["customer_nk", "source_system"], how="inner").withColumn(
        "valid_to", now_ts
    ).withColumn("is_current", F.lit(False))

    unchanged = current.join(changed_nks, on=["customer_nk", "source_system"], how="left_anti")

    # ── 5. Build new dimension rows ───────────────────────────────────────────
    def _new_dim_rows(src_df: DataFrame) -> DataFrame:
        w = Window.orderBy(F.monotonically_increasing_id())
        return (
            src_df
            .select("customer_nk", "source_system", *SCD2_TRACKED_COLS, "row_hash")
            .withColumn("valid_from", now_ts)
            .withColumn("valid_to", F.lit(FAR_FUTURE).cast("timestamp"))
            .withColumn("is_current", F.lit(True))
            # Surrogate key: in production use Delta IDENTITY or a sequence table
            .withColumn("customer_sk", F.row_number().over(w) + F.lit(dim_df.count()))
        )

    inserts = _new_dim_rows(
        source_hashed.join(
            new_rows_src.select("customer_nk", "source_system"),
            on=["customer_nk", "source_system"],
        )
    )
    changed_inserts = _new_dim_rows(
        source_hashed.join(
            changed_nks, on=["customer_nk", "source_system"]
        )
    )

    # ── 6. Assemble final dimension ───────────────────────────────────────────
    final = history.unionByName(unchanged).unionByName(expired).unionByName(inserts).unionByName(changed_inserts)

    return final


def main(source_path: str, target_path: str, run_date: str) -> None:
    spark = build_spark_session()
    now = datetime.strptime(run_date, "%Y-%m-%d")

    logger.info("Loading source from %s", source_path)
    source_df = load_source(spark, source_path)

    logger.info("Loading current dimension from %s", target_path)
    dim_df = load_current_dim(spark, target_path)

    logger.info("Applying SCD Type 2 merge (run_date=%s)", run_date)
    updated_dim = apply_scd2_spark(source_df, dim_df, now)

    logger.info("Writing updated dimension to %s", target_path)
    (
        updated_dim.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target_path)
    )

    inserted = updated_dim.filter(F.col("valid_from") == F.lit(now).cast("timestamp")).count()
    logger.info("SCD2 complete — new/updated rows written: %d", inserted)
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-path", required=True)
    parser.add_argument("--target-path", required=True)
    parser.add_argument("--run-date", required=True, help="YYYY-MM-DD")
    args = parser.parse_args()
    main(args.source_path, args.target_path, args.run_date)
