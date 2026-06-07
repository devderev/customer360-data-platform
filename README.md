# Customer 360 Data Platform

> Unified customer intelligence from CRM, ERP, Marketing, and Support — built on a modern Azure-compatible data lakehouse architecture.

---

## Problem Statement

Enterprise data lives in silos. Sales works in CRM. Finance works in ERP. Marketing runs campaigns in isolation. Support tickets pile up in a separate system. Nobody has a single, trusted view of the customer.

**This platform solves that.** It ingests from all four source systems, applies data quality rules, builds a conformed dimensional model with SCD Type 2 history, and exposes an analytics layer for BI and ML workloads.

---

## Architecture

```
┌─────────┐  ┌─────────┐  ┌───────────┐  ┌─────────┐
│   CRM   │  │   ERP   │  │ Marketing │  │ Support │
└────┬────┘  └────┬────┘  └─────┬─────┘  └────┬────┘
     │             │              │              │
     └─────────────┴──────────────┴──────────────┘
                          │
                    [Bronze Layer]
                  Raw ingest / landing
                          │
                    [Silver Layer]
              Cleansed + validated records
                          │
                    [Gold Layer]
            Dimensional model (Star Schema)
                          │
               ┌──────────┴──────────┐
          [Analytics]           [ML Features]
       Aggregated KPIs         Customer segments
```

### Medallion Layers

| Layer | Purpose | Storage format |
|-------|---------|---------------|
| Bronze | Raw data, immutable, append-only | Parquet / Delta |
| Silver | Cleansed, deduplicated, validated | Delta |
| Gold | Conformed star schema, business-ready | Delta / SQL views |

---

## Schema (Star Schema)

```
                        ┌──────────────┐
                        │ DIM_CUSTOMER │  ← SCD Type 2
                        └──────┬───────┘
                               │
          ┌────────────────────┼────────────────────┐
          │                    │                    │
   ┌──────┴──────┐    ┌────────┴───────┐   ┌───────┴──────┐
   │  FACT_SALES │    │ FACT_MARKETING │   │ FACT_SUPPORT │
   └──────┬──────┘    └────────┬───────┘   └───────┬──────┘
          │                    │                    │
   ┌──────┴──────┐      ┌──────┴──────┐    ┌───────┴──────┐
   │ DIM_PRODUCT │      │ DIM_REGION  │    │  DIM_DATE    │
   └─────────────┘      └─────────────┘    └──────────────┘
```

---

## Tech Stack

| Component | Technology |
|-----------|-----------|
| Orchestration | Azure Data Factory / Apache Airflow |
| Batch processing | PySpark (Azure Databricks / Synapse) |
| Transformations | Python + pandas (small data), PySpark (large) |
| Warehouse | Azure Synapse Analytics / SQL Server |
| Data Quality | Great Expectations-style rule engine (custom) |
| Format | Delta Lake / Parquet |
| Language | Python 3.11, SQL (T-SQL compatible) |

---

## Project Structure

```
customer360-data-platform/
├── etl/
│   ├── extractors/        # Source connectors (CRM, ERP, Marketing, Support)
│   ├── transformers/      # Business logic + SCD Type 2
│   └── loaders/           # Delta/SQL writers
├── sql/
│   ├── ddl/               # Table definitions
│   ├── dml/               # Merge / upsert logic
│   └── analytics/         # KPI views and aggregations
├── pyspark/
│   ├── jobs/              # Spark job entry points
│   └── utils/             # Schema, helpers
├── data_quality/
│   ├── rules/             # Rule definitions per domain
│   └── validators/        # Validation engine
├── tests/
│   ├── unit/
│   └── integration/
└── docs/
    └── data_dictionary.md
```

---

## Quick Start

```bash
pip install -r requirements.txt

# Run full pipeline (local mode, synthetic data)
python etl/pipeline_runner.py --env local --date 2024-01-15

# Run data quality checks only
python data_quality/validators/run_checks.py --layer silver

# Run PySpark SCD Type 2 merge
spark-submit pyspark/jobs/scd2_customer_merge.py
```

---

## Key Design Decisions

### SCD Type 2 for Customer Dimension
Customer attributes change — address, segment, account manager. We track full history using surrogate keys, `valid_from` / `valid_to` timestamps, and an `is_current` flag. This lets analysts answer *"what segment was this customer in during Q3 last year?"*

### Data Quality as a First-Class Citizen
Every pipeline stage runs validation rules before writing downstream. Rules are defined as config (YAML) — not hardcoded — so business analysts can contribute without touching Python.

### Source-Agnostic Extractors
Each source system has its own extractor that normalises to a common intermediate schema. Adding a new source means adding one extractor class — zero changes to the rest of the pipeline.

---

## Sample KPIs (Gold Layer Views)

- **Customer Lifetime Value** — total revenue per customer, rolling 12M
- **Churn Risk Score** — days since last purchase + support ticket frequency  
- **Campaign Attribution** — marketing touches → sales conversions
- **Support Cost per Customer** — ticket volume × avg handle time

---

## Author

Built as a reference implementation demonstrating enterprise data engineering patterns:  
Data Modeling · ETL/ELT · SCD Type 2 · Data Quality · PySpark · Azure-compatible architecture
