"""
etl/extractors/crm_extractor.py
Extracts customer and contact data from CRM (e.g. Salesforce / Dynamics).
Generates synthetic data when run in local/test mode.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta

import pandas as pd

from .base_extractor import BaseExtractor


_SEGMENTS = ["PLATINUM", "GOLD", "SILVER", "BRONZE"]
_COUNTRIES = ["US", "GB", "DE", "FR", "UA", "PL", "NL", "SE"]
_CITIES = {
    "US": ["New York", "Los Angeles", "Chicago"],
    "GB": ["London", "Manchester", "Birmingham"],
    "DE": ["Berlin", "Munich", "Hamburg"],
    "FR": ["Paris", "Lyon", "Marseille"],
    "UA": ["Kyiv", "Lviv", "Kharkiv"],
    "PL": ["Warsaw", "Kraków", "Wrocław"],
    "NL": ["Amsterdam", "Rotterdam", "Utrecht"],
    "SE": ["Stockholm", "Gothenburg", "Malmö"],
}
_FIRST_NAMES = ["Alice", "Bob", "Carol", "David", "Eva", "Frank", "Grace", "Hank"]
_LAST_NAMES = ["Smith", "Jones", "Müller", "Dubois", "Kovalenko", "Nowak", "de Vries", "Lindqvist"]


class CRMExtractor(BaseExtractor):
    """
    Production: connects to CRM REST API or DB replica.
    Local/test mode: returns synthetic data for development.
    """

    def _source_system_name(self) -> str:
        return "CRM"

    def _extract_raw(self, entity: str, since: datetime) -> pd.DataFrame:
        mode = self.config.get("mode", "synthetic")

        if mode == "synthetic":
            return self._generate_synthetic(entity, since)

        # ── Production path (SQL Server / Salesforce) ────────────────────────
        # import pyodbc / simple_salesforce and build real query
        raise NotImplementedError(f"Production CRM extraction not configured for entity '{entity}'")

    # ─────────────────────────────────────────────────────────────
    # Synthetic data generator — useful for local dev & CI
    # ─────────────────────────────────────────────────────────────
    def _generate_synthetic(self, entity: str, since: datetime) -> pd.DataFrame:
        if entity != "customers":
            return pd.DataFrame()

        rng = random.Random(42)
        n = self.config.get("synthetic_rows", 500)
        rows = []

        for i in range(1, n + 1):
            country = rng.choice(_COUNTRIES)
            updated = since + timedelta(
                seconds=rng.randint(0, int((datetime.utcnow() - since).total_seconds()))
            )
            rows.append(
                {
                    "customer_nk": f"CRM-{i:06d}",
                    "source_system": "CRM",
                    "first_name": rng.choice(_FIRST_NAMES),
                    "last_name": rng.choice(_LAST_NAMES),
                    "email": f"user{i}@example-{country.lower()}.com",
                    "phone": f"+{rng.randint(10,99)}{rng.randint(100000000,999999999)}",
                    "address_line1": f"{rng.randint(1,999)} Main St",
                    "city": rng.choice(_CITIES[country]),
                    "country_code": country,
                    "customer_segment": rng.choice(_SEGMENTS),
                    "account_manager": f"{rng.choice(_FIRST_NAMES)} {rng.choice(_LAST_NAMES)}",
                    "updated_at": updated,
                }
            )

        return pd.DataFrame(rows)
