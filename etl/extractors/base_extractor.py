"""
etl/extractors/base_extractor.py
Abstract base class for all source system extractors.
Each source (CRM, ERP, Marketing, Support) subclasses this.
"""
from __future__ import annotations

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)


@dataclass
class ExtractResult:
    source_system: str
    entity: str
    rows_extracted: int
    watermark: datetime
    dataframe: pd.DataFrame
    errors: list[str] = field(default_factory=list)

    @property
    def success(self) -> bool:
        return len(self.errors) == 0


class BaseExtractor(ABC):
    """
    Common contract for all source extractors.
    Subclasses implement _extract_raw(); this class handles
    logging, error capture, and watermark tracking.
    """

    def __init__(self, connection_config: dict[str, Any], watermark: datetime | None = None):
        self.config = connection_config
        self.watermark = watermark or datetime(1900, 1, 1)
        self.source_system = self._source_system_name()

    @abstractmethod
    def _source_system_name(self) -> str:
        """Return a short label, e.g. 'CRM', 'ERP'."""

    @abstractmethod
    def _extract_raw(self, entity: str, since: datetime) -> pd.DataFrame:
        """
        Pull data from the source.
        Must return a DataFrame with a 'updated_at' column for watermarking.
        """

    def extract(self, entity: str) -> ExtractResult:
        logger.info("[%s] Extracting '%s' since %s", self.source_system, entity, self.watermark)
        errors: list[str] = []
        df = pd.DataFrame()

        try:
            df = self._extract_raw(entity, since=self.watermark)
            new_watermark = (
                df["updated_at"].max() if not df.empty else self.watermark
            )
            logger.info("[%s] Extracted %d rows for '%s'", self.source_system, len(df), entity)
        except Exception as exc:
            errors.append(str(exc))
            new_watermark = self.watermark
            logger.exception("[%s] Failed to extract '%s'", self.source_system, entity)

        return ExtractResult(
            source_system=self.source_system,
            entity=entity,
            rows_extracted=len(df),
            watermark=new_watermark,
            dataframe=df,
            errors=errors,
        )
