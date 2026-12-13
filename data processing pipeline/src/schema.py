"""Canonical fields and lightweight schema helpers."""
from __future__ import annotations

CANONICAL_COLUMNS = [
    "record_id", "arrival_date", "state", "district_original", "district",
    "market_original", "market", "commodity_original", "commodity",
    "variety_original", "variety", "min_price", "max_price", "modal_price",
    "price_unit", "source_file", "source_record_id", "validation_status", "validation_flags",
]
REQUIRED_SOURCE = ["arrival_date", "district", "market", "commodity", "variety", "min_price", "max_price", "modal_price"]
PRICE_COLUMNS = ["min_price", "max_price", "modal_price"]
