"""Canonical fields and lightweight schema helpers."""
from __future__ import annotations

CANONICAL_COLUMNS = [
    "record_id", "arrival_date", "state", "district_original", "district",
    "market_original", "market", "commodity_original", "commodity",
    "variety_original", "variety", "min_price", "max_price", "modal_price",
    "min_price_source", "max_price_source", "modal_price_source", "source_unit_original", "price_unit_original",
    "source_unit", "standard_unit", "conversion_factor", "unit_conversion_status", "unit_assumption_status", "unit_rule_id", "unit_rule_version",
    "commodity_mapping_status", "price_unit", "logical_observation_key",
    "source_file", "source_name", "source_row_number", "source_record_id", "arrival_quantity", "arrival_unit_original",
    "rmc_market_name_original", "commodity_group_original", "source_remarks", "validation_status", "validation_flags",
    "review_status", "ml_eligible", "exclusion_reason", "observation_conflict_id", "conflict_observation_record_id",
    "conflict_resolution_status", "potential_duplicate_id", "potential_duplicate_status",
]
REQUIRED_SOURCE = ["arrival_date", "district", "market", "commodity", "variety", "min_price", "max_price", "modal_price"]
PRICE_COLUMNS = ["min_price", "max_price", "modal_price"]


