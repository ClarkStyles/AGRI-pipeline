import pandas as pd

from src.ml_readiness import apply_ml_readiness
from src.standardization import standardize


RULES = {
    "AMIU": {
        "rule_id": "AMIU_PRICE_INR_PER_QUINTAL", "rule_version": "1.0",
        "source_price_unit": "INR/quintal", "standard_unit": "INR/quintal",
        "conversion_factor": 1, "verification_status": "verified",
    },
    "AGMARKNET": {
        "rule_id": "AGMARKNET_PRICE_INR_PER_QUINTAL", "rule_version": "1.0",
        "source_price_unit": "INR/quintal", "standard_unit": "INR/quintal",
        "conversion_factor": 1, "verification_status": "verified",
    },
}


def _row(source, source_unit="", explicit_price_unit=""):
    return {
        "source_name": source, "source_file": f"{source.lower()}_sample.csv",
        "arrival_date": "2025-01-02", "district_original": "D", "market_original": "M",
        "commodity_original": "Potato", "variety_original": "V",
        "min_price": 1000, "max_price": 3000, "modal_price": 2000,
        "min_price_source": 1000, "max_price_source": 3000, "modal_price_source": 2000,
        "source_unit_original": source_unit, "price_unit_original": explicit_price_unit,
        "arrival_unit_original": source_unit if source == "AMIU" else "",
    }


def test_amiu_unit_rule_preserves_quintal_arrival_label_and_prices(tmp_path):
    frame = pd.DataFrame([_row("AMIU", "Quintal")])
    out, _, _ = standardize(frame, tmp_path, source_unit_rules=RULES)
    row = out.iloc[0]
    assert (row.min_price, row.max_price, row.modal_price) == (1000, 3000, 2000)
    assert row.source_unit_original == "Quintal"
    assert row.arrival_unit_original == "Quintal"
    assert row.price_unit == "INR/quintal"
    assert row.unit_conversion_status == "VERIFIED_SOURCE_UNIT_RETAINED"
    assert row.unit_assumption_status == "VERIFIED_SOURCE_RULE"
    assert row.unit_rule_id == RULES["AMIU"]["rule_id"] and row.unit_rule_version == "1.0"


def test_agmarknet_missing_unit_uses_verified_source_rule_without_conversion(tmp_path):
    frame = pd.DataFrame([_row("AGMARKNET")])
    out, _, _ = standardize(frame, tmp_path, source_unit_rules=RULES)
    row = out.iloc[0]
    assert (row.min_price, row.max_price, row.modal_price) == (1000, 3000, 2000)
    assert row.source_unit_original == ""
    assert row.source_unit == row.price_unit == "INR/quintal"
    assert row.unit_conversion_status == "VERIFIED_SOURCE_UNIT_RETAINED"
    assert row.unit_rule_id == RULES["AGMARKNET"]["rule_id"]


def test_explicit_contradictory_price_unit_is_not_overridden(tmp_path):
    frame = pd.DataFrame([_row("AMIU", "Quintal", "INR/kg")])
    out, _, _ = standardize(frame, tmp_path, source_unit_rules=RULES)
    row = out.iloc[0]
    assert row.price_unit_original == "INR/kg"
    assert row.price_unit == "INR/kg"
    assert row.unit_conversion_status == "SOURCE_UNIT_MISMATCH"
    assert row.modal_price == 2000


def test_unrecognised_unit_label_is_covered_by_verified_source_rule(tmp_path):
    frame = pd.DataFrame([_row("AGMARKNET", "legacy unit label")])
    out, _, _ = standardize(frame, tmp_path, source_unit_rules=RULES)
    row = out.iloc[0]
    assert row.source_unit_original == "legacy unit label"
    assert row.price_unit == "INR/quintal"
    assert row.unit_conversion_status == "VERIFIED_SOURCE_UNIT_RETAINED"
    assert row.modal_price == 2000


def test_verified_source_rule_removes_only_unit_exclusion(tmp_path):
    frame = pd.DataFrame([_row("AGMARKNET")])
    out, _, _ = standardize(frame, tmp_path, source_unit_rules=RULES)
    out["record_id"] = "r1"
    out["validation_status"] = "Valid"
    out["validation_flags"] = ""
    out["market_mapping_status"] = "APPROVED"
    out["variety_mapping_status"] = "APPROVED"
    out["commodity_mapping_status"] = "APPROVED"
    decisions = pd.DataFrame([{"record_id": "r1", "review_status": "Approved"}])
    ready = apply_ml_readiness(out, decisions)
    assert ready.iloc[0].ml_eligible
    assert "unit:" not in ready.iloc[0].exclusion_reason

