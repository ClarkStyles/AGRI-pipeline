from pathlib import Path

import pandas as pd

from src.ml_readiness import (ML_APPROVAL_COLUMNS, apply_ml_readiness,
                              ML_BATCH_APPROVAL_COLUMNS, merge_ml_approvals,
                              merge_ml_batch_approvals)
from src.pipeline import run_managed_pipeline


def _row(record_id: str, **changes) -> dict:
    row = {
        "record_id": record_id,
        "source_name": "AGMARKNET",
        "source_file": "prices.csv",
        "arrival_date": "2025-01-01",
        "district": "Kamrup",
        "market": "Mandi A",
        "commodity": "Potato",
        "variety": "FAQ",
        "modal_price": 12,
        "price_unit": "INR/quintal",
        "unit_assumption_status": "VERIFIED_COMMON_SOURCE_UNIT",
        "unit_conversion_status": "VERIFIED_SOURCE_UNIT_RETAINED",
        "commodity_mapping_status": "APPROVED",
        "market_mapping_status": "APPROVED",
        "variety_mapping_status": "APPROVED",
        "validation_status": "Valid",
        "validation_flags": "",
    }
    row.update(changes)
    return row


def test_only_explicitly_approved_valid_resolved_rows_are_ml_eligible():
    master = pd.DataFrame([
        _row("approved"),
        _row("approved_converted", unit_assumption_status="NO_COMMON_UNIT_CONFIGURED",
             unit_conversion_status="CONVERTED", source_unit="kg", standard_unit="kg", conversion_factor=1),
        _row("pending"),
        _row("rejected"),
        _row("invalid", validation_status="Invalid", validation_flags="negative_modal_price"),
        _row("conflict", validation_status="Needs Review", validation_flags="conflicting_observation_pending"),
        _row("unverified_unit", unit_assumption_status="UNVERIFIED_COMMON_SOURCE_UNIT"),
        _row("unresolved_label", market_mapping_status="UNMAPPED"),
    ])
    approvals = merge_ml_approvals(pd.DataFrame([
        {"record_id": "approved", "review_status": "Approved"},
        {"record_id": "approved_converted", "review_status": "Approved"},
        {"record_id": "rejected", "review_status": "Rejected"},
        {"record_id": "invalid", "review_status": "Approved"},
        {"record_id": "conflict", "review_status": "Approved"},
        {"record_id": "unverified_unit", "review_status": "Approved"},
        {"record_id": "unresolved_label", "review_status": "Approved"},
    ]))

    result = apply_ml_readiness(master, approvals).set_index("record_id")

    assert result.loc["approved", "ml_eligible"]
    assert result.loc["approved_converted", "ml_eligible"]
    assert result.loc["pending", "review_status"] == "Pending"
    assert not result.loc["pending", "ml_eligible"]
    assert result.loc["rejected", "review_status"] == "Rejected"
    assert not result.loc["rejected", "ml_eligible"]
    assert not result.loc["invalid", "ml_eligible"]
    assert "unresolved_conflict" in result.loc["conflict", "exclusion_reason"]
    assert "unit:unverified" in result.loc["unverified_unit", "exclusion_reason"]
    assert "unresolved_labels:market" in result.loc["unresolved_label", "exclusion_reason"]


def test_empty_eligible_output_retains_headers_and_decisions_persist():
    decisions = merge_ml_approvals(pd.DataFrame([
        {"record_id": "one", "review_status": "Pending"},
        {"record_id": "two", "review_status": "Rejected"},
    ]))
    output = apply_ml_readiness(pd.DataFrame([_row("one"), _row("two")]), decisions)
    eligible = output.loc[output.ml_eligible]
    assert list(decisions.columns) == ML_APPROVAL_COLUMNS
    assert decisions.set_index("record_id").review_status.to_dict() == {"one": "Pending", "two": "Rejected"}
    assert eligible.empty
    assert list(eligible.columns) == list(output.columns)


def test_cohort_approval_applies_only_to_automatically_eligible_rows():
    master = pd.DataFrame([
        _row("eligible"),
        _row("invalid", validation_status="Invalid", validation_flags="negative_modal_price"),
        _row("other_file", source_file="other.csv"),
    ])
    batches = merge_ml_batch_approvals(pd.DataFrame([{
        "source_name": "AGMARKNET", "source_file": "prices.csv",
        "commodity": "Potato", "review_status": "Approved",
    }]))
    decisions = merge_ml_approvals(pd.DataFrame([{"record_id": "eligible", "review_status": "Rejected"}]))
    result = apply_ml_readiness(master, decisions, batches).set_index("record_id")

    assert list(batches.columns) == ML_BATCH_APPROVAL_COLUMNS
    assert result.loc["invalid", "review_status"] == "Pending"
    assert result.loc["invalid", "exclusion_reason"] == "validation:Invalid;quality_flags:negative_modal_price;review:pending"
    assert result.loc["other_file", "review_status"] == "Pending"
    assert result.loc["eligible", "review_status"] == "Rejected"  # Record decision overrides cohort approval.
    assert not result.loc["eligible", "ml_eligible"]


def test_cohort_approval_makes_passing_group_ml_eligible():
    row = _row("eligible")
    batches = merge_ml_batch_approvals(pd.DataFrame([{
        "source_name": "AGMARKNET", "source_file": "prices.csv",
        "commodity": "Potato", "review_status": "Approved",
    }]))
    result = apply_ml_readiness(pd.DataFrame([row]), merge_ml_approvals(pd.DataFrame()), batches)
    assert result.loc[0, "review_status"] == "Approved"
    assert bool(result.loc[0, "ml_eligible"])


def test_new_cohorts_are_added_as_pending_and_existing_decisions_persist():
    existing = merge_ml_batch_approvals(pd.DataFrame([{
        "source_name": "AGMARKNET", "source_file": "prices.csv",
        "commodity": "Potato", "review_status": "Approved",
    }]))
    observations = pd.DataFrame([
        {"source_name": "AGMARKNET", "source_file": "prices.csv", "commodity": "Potato"},
        {"source_name": "AMIU", "source_file": "new.xlsx", "commodity": "Potato"},
    ])
    updated = merge_ml_batch_approvals(existing, observations).set_index("source_name")
    assert updated.loc["AGMARKNET", "review_status"] == "Approved"
    assert updated.loc["AMIU", "review_status"] == "Pending"


def test_managed_pipeline_writes_master_and_empty_ml_ready_csv(tmp_path: Path):
    raw = tmp_path / "raw"
    raw.mkdir()
    (tmp_path / "config").mkdir()
    (tmp_path / "config/settings.yaml").write_text("config_version: test\nstate: Assam\ncolumns: {}\n", encoding="utf-8")
    pd.DataFrame(columns=["original_market_name", "standard_market_name", "district", "mapping_status", "notes"]).to_csv(
        tmp_path / "config/market_mapping.csv", index=False)
    pd.DataFrame(columns=["original_variety_name", "standard_variety_name", "commodity", "mapping_status", "notes"]).to_csv(
        tmp_path / "config/variety_mapping.csv", index=False)
    pd.DataFrame({
        "Arrival_Date": ["2025-01-01"], "State": ["Assam"], "District": ["Kamrup"], "Market": ["Mandi A"],
        "Commodity": ["Potato"], "Variety": ["FAQ"], "Min_Price": [10], "Max_Price": [14], "Modal_Price": [12],
    }).to_csv(raw / "prices.csv", index=False)

    result = run_managed_pipeline(tmp_path, raw, "full")
    master_path = tmp_path / "data/processed/agricultural_market_master.csv"
    ml_path = tmp_path / "data/processed/agricultural_market_ml_ready.csv"
    master = pd.read_csv(master_path)
    ml_ready = pd.read_csv(ml_path)
    assert len(master) == result["master_record_count_after"] == 1
    assert master.loc[0, "review_status"] == "Pending"
    assert not bool(master.loc[0, "ml_eligible"])
    assert ml_ready.empty
    assert {"validation_status", "review_status", "ml_eligible", "exclusion_reason"}.issubset(ml_ready.columns)
    assert result["ml_eligible_observation_count"] == 0

    decision_path = tmp_path / "data/metadata/ml_review_approvals.csv"
    decisions = pd.read_csv(decision_path)
    decisions.loc[len(decisions)] = [master.loc[0, "record_id"], "Approved"]
    decisions.to_csv(decision_path, index=False)
    run_managed_pipeline(tmp_path, raw, "incremental")
    rebuilt = pd.read_csv(master_path)
    assert rebuilt.loc[0, "review_status"] == "Approved"
    assert not bool(rebuilt.loc[0, "ml_eligible"])  # Approval cannot bypass the unresolved source unit/labels.
    assert pd.read_csv(decision_path).loc[0, "review_status"] == "Approved"
    batch_path = tmp_path / "data/metadata/ml_review_batch_approvals.csv"
    assert batch_path.exists()
    assert list(pd.read_csv(batch_path).columns) == ML_BATCH_APPROVAL_COLUMNS
