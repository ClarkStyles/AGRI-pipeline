from pathlib import Path

import pandas as pd

from src.pipeline import run_managed_pipeline
from src.profiling import prepare_analytical_data


HEADERS = ["Arrival_Date", "State", "District", "Market", "Commodity", "Variety",
           "Min_Price", "Max_Price", "Modal_Price"]
APPROVAL_COLUMNS = ["source_csv_file", "record_id", "anomaly_type", "status"]


def _project(root: Path) -> tuple[Path, Path]:
    raw = root / "raw"
    raw.mkdir()
    (root / "config").mkdir()
    (root / "config/settings.yaml").write_text(
        "config_version: anomaly-approval-test\nstate: Assam\ncolumns: {}\n"
        "anomaly:\n  scale_change_thresholds: [10, 100]\n  scale_window: 7\n",
        encoding="utf-8")
    pd.DataFrame(columns=["original_market_name", "standard_market_name", "district", "mapping_status", "notes"]).to_csv(
        root / "config/market_mapping.csv", index=False)
    pd.DataFrame(columns=["original_variety_name", "standard_variety_name", "commodity", "mapping_status", "notes"]).to_csv(
        root / "config/variety_mapping.csv", index=False)
    return root, raw


def _price_rows(high: int = 1000) -> list[list[object]]:
    rows = []
    prices = [10, 10, 10, 10, 10, 10, 10, high]
    for day, price in enumerate(prices, 1):
        rows.append([f"2025-01-{day:02d}", "Assam", "Kamrup", "Mandi A", "Potato", "FAQ", 1, 2000, price])
    return rows


def _master(root: Path) -> pd.DataFrame:
    return pd.read_csv(root / "data/processed/assam_agricultural_master.csv")


def _approvals(root: Path) -> Path:
    return root / "data/metadata/statistical_anomaly_approvals.csv"


def test_approval_decision_persists_incrementally_and_through_full_rebuild(tmp_path):
    root, raw = _project(tmp_path)
    pd.DataFrame(_price_rows(), columns=HEADERS).to_csv(raw / "prices.csv", index=False)
    run_managed_pipeline(root, raw, "full")

    approvals_path = _approvals(root)
    approvals = pd.read_csv(approvals_path)
    assert list(approvals.columns) == APPROVAL_COLUMNS
    assert set(approvals.status) == {"Pending"}
    high_id = _master(root).loc[lambda data: data.modal_price.eq(1000), "record_id"].iloc[0]
    assert approvals.loc[approvals.record_id.eq(high_id), "anomaly_type"].nunique() >= 1
    pending_trusted, *_ = prepare_analytical_data(_master(root))
    assert high_id not in set(pending_trusted.record_id)

    approvals.loc[approvals.record_id.eq(high_id), "status"] = "Approved"
    approvals.to_csv(approvals_path, index=False)
    run_managed_pipeline(root, raw, "incremental")
    incremental_approvals = pd.read_csv(approvals_path)
    assert set(incremental_approvals.loc[incremental_approvals.record_id.eq(high_id), "status"]) == {"Approved"}
    approved_row = _master(root).loc[lambda data: data.record_id.eq(high_id)].iloc[0]
    assert approved_row.validation_status == "Valid"
    assert "statistical_anomaly" in approved_row.validation_flags
    approved_trusted, *_ = prepare_analytical_data(_master(root))
    assert high_id in set(approved_trusted.record_id)

    run_managed_pipeline(root, raw, "full")
    rebuilt_approvals = pd.read_csv(approvals_path)
    assert set(rebuilt_approvals.loc[rebuilt_approvals.record_id.eq(high_id), "status"]) == {"Approved"}
    rebuilt_row = _master(root).loc[lambda data: data.record_id.eq(high_id)].iloc[0]
    assert rebuilt_row.validation_status == "Valid"
    assert "statistical_anomaly" in rebuilt_row.validation_flags

    rebuilt_approvals.loc[rebuilt_approvals.record_id.eq(high_id), "status"] = "Rejected"
    rebuilt_approvals.to_csv(approvals_path, index=False)
    run_managed_pipeline(root, raw, "incremental")
    rejected_row = _master(root).loc[lambda data: data.record_id.eq(high_id)].iloc[0]
    rejected_trusted, *_ = prepare_analytical_data(_master(root))
    assert rejected_row.validation_status == "Needs Review"
    assert high_id not in set(rejected_trusted.record_id)


def test_pending_and_rejected_stay_out_and_approval_does_not_override_invalid(tmp_path):
    root, raw = _project(tmp_path)
    rows = _price_rows(high=-1000)
    rows[-1][6], rows[-1][7] = -1200, -800  # structurally invalid negative prices, internally in range
    pd.DataFrame(rows, columns=HEADERS).to_csv(raw / "prices.csv", index=False)
    run_managed_pipeline(root, raw, "full")
    approvals = pd.read_csv(_approvals(root))
    high_id = _master(root).loc[lambda data: data.modal_price.eq(-1000), "record_id"].iloc[0]
    assert set(approvals.loc[approvals.record_id.eq(high_id), "status"]) == {"Pending"}

    approvals.loc[approvals.record_id.eq(high_id), "status"] = "Approved"
    approvals.to_csv(_approvals(root), index=False)
    run_managed_pipeline(root, raw, "full")
    master = _master(root)
    invalid_row = master.loc[master.record_id.eq(high_id)].iloc[0]
    assert invalid_row.validation_status == "Invalid"
    assert "statistical_anomaly" in invalid_row.validation_flags

    approvals = pd.read_csv(_approvals(root))
    approvals.loc[approvals.record_id.eq(high_id), "status"] = "Rejected"
    approvals.to_csv(_approvals(root), index=False)
    run_managed_pipeline(root, raw, "incremental")
    assert set(pd.read_csv(_approvals(root)).loc[lambda data: data.record_id.eq(high_id), "status"]) == {"Rejected"}
    assert _master(root).loc[lambda data: data.record_id.eq(high_id), "validation_status"].iloc[0] == "Invalid"
