from pathlib import Path

import pandas as pd

from src.anomaly_approvals import apply_anomaly_approvals, merge_anomaly_approvals
from src.pipeline import run_managed_pipeline
from src.profiling import prepare_analytical_data


HEADERS = ["Arrival_Date", "State", "District", "Market", "Commodity", "Variety",
           "Min_Price", "Max_Price", "Modal_Price"]
APPROVAL_COLUMNS = ["source_csv_file", "row_number", "record_id", "anomaly_type", "status"]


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
    return pd.read_csv(root / "data/processed/agricultural_market_master.csv")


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
    high_decisions = approvals.loc[approvals.record_id.eq(high_id)]
    assert set(high_decisions.row_number.astype(int)) == {9}  # Header is row 1.
    assert approvals.loc[approvals.record_id.eq(high_id), "anomaly_type"].nunique() >= 1
    pending_trusted, *_ = prepare_analytical_data(_master(root))
    assert high_id not in set(pending_trusted.record_id)

    approvals.loc[approvals.record_id.eq(high_id), "status"] = "Approved"
    approvals.to_csv(approvals_path, index=False)
    run_managed_pipeline(root, raw, "incremental")
    incremental_approvals = pd.read_csv(approvals_path)
    assert set(incremental_approvals.loc[incremental_approvals.record_id.eq(high_id), "status"]) == {"Approved"}
    assert set(incremental_approvals.loc[incremental_approvals.record_id.eq(high_id), "row_number"]) == {9}
    approved_row = _master(root).loc[lambda data: data.record_id.eq(high_id)].iloc[0]
    assert approved_row.validation_status == "Valid"
    assert "statistical_anomaly" in approved_row.validation_flags
    approved_trusted, *_ = prepare_analytical_data(_master(root))
    assert high_id in set(approved_trusted.record_id)

    # Insert a raw record before the anomaly. Row numbering must follow the
    # original source CSV while the logical record ID and decision stay stable.
    rows = _price_rows()
    rows.insert(0, ["2025-02-01", "Assam", "Kamrup", "Mandi A", "Potato", "FAQ", 1, 2000, 10])
    pd.DataFrame(rows, columns=HEADERS).to_csv(raw / "prices.csv", index=False)
    run_managed_pipeline(root, raw, "full")
    rebuilt_approvals = pd.read_csv(approvals_path)
    assert set(rebuilt_approvals.loc[rebuilt_approvals.record_id.eq(high_id), "status"]) == {"Approved"}
    assert set(rebuilt_approvals.loc[rebuilt_approvals.record_id.eq(high_id), "row_number"]) == {10}
    assert not rebuilt_approvals.duplicated(["record_id", "anomaly_type"]).any()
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
    assert set(approvals.loc[approvals.record_id.eq(high_id), "row_number"]) == {9}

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


def test_saved_stale_decisions_apply_when_anomaly_is_not_redetected():
    frame = pd.DataFrame([
        {"record_id": "pending", "validation_status": "Valid", "validation_flags": ""},
        {"record_id": "rejected", "validation_status": "Valid", "validation_flags": ""},
        {"record_id": "approved", "validation_status": "Needs Review", "validation_flags": "statistical_anomaly"},
        {"record_id": "invalid", "validation_status": "Invalid", "validation_flags": "price_out_of_range"},
    ])
    approvals = pd.DataFrame([
        {"record_id": "pending", "anomaly_type": "IQR outlier", "status": "Pending"},
        {"record_id": "rejected", "anomaly_type": "Rolling MAD outlier", "status": "Rejected"},
        {"record_id": "approved", "anomaly_type": "IQR outlier", "status": "Approved"},
    ])

    result = apply_anomaly_approvals(frame, pd.DataFrame(), approvals).set_index("record_id")

    assert result.loc["pending", "validation_status"] == "Needs Review"
    assert result.loc["rejected", "validation_status"] == "Needs Review"
    assert "statistical_anomaly" in result.loc["pending", "validation_flags"]
    assert "statistical_anomaly" in result.loc["rejected", "validation_flags"]
    assert result.loc["approved", "validation_status"] == "Valid"
    assert result.loc["approved", "validation_flags"] == "statistical_anomaly"
    assert result.loc["invalid", "validation_status"] == "Invalid"


def test_ambiguous_source_rows_are_left_blank_and_flagged(caplog):
    existing = pd.DataFrame([{
        "source_csv_file": "prices.csv", "row_number": 7, "record_id": "obs_stable",
        "anomaly_type": "IQR outlier", "status": "Approved",
    }])
    anomalies = pd.DataFrame([{
        "source_file": "prices.csv", "record_id": "obs_stable",
        "anomaly_type": "modal_price_statistical_outlier", "detection_method": "IQR",
    }])
    provenance = pd.DataFrame([
        {"record_id": "obs_stable", "source_filename": "prices.csv", "source_path": "raw/prices.csv", "source_file_hash": "active", "source_row_number": 7},
        {"record_id": "obs_stable", "source_filename": "prices.csv", "source_path": "raw/prices.csv", "source_file_hash": "active", "source_row_number": 8},
    ])
    current_files = pd.DataFrame([{"source_filename": "prices.csv", "source_path": "raw/prices.csv", "file_hash": "active"}])
    with caplog.at_level("WARNING"):
        approvals = merge_anomaly_approvals(existing, anomalies, provenance, current_files)
    assert list(approvals.columns) == APPROVAL_COLUMNS
    assert approvals.loc[0, "row_number"] == ""
    assert approvals.loc[0, "status"] == "Approved"
    assert "for investigation" in caplog.text
