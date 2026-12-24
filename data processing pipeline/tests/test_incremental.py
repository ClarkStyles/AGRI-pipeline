import json
from pathlib import Path

import pandas as pd
import pytest

from src.incremental import reconcile, scan_manifest, file_sha256
from src.pipeline import run_managed_pipeline


HEADERS = ["Arrival_Date", "State", "District", "Market", "Commodity", "Variety", "Min_Price", "Max_Price", "Modal_Price"]


def _project(tmp_path: Path) -> tuple[Path, Path]:
    root = tmp_path
    raw = root / "raw"
    raw.mkdir()
    (root / "config").mkdir()
    (root / "config/settings.yaml").write_text("config_version: test\nstate: Assam\nprice_unit: INR/kg\ncolumns: {}\nanomaly: {scale_ratio_threshold: 50}\n", encoding="utf-8")
    pd.DataFrame(columns=["original_market_name", "standard_market_name", "district", "mapping_status", "notes"]).to_csv(root / "config/market_mapping.csv", index=False)
    pd.DataFrame(columns=["original_variety_name", "standard_variety_name", "commodity", "mapping_status", "notes"]).to_csv(root / "config/variety_mapping.csv", index=False)
    return root, raw


def _write(path: Path, rows: list[list[object]]) -> None:
    pd.DataFrame(rows, columns=HEADERS).to_csv(path, index=False)


def _row(date="2025-01-01", market="Mandi A", district="Barpeta", variety="FAQ", minimum=10, maximum=14, modal=12):
    return [date, "Assam", district, market, "Potato", variety, minimum, maximum, modal]


def test_incremental_repeat_is_idempotent_and_tracks_provenance(tmp_path):
    root, raw = _project(tmp_path)
    _write(raw / "first.csv", [_row(), _row("2025-01-02")])
    first = run_managed_pipeline(root, raw, "full", commodity="Potato")
    second = run_managed_pipeline(root, raw, "incremental", commodity="Potato")
    assert first["master_record_count_after"] == 2
    assert second["input_record_count"] == 2
    assert second["processed_record_count"] == 0
    assert second["master_record_count_after"] == 2
    assert second["unchanged_files"] == 1
    sources = pd.read_csv(root / "data/metadata/observation_sources.csv")
    assert len(sources) == 2
    assert sources.source_row_number.tolist() == [2, 3]


def test_full_pipeline_consolidates_amiu_xlsx_and_agmarknet_csv(tmp_path):
    root, raw = _project(tmp_path)
    _write(raw / "market_prices.csv", [_row()])
    workbook = raw / "amiu-potato.xlsx"
    with pd.ExcelWriter(workbook, engine="openpyxl") as writer:
        pd.DataFrame({"info": ["not the report"]}).to_excel(writer, sheet_name="Notes", index=False)
        pd.DataFrame({
            "MarketDate": ["02/01/2025"], "DistrictName": ["Barpeta"], "RMCMarketName": ["Barpeta RMC"],
            "MarketName": ["Market A"], "CommodityGroupName": ["Vegetables"], "CommodityTypeName": ["Potato(Jalander)"],
            "CommodityVarietyName": ["Jyoti"], "MinAmt": [100], "MaxAmt": [200], "ModalAmt": [150],
            "ArrivalQty": [12], "UnitName": ["Quintal"], "Remarks": [""],
        }).to_excel(writer, sheet_name="VwCommodityTransaction", index=False)
    result = run_managed_pipeline(root, raw, "full")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    assert result["input_record_count"] == 2
    assert len(master) == 2
    amiu = master.loc[master.source_name.eq("AMIU")].iloc[0]
    assert amiu.source_file == workbook.name
    assert amiu.source_row_number == 2
    assert amiu.commodity_original == "Potato(Jalander)"
    assert amiu.variety_original == "Jyoti"
    assert amiu.source_unit_original == "Quintal"
    assert amiu.arrival_unit_original == "Quintal"
    assert amiu.modal_price_source == 150
    assert amiu.modal_price == 150
    assert set(master.source_name) == {"AMIU", "AGMARKNET"}
    second = run_managed_pipeline(root, raw, "full")
    repeated = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    assert second["master_record_count_after"] == 2
    assert len(repeated) == 2
    assert repeated.source_name.notna().all()
    assert repeated.source_row_number.notna().all()


def test_same_rows_in_differently_named_files_are_exact_duplicates(tmp_path):
    root, raw = _project(tmp_path)
    rows = [_row(), _row("2025-01-02")]
    _write(raw / "copy1.csv", rows)
    _write(raw / "copy2.csv", rows)
    result = run_managed_pipeline(root, raw, "full")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    sources = pd.read_csv(root / "data/metadata/observation_sources.csv")
    assert len(master) == 2
    assert result["exact_duplicate_count"] == 2
    assert sources.source_filename.nunique() == 2


def test_new_market_district_variety_and_dates_are_appended(tmp_path):
    root, raw = _project(tmp_path)
    _write(raw / "base.csv", [_row()])
    run_managed_pipeline(root, raw, "full")
    _write(raw / "additions.csv", [_row("2025-01-02", "Mandi B", "Nalbari", "Local", 11, 15, 13)])
    result = run_managed_pipeline(root, raw, "incremental")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    assert result["new_observation_count"] == 1
    assert len(master) == 2
    assert {"Mandi A", "Mandi B"} == set(master.market)


def test_partially_overlapping_file_adds_only_new_observation(tmp_path):
    root, raw = _project(tmp_path)
    overlap = _row("2025-01-02")
    _write(raw / "original.csv", [_row(), overlap])
    run_managed_pipeline(root, raw, "full")
    _write(raw / "followup.csv", [overlap, _row("2025-01-03")])
    result = run_managed_pipeline(root, raw, "incremental")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    assert result["new_observation_count"] == 1
    assert result["exact_duplicate_count"] == 1
    assert len(master) == 3
    assert len(pd.read_csv(root / "data/metadata/observation_sources.csv")) == 4


def test_modified_file_creates_conflict_and_preserves_master_prices(tmp_path):
    root, raw = _project(tmp_path)
    path = raw / "history.csv"
    _write(path, [_row()])
    run_managed_pipeline(root, raw, "full")
    _write(path, [_row(minimum=11, maximum=15, modal=13)])
    result = run_managed_pipeline(root, raw, "incremental")
    run_managed_pipeline(root, raw, "full")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    conflicts = pd.read_csv(root / "data/review/observation_conflicts.csv")
    general_master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    assert result["modified_files"] == 1
    assert result["conflicting_observation_count"] == 1
    assert sorted(master.modal_price.tolist()) == [12, 13]
    assert master.record_id.astype(str).str.startswith("conflict_").sum() == 1
    assert master.loc[master.record_id.astype(str).str.startswith("conflict_"), "validation_status"].iloc[0] == "Needs Review"
    assert master.loc[master.record_id.astype(str).str.startswith("conflict_"), "ml_eligible"].eq(False).all()
    assert len(general_master) == 2
    assert general_master.record_id.astype(str).str.startswith("conflict_").sum() == 1
    assert conflicts.loc[0, "incoming_modal_price"] == 13
    assert conflicts.loc[0, "resolution_status"] == "Pending"


def test_explicit_resolution_survives_full_rebuild_and_is_audited(tmp_path):
    root, raw = _project(tmp_path)
    path = raw / "history.csv"
    _write(path, [_row()])
    run_managed_pipeline(root, raw, "full")
    _write(path, [_row(minimum=11, maximum=15, modal=13)])
    run_managed_pipeline(root, raw, "incremental")
    conflicts = pd.read_csv(root / "data/review/observation_conflicts.csv")
    cid = conflicts.loc[0, "conflict_id"]
    resolutions = pd.read_csv(root / "data/metadata/conflict_resolutions.csv")
    resolutions["resolution_notes"] = resolutions["resolution_notes"].astype(str)
    resolutions.loc[resolutions.conflict_id.eq(cid), "resolution_status"] = "Verified Incoming"
    resolutions.loc[resolutions.conflict_id.eq(cid), "resolution_notes"] = "Verified against AGMARKNET"
    resolutions.to_csv(root / "data/metadata/conflict_resolutions.csv", index=False)
    run_managed_pipeline(root, raw, "full")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    audit = pd.read_csv(root / "data/metadata/conflict_resolution_audit.csv")
    assert master.modal_price.tolist() == [13]
    assert audit.iloc[-1].resolution_status == "Verified Incoming"
    assert bool(audit.iloc[-1].applied_to_master)


def test_failed_new_file_does_not_replace_previous_master(tmp_path):
    root, raw = _project(tmp_path)
    _write(raw / "valid.csv", [_row()])
    run_managed_pipeline(root, raw, "full")
    master_path = root / "data/processed/agricultural_market_master.csv"
    original = master_path.read_bytes()
    pd.DataFrame({"not_a_source_column": ["bad"]}).to_csv(raw / "malformed.csv", index=False)
    with pytest.raises(ValueError, match="essential columns"):
        run_managed_pipeline(root, raw, "incremental")
    assert master_path.read_bytes() == original


def test_full_rebuild_keeps_history_when_source_file_disappears(tmp_path):
    root, raw = _project(tmp_path)
    _write(raw / "kept.csv", [_row()])
    _write(raw / "removed.csv", [_row("2025-01-02")])
    run_managed_pipeline(root, raw, "full")
    (raw / "removed.csv").unlink()
    run_managed_pipeline(root, raw, "full")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    assert len(master) == 2


def test_previously_seen_content_returning_to_path_is_modified(tmp_path):
    path = tmp_path / "file.csv"
    path.write_text("one", encoding="utf-8")
    first_hash = file_sha256(path)
    path.write_text("two", encoding="utf-8")
    second_hash = file_sha256(path)
    manifest = pd.DataFrame([
        {"source_path": str(path.resolve()), "file_hash": first_hash},
        {"source_path": str(path.resolve()), "file_hash": second_hash},
    ])
    path.write_text("one", encoding="utf-8")
    inventory, status = scan_manifest([path], manifest)
    assert status[str(path.resolve())] == "modified"


def test_missing_key_goes_to_potential_review_and_invalid_values_remain(tmp_path):
    root, raw = _project(tmp_path)
    row = _row()
    row[3] = ""
    _write(raw / "incomplete.csv", [row, _row("2025-01-02", minimum=20, maximum=0, modal=25)])
    result = run_managed_pipeline(root, raw, "full")
    master = pd.read_csv(root / "data/processed/agricultural_market_master.csv")
    assert result["potential_duplicate_count"] == 1
    assert result["master_record_count_after"] == 2
    assert pd.read_csv(root / "data/review/potential_duplicates.csv").shape[0] == 1
    assert master.max_price.eq(0).sum() == 1
    assert master.potential_duplicate_id.notna().sum() == 1
    assert not master.ml_eligible.any()
    repeated = run_managed_pipeline(root, raw, "incremental")
    assert repeated["master_record_count_after"] == 2
    assert pd.read_csv(root / "data/processed/agricultural_market_master.csv").potential_duplicate_id.notna().sum() == 1


def test_explicit_resolution_can_select_verified_incoming_record():
    old = pd.DataFrame([{"record_id": "old", "arrival_date": "2025-01-01", "state": "Assam", "district": "Barpeta", "market": "Mandi A", "commodity": "Potato", "variety": "FAQ", "min_price": 10, "max_price": 14, "modal_price": 12, "source_file": "old.csv", "validation_status": "Valid", "validation_flags": ""}])
    incoming = old.copy()
    incoming.loc[0, ["min_price", "max_price", "modal_price", "source_file"]] = [11, 15, 13, "new.csv"]
    key = __import__("src.incremental", fromlist=["observation_key"]).observation_key(old.iloc[0])
    from src.incremental import stable_record_id
    old.loc[0, "record_id"] = stable_record_id(key)
    incoming.loc[0, "record_id"] = "source-row"
    # Derive the stable conflict id using the same public reconciliation result, then submit a decision.
    pending = reconcile(old, incoming, pd.DataFrame(), "run-1")
    cid = pending["conflicts"].iloc[0].conflict_id
    decision = pd.DataFrame([{"conflict_id": cid, "resolution_status": "Verified Incoming", "resolution_notes": "Checked against source portal"}])
    applied = reconcile(old, incoming, pd.DataFrame(), "run-2", decision)
    assert applied["master"].modal_price.iloc[0] == 13

