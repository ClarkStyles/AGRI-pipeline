from pathlib import Path
import pandas as pd

from src.pipeline import run_managed_pipeline, run_pipeline
from src.standardization import standardize
from src.anomaly_detection import detect_anomalies


def _project(root: Path) -> Path:
    raw = root / "raw"
    raw.mkdir()
    (root / "config").mkdir()
    (root / "config/settings.yaml").write_text(
        "config_version: multi-test\nstate: Assam\ncolumns:\n  source_unit: [price unit]\n"
        "legacy_commodity_master_files: {Potato: assam_potato_master.csv}\n"
        "legacy_commodity_report_files: {Potato: assam_potato_data_quality_report.xlsx}\n"
        "validation:\n  commodity_thresholds:\n    Onion: {unit: INR/kg, max_price: 9}\n"
        "anomaly: {scale_ratio_threshold: 50}\n", encoding="utf-8")
    pd.DataFrame([
        {"original_commodity_name": "Potato", "standard_commodity_name": "Potato", "source_unit": "INR/kg", "standard_unit": "INR/kg", "conversion_factor": "1", "mapping_status": "approved", "notes": "explicit synthetic test unit"},
        {"original_commodity_name": "Onion", "standard_commodity_name": "Onion", "source_unit": "INR/quintal", "standard_unit": "INR/kg", "conversion_factor": "0.01", "mapping_status": "approved", "notes": "synthetic conversion test"},
        {"original_commodity_name": "Tomato", "standard_commodity_name": "Tomato", "source_unit": "", "standard_unit": "", "conversion_factor": "", "mapping_status": "pending", "notes": "unit unresolved"},
    ]).to_csv(root / "config/commodity_mapping.csv", index=False)
    pd.DataFrame(columns=["original_market_name", "standard_market_name", "district", "mapping_status", "notes", "commodity"]).to_csv(root / "config/market_mapping.csv", index=False)
    pd.DataFrame([
        {"original_variety_name": "Common", "standard_variety_name": "Potato Common", "commodity": "Potato", "mapping_status": "approved", "notes": "scoped"},
        {"original_variety_name": "Common", "standard_variety_name": "Onion Common", "commodity": "Onion", "mapping_status": "approved", "notes": "scoped"},
    ]).to_csv(root / "config/variety_mapping.csv", index=False)
    return raw


def test_potato_onion_tomato_units_mappings_and_masters(tmp_path):
    raw = _project(tmp_path)
    rows = [
        ["2025-01-01", "Assam", "Kamrup", "Central Market", "Potato", "Common", 80, 120, 100, "INR/kg"],
        ["2025-01-01", "Assam", "Kamrup", "Central Market", "Onion", "Common", 800, 1200, 1000, "INR/quintal"],
        ["2025-01-01", "Assam", "Kamrup", "Central Market", "Tomato", "Common", 50, 70, 60, "INR/kg"],
    ]
    pd.DataFrame(rows, columns=["Arrival_Date", "State", "District", "Market", "Commodity", "Variety", "Min_Price", "Max_Price", "Modal_Price", "Price Unit"]).to_csv(raw / "multi.csv", index=False)
    result = run_managed_pipeline(tmp_path, raw, "full")
    master = pd.read_csv(tmp_path / "data/processed/agricultural_market_master.csv")
    assert len(master) == 3
    assert master.logical_observation_key.nunique() == 3
    onion = master.loc[master.commodity.eq("Onion")].iloc[0]
    potato = master.loc[master.commodity.eq("Potato")].iloc[0]
    tomato = master.loc[master.commodity.eq("Tomato")].iloc[0]
    assert onion.modal_price == 10 and onion.modal_price_source == 1000
    assert onion.source_unit == "INR/quintal" and onion.price_unit == "INR/kg"
    assert potato.modal_price == 100 and potato.modal_price_source == 100
    assert tomato.modal_price == 60 and tomato.commodity_mapping_status == "UNAPPROVED"
    assert tomato.unit_conversion_status != "CONVERTED"
    assert potato.variety == "Potato Common" and onion.variety == "Onion Common"
    for slug in ("potato", "onion", "tomato"):
        assert (tmp_path / f"data/processed/commodities/{slug}_master.csv").exists()
    assert (tmp_path / "data/processed/assam_potato_master.csv").exists()
    workbook = pd.ExcelFile(tmp_path / "reports/data_quality/assam_agricultural_data_quality_report.xlsx")
    assert "Commodity_Summary" in workbook.sheet_names
    assert len(pd.read_excel(workbook, sheet_name="Commodity_Summary")) == 3
    assert result["master_record_count_after"] == 3
    run_pipeline(tmp_path, report_only=True)
    report_stats = pd.read_excel(tmp_path / "reports/data_quality/assam_agricultural_data_quality_report.xlsx", sheet_name="Price_Statistics")
    # The synthetic one-row Onion observation is Needs Review under the configured
    # threshold and is kept in its separate sheet under the default exclude policy.
    assert not report_stats.commodity.eq("Onion").any()
    review = pd.read_excel(tmp_path / "reports/data_quality/assam_agricultural_data_quality_report.xlsx", sheet_name="Needs_Review_Records")
    assert review.loc[review.commodity.eq("Onion"), "modal_price"].iloc[0] == 10


def test_unapproved_and_unknown_units_are_never_converted(tmp_path):
    config = tmp_path / "config"
    config.mkdir()
    pd.DataFrame([{"original_commodity_name": "Cabbage", "standard_commodity_name": "Cabbage", "source_unit": "INR/quintal", "standard_unit": "INR/kg", "conversion_factor": "0.01", "mapping_status": "pending", "notes": "not approved"}]).to_csv(config / "commodity_mapping.csv", index=False)
    pd.DataFrame(columns=["original_market_name", "standard_market_name", "district", "mapping_status", "notes"]).to_csv(config / "market_mapping.csv", index=False)
    pd.DataFrame(columns=["original_variety_name", "standard_variety_name", "commodity", "mapping_status", "notes"]).to_csv(config / "variety_mapping.csv", index=False)
    frame = pd.DataFrame({"arrival_date": ["2025-01-01"], "district_original": ["D"], "market_original": ["M"], "commodity_original": ["Cabbage"], "variety_original": ["V"], "min_price": [100], "max_price": [200], "modal_price": [150], "source_unit_original": [""]})
    out, _, _ = standardize(frame, config)
    assert out.loc[0, "modal_price"] == 150
    assert out.loc[0, "price_unit"] == "UNKNOWN"
    assert out.loc[0, "commodity_mapping_status"] == "UNAPPROVED"


def test_verified_shared_unit_conversion_is_uniform_and_preserves_source_values(tmp_path):
    config = tmp_path / "config"
    config.mkdir()
    pd.DataFrame(columns=["original_commodity_name", "standard_commodity_name", "source_unit", "standard_unit", "conversion_factor", "mapping_status", "notes"]).to_csv(config / "commodity_mapping.csv", index=False)
    pd.DataFrame(columns=["original_market_name", "standard_market_name", "district", "mapping_status", "notes"]).to_csv(config / "market_mapping.csv", index=False)
    pd.DataFrame(columns=["original_variety_name", "standard_variety_name", "commodity", "mapping_status", "notes"]).to_csv(config / "variety_mapping.csv", index=False)
    frame = pd.DataFrame({"arrival_date": ["2025-01-01", "2025-01-01"], "district_original": ["D", "D"], "market_original": ["M", "M"], "commodity_original": ["Onion", "Tomato"], "variety_original": ["V", "V"], "min_price": [1000, 2000], "max_price": [3000, 4000], "modal_price": [2000, 3000], "min_price_source": [1000, 2000], "max_price_source": [3000, 4000], "modal_price_source": [2000, 3000], "source_unit_original": ["", ""]})
    unit_config = {"source_unit": "INR/quintal", "standard_unit": "INR/kg", "conversion_factor": 0.01, "verification_status": "verified"}
    out, _, _ = standardize(frame, config, unit_config)
    assert list(out.modal_price) == [20, 30]
    assert list(out.modal_price_source) == [2000, 3000]
    assert set(out.source_unit) == {"INR/quintal"}
    assert set(out.unit_conversion_status) == {"CONVERTED_COMMON_CONFIGURATION"}
    retained, _, _ = standardize(frame, config, {"source_unit": "INR/quintal", "standard_unit": "INR/quintal", "conversion_factor": 1, "verification_status": "verified"})
    assert list(retained.modal_price) == [2000, 3000]
    assert set(retained.unit_conversion_status) == {"VERIFIED_SOURCE_UNIT_RETAINED"}


def test_scale_anomalies_flag_10x_and_100x_without_correcting_prices():
    frame = pd.DataFrame({"record_id": ["a", "b", "c"], "source_file": ["s.csv"] * 3, "arrival_date": pd.to_datetime(["2025-01-01", "2025-01-02", "2025-01-03"]), "district": ["D"] * 3, "market": ["M"] * 3, "commodity": ["Onion"] * 3, "variety": ["V"] * 3, "price_unit": ["INR/quintal"] * 3, "modal_price": [100, 1000, 100000], "modal_price_source": [100, 1000, 100000]})
    anomalies = detect_anomalies(frame, {"anomaly": {"scale_change_thresholds": [10, 100], "scale_window": 3}})
    tiers = set(anomalies.detection_method)
    assert "abrupt_10x_scale_change" in tiers
    assert "abrupt_100x_scale_change" in tiers
    assert set(frame.modal_price) == {100, 1000, 100000}


def test_file_manifest_tracks_incremental_scopes_per_commodity(tmp_path):
    raw = _project(tmp_path)
    rows = [
        ["2025-02-01", "Assam", "Kamrup", "Central Market", "Potato", "Common", 80, 120, 100, "INR/kg"],
        ["2025-02-01", "Assam", "Kamrup", "Central Market", "Onion", "Common", 800, 1200, 1000, "INR/quintal"],
        ["2025-02-01", "Assam", "Kamrup", "Central Market", "Tomato", "Common", 50, 70, 60, "INR/kg"],
    ]
    pd.DataFrame(rows, columns=["Arrival_Date", "State", "District", "Market", "Commodity", "Variety", "Min_Price", "Max_Price", "Modal_Price", "Price Unit"]).to_csv(raw / "multi.csv", index=False)
    run_managed_pipeline(tmp_path, raw, "full", commodity="Potato")
    run_managed_pipeline(tmp_path, raw, "incremental", commodity="Onion")
    run_managed_pipeline(tmp_path, raw, "incremental", commodity="Tomato")
    repeated = run_managed_pipeline(tmp_path, raw, "incremental", commodity="Potato")
    master = pd.read_csv(tmp_path / "data/processed/agricultural_market_master.csv")
    manifest = pd.read_csv(tmp_path / "data/metadata/file_manifest.csv")
    assert set(master.commodity) == {"Potato", "Onion", "Tomato"}
    assert repeated["processed_record_count"] == 0
    assert {"potato", "onion", "tomato"}.issubset(set(manifest.commodity_scope))

