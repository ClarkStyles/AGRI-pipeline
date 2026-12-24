import pandas as pd
from src.pipeline import run_pipeline


def test_end_to_end_preserves_row_count_and_writes_outputs(tmp_path):
    for name in ["data/raw", "config"]:
        (tmp_path / name).mkdir(parents=True, exist_ok=True)
    source = pd.DataFrame({"Arrival_Date": ["2024-01-01", "2024-01-02"], "District": ["Bongaigaon"]*2, "Market": ["Test Mandi"]*2,
                           "Commodity": ["Potato"]*2, "Variety": ["FAQ"]*2, "Min_Price": [1.3, 130], "Max_Price": [1.6, 160], "Modal_Price": [1.5, 150]})
    source.to_csv(tmp_path / "data/raw/sample.csv", index=False)
    (tmp_path / "config/settings.yaml").write_text("config_version: test\nstate: Assam\nprice_unit: INR/kg\ncolumns: {}\nanomaly:\n  scale_ratio_threshold: 50\n", encoding="utf-8")
    pd.DataFrame(columns=["original_market_name", "standard_market_name", "district", "mapping_status", "notes"]).to_csv(tmp_path / "config/market_mapping.csv", index=False)
    pd.DataFrame(columns=["original_variety_name", "standard_variety_name", "commodity", "mapping_status", "notes"]).to_csv(tmp_path / "config/variety_mapping.csv", index=False)
    result = run_pipeline(tmp_path)
    output = pd.read_csv(tmp_path / "data/processed/agricultural_market_master.csv")
    assert result["input_records"] == len(output) == 2
    assert result["anomalies"] >= 1
    assert (tmp_path / "reports/data_quality/assam_agricultural_data_quality_report.xlsx").exists()
    assert output.district_original.tolist() == ["Bongaigaon"] * 2
