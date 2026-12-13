import pandas as pd
import pytest
from src.ingestion import read_source


def test_ingestion_maps_common_headers_and_keeps_source(tmp_path):
    path = tmp_path / "kamrup.csv"
    pd.DataFrame({"Arrival_Date": ["01/02/2024"], "District Name": ["Kamrup"], "Market Name": ["Market X"], "Commodity": ["Potato"], "Variety": ["FAQ"], "Minimum Price": ["9.5"], "Maximum Price": ["0"], "Modal Price": ["10"]}).to_csv(path, index=False)
    frame = read_source(path, {})
    assert frame.loc[0, "district_original"] == "Kamrup"
    assert frame.loc[0, "source_file"] == "kamrup.csv"
    assert frame.loc[0, "source_record_id"] == "2"


def test_missing_essential_column_fails_clearly(tmp_path):
    path = tmp_path / "bad.csv"
    pd.DataFrame({"foo": [1]}).to_csv(path, index=False)
    with pytest.raises(ValueError, match="essential columns"):
        read_source(path, {})
