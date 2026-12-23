import pandas as pd
import pytest
from src.ingestion import discover_files, read_source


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


def test_amiu_workbook_sheet_headers_units_and_source_rows(tmp_path):
    path = tmp_path / "amiu-potato.xlsx"
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame({"unrelated": ["skip"]}).to_excel(writer, sheet_name="Notes", index=False)
        pd.DataFrame({
            "MarketDate": ["01/02/2024"], "DistrictName": ["Barpeta"], "RMCMarketName": ["RMC"],
            "MarketName": ["Market X"], "CommodityGroupName": ["Vegetables"], "CommodityTypeName": ["Potato(Jalander)"],
            "CommodityVarietyName": ["Jyoti"], "MinAmt": [100], "MaxAmt": [200], "ModalAmt": [150],
            "ArrivalQty": [12], "UnitName": ["Quintal"], "Remarks": ["report note"],
        }).to_excel(writer, sheet_name="VwCommodityTransaction", index=False)
    frame = read_source(path, {})
    assert frame.loc[0, "commodity_original"] == "Potato(Jalander)"
    assert frame.loc[0, "variety_original"] == "Jyoti"
    assert frame.loc[0, "source_name"] == "AMIU"
    assert frame.loc[0, "source_file"] == path.name
    assert frame.loc[0, "source_row_number"] == 2  # Excel header is row 1.
    assert frame.loc[0, "source_unit_original"] == "Quintal"
    assert frame.loc[0, "arrival_unit_original"] == "Quintal"
    assert frame.loc[0, "arrival_quantity"] == 12
    assert frame.loc[0, "modal_price"] == 150


def test_discovery_keeps_csv_and_finds_xlsx(tmp_path):
    (tmp_path / "prices.csv").write_text("x\n1\n", encoding="utf-8")
    (tmp_path / "amiu.xlsx").touch()
    assert [p.suffix for p in discover_files(tmp_path)] == [".xlsx", ".csv"]
