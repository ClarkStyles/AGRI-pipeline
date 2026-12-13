import pandas as pd
from src.standardization import standardize


def test_only_approved_mapping_applies(tmp_path):
    pd.DataFrame([{"original_market_name": "Pamohi(Garchuk)", "standard_market_name": "Pamohi", "district": "Kamrup", "mapping_status": "approved", "notes": "verified"}, {"original_market_name": "Other", "standard_market_name": "Other Standard", "district": "Kamrup", "mapping_status": "pending", "notes": ""}]).to_csv(tmp_path / "market_mapping.csv", index=False)
    pd.DataFrame([{"original_variety_name": "F.A.Q.", "standard_variety_name": "FAQ", "commodity": "Potato", "mapping_status": "pending", "notes": ""}]).to_csv(tmp_path / "variety_mapping.csv", index=False)
    frame = pd.DataFrame({"market_original": [" pamohi(garchuk) ", "Other"], "district_original": ["X", "X"], "commodity_original": ["Potato"]*2, "variety_original": ["F.A.Q."]*2})
    out, unmapped_m, unmapped_v = standardize(frame, tmp_path)
    assert out.market.tolist() == ["Pamohi", "Other"]
    assert out.district.tolist() == ["Kamrup", "X"]
    assert len(unmapped_m) == 1 and len(unmapped_v) == 2 or len(unmapped_v) == 1
    assert out.variety.tolist() == ["F.A.Q.", "F.A.Q."]
