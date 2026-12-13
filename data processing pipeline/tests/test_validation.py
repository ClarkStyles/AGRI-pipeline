import pandas as pd
from src.validation import validate


def base():
    return pd.DataFrame({"record_id": ["1", "2"], "arrival_date": pd.to_datetime(["2024-01-01"]*2), "district": ["Kamrup"]*2, "market": ["X"]*2, "commodity": ["Potato"]*2, "variety": ["FAQ"]*2, "min_price": [9.5, -1], "max_price": [0, 2], "modal_price": [10, 1]})


def test_negative_and_min_max_logic():
    out, _ = validate(base(), {})
    assert "min_price_exceeds_max_price" in out.loc[0, "validation_flags"]
    assert out.loc[0, "validation_status"] == "Invalid"
    assert "negative_min_price" in out.loc[1, "validation_flags"]


def test_potential_duplicate_key_flag():
    out, duplicates = validate(base(), {})
    assert len(duplicates) == 2
    assert out.validation_flags.str.contains("potential_duplicate_observation").all()
