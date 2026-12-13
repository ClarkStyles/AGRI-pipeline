from pathlib import Path
import pandas as pd
import pytest


@pytest.fixture
def sample_frame():
    return pd.DataFrame({
        "record_id": ["1", "2", "3"],
        "arrival_date": pd.to_datetime(["2024-01-01", "2024-01-02", "2024-01-03"]),
        "state": ["Assam"] * 3,
        "district_original": ["Bongaigaon"] * 3,
        "district": ["Bongaigaon"] * 3,
        "market_original": ["Sample Mandi"] * 3,
        "market": ["Sample Mandi"] * 3,
        "commodity_original": ["Potato"] * 3,
        "commodity": ["Potato"] * 3,
        "variety_original": ["FAQ"] * 3,
        "variety": ["FAQ"] * 3,
        "min_price": [1.2, 1.3, 1.4], "max_price": [1.6, 1.7, 1.8],
        "modal_price": [1.4, 140, 1.6], "price_unit": ["INR/kg"] * 3,
        "source_file": ["synthetic.csv"] * 3, "source_record_id": ["2", "3", "4"],
        "validation_status": ["Valid"] * 3, "validation_flags": [""] * 3,
    })
