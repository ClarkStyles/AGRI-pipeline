import pandas as pd
from src.cleaning import clean_types


def test_date_and_numeric_parsing():
    frame = pd.DataFrame({"arrival_date": ["31/12/2024"], "min_price": ["1,200"], "max_price": ["bad"], "modal_price": ["1.5"]})
    out = clean_types(frame)
    assert out.arrival_date.iloc[0] == pd.Timestamp("2024-12-31")
    assert out.min_price.iloc[0] == 1200
    assert pd.isna(out.max_price.iloc[0])
