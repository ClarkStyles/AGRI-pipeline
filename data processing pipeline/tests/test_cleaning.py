import pandas as pd
from src.cleaning import clean_types


def test_date_and_numeric_parsing():
    frame = pd.DataFrame({"arrival_date": ["31/12/2024"], "min_price": ["1,200"], "max_price": ["bad"], "modal_price": ["1.5"]})
    out = clean_types(frame)
    assert out.arrival_date.iloc[0] == pd.Timestamp("2024-12-31")
    assert out.min_price.iloc[0] == 1200
    assert pd.isna(out.max_price.iloc[0])


def test_mixed_source_date_formats_parse_together():
    frame = pd.DataFrame({"arrival_date": ["12-01-2015", "25/09/2015"], "min_price": [1, 2], "max_price": [3, 4], "modal_price": [2, 3]})
    out = clean_types(frame)
    assert out.arrival_date.tolist() == [pd.Timestamp("2015-01-12"), pd.Timestamp("2015-09-25")]
