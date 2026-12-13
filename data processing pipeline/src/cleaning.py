"""Non-destructive type cleaning and source-value preservation."""
from __future__ import annotations
import pandas as pd
from .schema import PRICE_COLUMNS


def clean_types(frame: pd.DataFrame) -> pd.DataFrame:
    """Parse dates and numeric price fields; unparseable values become missing and are flagged downstream."""
    out = frame.copy()
    out["arrival_date"] = pd.to_datetime(out["arrival_date"], errors="coerce", dayfirst=True)
    for col in PRICE_COLUMNS:
        source_col = f"{col}_source"
        if source_col not in out:
            out[source_col] = out[col]
        out[col] = pd.to_numeric(out[col].astype(str).str.replace(",", "", regex=False).str.strip(), errors="coerce")
    return out
