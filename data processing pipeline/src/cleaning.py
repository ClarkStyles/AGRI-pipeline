"""Non-destructive type cleaning and source-value preservation."""
from __future__ import annotations
import pandas as pd
from .schema import PRICE_COLUMNS


def clean_types(frame: pd.DataFrame) -> pd.DataFrame:
    """Parse dates and numeric price fields; unparseable values become missing and are flagged downstream."""
    out = frame.copy()
    # AGMARKNET exports in this directory use both dashed and slashed date
    # strings. Parse each value's format instead of letting pandas infer one
    # format from the first file and turn dates from other files into NaT.
    out["arrival_date"] = pd.to_datetime(out["arrival_date"], errors="coerce", dayfirst=True, format="mixed")
    for col in PRICE_COLUMNS:
        source_col = f"{col}_source"
        if source_col not in out:
            out[source_col] = out[col]
        out[col] = pd.to_numeric(out[col].astype(str).str.replace(",", "", regex=False).str.strip(), errors="coerce")
    return out
