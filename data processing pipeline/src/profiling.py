"""Coverage and descriptive profiling helpers."""
from __future__ import annotations
import pandas as pd


def coverage_tables(frame: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    d = frame.dropna(subset=["arrival_date"]).copy()
    d["year"] = d.arrival_date.dt.year
    d["month"] = d.arrival_date.dt.to_period("M").astype(str)
    yearly = d.groupby(["commodity", "district", "year"], dropna=False).agg(observation_count=("record_id", "size"), first_date=("arrival_date", "min"), last_date=("arrival_date", "max")).reset_index()
    monthly = d.groupby(["commodity", "district", "market", "month"], dropna=False).agg(observation_count=("record_id", "size"), first_date=("arrival_date", "min"), last_date=("arrival_date", "max")).reset_index()
    missing = frame.loc[frame.isna().any(axis=1)].copy()
    # Report long gaps only as no-record intervals in supplied observations.
    # Without a market reporting calendar they are not confirmed missed reports.
    gap_rows = []
    series_cols = [c for c in ["commodity", "district", "market", "variety", "price_unit"] if c in d]
    for key, group in d.sort_values("arrival_date").groupby(series_cols, dropna=False, sort=False):
        dates = group.arrival_date.drop_duplicates().sort_values()
        for previous, current in zip(dates, dates.iloc[1:]):
            days = (current - previous).days
            if days > 30:
                key_values = key if isinstance(key, tuple) else (key,)
                gap_rows.append({**dict(zip(series_cols, key_values)), "issue_type": "long_no_record_interval", "gap_start_after": previous,
                                 "gap_end_before": current, "gap_days": days,
                                 "interpretation": "No record in supplied files; not confirmed missing reporting."})
    if gap_rows:
        missing = pd.concat([missing, pd.DataFrame(gap_rows)], ignore_index=True, sort=False)
    return yearly, monthly, missing


def price_statistics(frame: pd.DataFrame) -> pd.DataFrame:
    return frame.groupby(["commodity", "district", "market", "variety", "price_unit"], dropna=False).modal_price.agg(observation_count="count", mean="mean", median="median", std="std", minimum="min", maximum="max").reset_index()
