"""Structural, logical, and duplicate validation without modifying observations."""
from __future__ import annotations
import pandas as pd

KEY = ["arrival_date", "district", "market", "commodity", "variety"]


def validate(frame: pd.DataFrame, settings: dict) -> tuple[pd.DataFrame, pd.DataFrame]:
    out = frame.copy()
    flags: list[list[str]] = [[] for _ in range(len(out))]
    def add(mask: pd.Series, flag: str) -> None:
        for pos in range(len(out)):
            if bool(mask.iloc[pos]):
                flags[pos].append(flag)
    add(out.arrival_date.isna(), "missing_or_invalid_arrival_date")
    for col in ("district", "market", "commodity", "variety"):
        add(out[col].isna() | out[col].astype(str).str.strip().eq(""), f"missing_{col}")
    for col in ("min_price", "max_price", "modal_price"):
        add(out[col].isna(), f"missing_or_invalid_{col}")
        add(out[col].lt(0), f"negative_{col}")
        add(out[col].eq(0), f"zero_{col}")
    add(out.min_price.notna() & out.max_price.notna() & out.min_price.gt(out.max_price), "min_price_exceeds_max_price")
    add(out.modal_price.notna() & out.min_price.notna() & out.max_price.notna() & ((out.modal_price < out.min_price) | (out.modal_price > out.max_price)), "modal_outside_min_max")
    rules = settings.get("validation", {})
    commodity_rules = rules.get("commodity_thresholds", {})
    threshold_lookup = {" ".join(str(k).casefold().split()): v for k, v in commodity_rules.items()}
    for pos, (_, row) in enumerate(out.iterrows()):
        commodity_key = " ".join(str(row.get("commodity", "")).casefold().split())
        thresholds = threshold_lookup.get(commodity_key, {})
        if not thresholds:
            continue
        threshold_unit = str(thresholds.get("unit", ""))
        row_unit = str(row.get("price_unit", ""))
        if not threshold_unit or threshold_unit.casefold() != row_unit.casefold():
            continue
        minimum = thresholds.get("min_price")
        maximum = thresholds.get("max_price")
        if minimum not in (None, "") and pd.notna(row.modal_price) and row.modal_price < float(minimum):
            flags[pos].append("extremely_low_price_review")
        if maximum not in (None, "") and pd.notna(row.modal_price) and row.modal_price > float(maximum):
            flags[pos].append("extremely_high_price_review")
    out["validation_flags"] = [";".join(x) for x in flags]
    out["validation_status"] = ["Invalid" if any(f.startswith(("missing", "negative", "min_price_exceeds")) for f in row) else ("Needs Review" if row else "Valid") for row in flags]
    duplicate_key = [c for c in KEY if c in out]
    key_dups = out.duplicated(duplicate_key, keep=False)
    out.loc[key_dups, "validation_flags"] = out.loc[key_dups, "validation_flags"].map(lambda s: (s + ";" if s else "") + "potential_duplicate_observation")
    out.loc[key_dups & out.validation_status.eq("Valid"), "validation_status"] = "Needs Review"
    exact_fields = [c for c in ["arrival_date", "state", "district_original", "market_original", "commodity_original", "variety_original", "min_price", "max_price", "modal_price"] if c in out]
    exact_dups = out.duplicated(subset=exact_fields, keep=False)
    out.loc[exact_dups, "validation_flags"] = out.loc[exact_dups, "validation_flags"].map(lambda s: (s + ";" if s else "") + "exact_duplicate_row")
    out.loc[exact_dups & out.validation_status.eq("Valid"), "validation_status"] = "Needs Review"
    duplicates = out.loc[key_dups | exact_dups].copy()
    return out, duplicates
