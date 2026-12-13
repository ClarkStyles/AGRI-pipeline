"""Approved-only mapping of market and variety labels."""
from __future__ import annotations
import re
from pathlib import Path
import pandas as pd


def normalize_label(value: object) -> str:
    return re.sub(r"\s+", " ", str(value).strip()).casefold() if pd.notna(value) else ""


def _approved_mapping(path: Path, original_col: str, standard_col: str, extra_cols: list[str]) -> dict[str, dict[str, str]]:
    if not path.exists():
        return {}
    mapping = pd.read_csv(path, dtype=str).fillna("")
    required = [original_col, standard_col, "mapping_status", *extra_cols]
    if any(c not in mapping.columns for c in required):
        raise ValueError(f"Mapping file {path} must contain: {required}")
    result = {}
    for _, row in mapping.iterrows():
        if row["mapping_status"].strip().casefold() == "approved":
            result[normalize_label(row[original_col])] = {c: row[c].strip() for c in [standard_col, *extra_cols]}
    return result


def standardize(frame: pd.DataFrame, config_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    out = frame.copy()
    for field in ("district", "market", "commodity", "variety"):
        original = f"{field}_original"
        if original not in out:
            out[original] = ""
        out[field] = out[original].fillna("").astype(str).str.strip()
    mm = _approved_mapping(config_dir / "market_mapping.csv", "original_market_name", "standard_market_name", ["district"])
    vm = _approved_mapping(config_dir / "variety_mapping.csv", "original_variety_name", "standard_variety_name", ["commodity"])
    out["market_mapping_status"] = "UNMAPPED"
    out["variety_mapping_status"] = "UNMAPPED"
    for idx, row in out.iterrows():
        m = mm.get(normalize_label(row["market_original"]))
        if m:
            out.at[idx, "market"] = m["standard_market_name"]
            if m["district"]:
                out.at[idx, "district"] = m["district"]
            out.at[idx, "market_mapping_status"] = "APPROVED"
        v = vm.get(normalize_label(row["variety_original"]))
        if v:
            out.at[idx, "variety"] = v["standard_variety_name"]
            if v["commodity"]:
                out.at[idx, "commodity"] = v["commodity"]
            out.at[idx, "variety_mapping_status"] = "APPROVED"
    unmapped_m = out.loc[out.market_mapping_status.eq("UNMAPPED"), ["market_original", "district_original"]].drop_duplicates()
    unmapped_v = out.loc[out.variety_mapping_status.eq("UNMAPPED"), ["variety_original", "commodity_original"]].drop_duplicates()
    return out, unmapped_m, unmapped_v
