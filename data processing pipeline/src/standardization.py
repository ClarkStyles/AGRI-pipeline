"""Approved-only mapping of market and variety labels."""
from __future__ import annotations
import re
from pathlib import Path
import pandas as pd


def normalize_label(value: object) -> str:
    return re.sub(r"\s+", " ", str(value).strip()).casefold() if pd.notna(value) else ""


def _recognized_price_unit(value: object) -> str:
    """Return a canonical unit only for familiar explicit price-unit labels."""
    text = normalize_label(value).replace("₹", "inr").replace("rs.", "inr").replace("rs", "inr")
    compact = re.sub(r"[^a-z0-9]+", "", text)
    if any(token in compact for token in ("perkg", "inkg", "kg")):
        return "INR/kg"
    if any(token in compact for token in ("perquintal", "perqtl", "quintal", "qtl")):
        return "INR/quintal"
    if any(token in compact for token in ("pertonne", "perton", "tonne", "ton")):
        return "INR/tonne"
    return ""


def _commodity_map(path: Path) -> tuple[dict[str, dict[str, str]], set[str]]:
    columns = ["original_commodity_name", "standard_commodity_name", "source_unit", "standard_unit", "conversion_factor", "mapping_status", "notes"]
    if not path.exists():
        return {}, set()
    table = pd.read_csv(path, dtype=str).fillna("")
    if any(c not in table.columns for c in columns):
        raise ValueError(f"Mapping file {path} must contain: {columns}")
    known: set[str] = set()
    approved: dict[str, dict[str, str]] = {}
    for _, row in table.iterrows():
        key = normalize_label(row["original_commodity_name"])
        if not key:
            continue
        known.add(key)
        if row["mapping_status"].strip().casefold() == "approved":
            if key in approved and approved[key] != row.to_dict():
                raise ValueError(f"Ambiguous approved commodity mapping for {row['original_commodity_name']!r}")
            approved[key] = row.to_dict()
    return approved, known


def _optional_scoped_map(path: Path, original_col: str, standard_col: str, scope_col: str) -> dict[tuple[str, str], dict[str, str]]:
    if not path.exists():
        return {}
    table = pd.read_csv(path, dtype=str).fillna("")
    required = [original_col, standard_col, "mapping_status"]
    if any(c not in table.columns for c in required):
        raise ValueError(f"Mapping file {path} must contain: {required}")
    result: dict[tuple[str, str], dict[str, str]] = {}
    for _, row in table.iterrows():
        if row["mapping_status"].strip().casefold() != "approved":
            continue
        label = normalize_label(row[original_col])
        scope = normalize_label(row.get(scope_col, ""))
        result[(label, scope)] = row.to_dict()
    return result


def standardize(frame: pd.DataFrame, config_dir: Path, shared_unit_config: dict | None = None,
                source_unit_rules: dict | None = None) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    out = frame.copy()
    for field in ("district", "market", "commodity", "variety"):
        original = f"{field}_original"
        if original not in out:
            out[original] = ""
        out[field] = out[original].fillna("").astype(str).str.strip()
    commodities, known_commodities = _commodity_map(config_dir / "commodity_mapping.csv")
    out["commodity_mapping_status"] = ["APPROVED" if normalize_label(x) in commodities else ("UNAPPROVED" if normalize_label(x) in known_commodities else "UNMAPPED") for x in out["commodity_original"]]
    out["source_unit_original"] = out.get("source_unit_original", pd.Series([""] * len(out), index=out.index)).fillna("").astype(str).str.strip()
    out["price_unit_original"] = out.get("price_unit_original", pd.Series([""] * len(out), index=out.index)).fillna("").astype(str).str.strip()
    out["source_unit"] = out["source_unit_original"].where(out["source_unit_original"].ne(""), "UNKNOWN")
    out["price_unit"] = out["source_unit"]
    out["standard_unit"] = ""
    out["conversion_factor"] = pd.NA
    out["unit_conversion_status"] = "NOT_CONFIGURED"
    out["unit_rule_id"] = ""
    out["unit_rule_version"] = ""
    rules = {str(k).strip().casefold(): v for k, v in (source_unit_rules or {}).items()}
    shared = shared_unit_config or {}
    shared_status = str(shared.get("verification_status", "unconfigured")).strip().casefold()
    shared_source = str(shared.get("source_unit", "") or "").strip()
    shared_target = str(shared.get("standard_unit", "") or "").strip()
    shared_factor = pd.to_numeric(shared.get("conversion_factor", ""), errors="coerce")
    shared_active = bool(shared_source and shared_target and pd.notna(shared_factor) and shared_status == "verified")
    out["unit_assumption_status"] = "VERIFIED_COMMON_SOURCE_UNIT" if shared_active else ("UNVERIFIED_COMMON_SOURCE_UNIT" if shared_status == "unverified" else "NO_COMMON_UNIT_CONFIGURED")
    if pd.notna(shared_factor) and float(shared_factor) <= 0:
        raise ValueError("Shared unit conversion_factor must be positive")
    for idx, row in out.iterrows():
        source_name = str(row.get("source_name", "")).strip().casefold()
        rule = rules.get(source_name)
        if rule:
            rule_source = str(rule.get("source_price_unit", "")).strip()
            rule_target = str(rule.get("standard_unit", "")).strip()
            rule_factor = pd.to_numeric(rule.get("conversion_factor", ""), errors="coerce")
            if (str(rule.get("verification_status", "")).casefold() != "verified"
                    or not rule_source or not rule_target or pd.isna(rule_factor)
                    or float(rule_factor) != 1.0 or normalize_label(rule_source) != normalize_label(rule_target)):
                raise ValueError(f"Verified source rule for {source_name} must retain prices without conversion")
            explicit_price_unit = str(row.get("price_unit_original", "")).strip()
            # AMIU UnitName is retained as arrival-unit metadata, not a price-unit assertion.
            explicit_unit = explicit_price_unit or (row["source_unit_original"] if source_name != "amiu" else "")
            out.at[idx, "unit_rule_id"] = str(rule.get("rule_id", ""))
            out.at[idx, "unit_rule_version"] = str(rule.get("rule_version", ""))
            out.at[idx, "standard_unit"] = rule_target
            out.at[idx, "conversion_factor"] = 1.0
            out.at[idx, "unit_assumption_status"] = "VERIFIED_SOURCE_RULE"
            recognized_explicit = _recognized_price_unit(explicit_unit)
            recognized_rule = _recognized_price_unit(rule_source)
            if recognized_explicit and recognized_rule and recognized_explicit != recognized_rule:
                out.at[idx, "source_unit"] = explicit_unit
                out.at[idx, "price_unit"] = explicit_unit
                out.at[idx, "unit_conversion_status"] = "SOURCE_UNIT_MISMATCH"
            else:
                out.at[idx, "source_unit"] = rule_source
                out.at[idx, "price_unit"] = rule_target
                out.at[idx, "unit_conversion_status"] = "VERIFIED_SOURCE_UNIT_RETAINED"
            continue
        # AGMARKNET report unit is a dataset-level configuration. Never infer it
        # from an individual price or use commodity mappings to override it.
        if shared_status in {"verified", "unverified"}:
            source_unit = row["source_unit_original"] or (shared_source if shared_active else "UNKNOWN")
            out.at[idx, "source_unit"] = source_unit
            if shared_active:
                out.at[idx, "standard_unit"] = shared_target
                out.at[idx, "conversion_factor"] = float(shared_factor)
                if row["source_unit_original"] and normalize_label(row["source_unit_original"]) != normalize_label(shared_source):
                    out.at[idx, "unit_conversion_status"] = "SOURCE_UNIT_MISMATCH"
                    out.at[idx, "price_unit"] = row["source_unit_original"]
                    continue
                same_unit = normalize_label(shared_source) == normalize_label(shared_target) and float(shared_factor) == 1.0
                if not same_unit:
                    for price in ("min_price", "max_price", "modal_price"):
                        out.at[idx, price] = pd.to_numeric(row[price], errors="coerce") * float(shared_factor)
                out.at[idx, "unit_conversion_status"] = "VERIFIED_SOURCE_UNIT_RETAINED" if same_unit else "CONVERTED_COMMON_CONFIGURATION"
                out.at[idx, "price_unit"] = shared_target
            else:
                out.at[idx, "unit_conversion_status"] = "UNIT_ASSUMPTION_UNVERIFIED" if shared_status == "unverified" else "INSUFFICIENT_UNIT_CONFIGURATION"
                out.at[idx, "price_unit"] = source_unit
            continue
        mapping = commodities.get(normalize_label(row["commodity_original"]))
        if not mapping:
            out.at[idx, "price_unit"] = row["source_unit"]
            continue
        out.at[idx, "commodity"] = mapping["standard_commodity_name"].strip() or row["commodity"]
        configured_source = mapping["source_unit"].strip()
        source_unit = row["source_unit_original"] or configured_source
        standard_unit = mapping["standard_unit"].strip()
        factor_text = mapping["conversion_factor"].strip()
        out.at[idx, "source_unit"] = source_unit or "UNKNOWN"
        out.at[idx, "standard_unit"] = standard_unit
        factor = pd.to_numeric(factor_text, errors="coerce") if factor_text else pd.NA
        if pd.notna(factor) and float(factor) <= 0:
            raise ValueError(f"Commodity conversion_factor must be positive for {row['commodity_original']!r}")
        if pd.notna(factor):
            out.at[idx, "conversion_factor"] = float(factor)
        if row["source_unit_original"] and configured_source and normalize_label(row["source_unit_original"]) != normalize_label(configured_source):
            out.at[idx, "unit_conversion_status"] = "SOURCE_UNIT_MISMATCH"
            out.at[idx, "price_unit"] = source_unit
            continue
        if source_unit and source_unit != "UNKNOWN" and standard_unit and pd.notna(factor):
            for price in ("min_price", "max_price", "modal_price"):
                out.at[idx, price] = pd.to_numeric(row[price], errors="coerce") * float(factor)
            out.at[idx, "unit_conversion_status"] = "CONVERTED"
            out.at[idx, "price_unit"] = standard_unit
        else:
            out.at[idx, "unit_conversion_status"] = "INSUFFICIENT_UNIT_CONFIGURATION"
            out.at[idx, "price_unit"] = source_unit or "UNKNOWN"
    mm = _optional_scoped_map(config_dir / "market_mapping.csv", "original_market_name", "standard_market_name", "commodity")
    vm = _optional_scoped_map(config_dir / "variety_mapping.csv", "original_variety_name", "standard_variety_name", "commodity")
    out["market_mapping_status"] = "UNMAPPED"
    out["variety_mapping_status"] = "UNMAPPED"
    for idx, row in out.iterrows():
        market_label = normalize_label(row["market_original"])
        commodity_label = normalize_label(row["commodity"])
        m = mm.get((market_label, commodity_label), mm.get((market_label, "")))
        if m:
            out.at[idx, "market"] = m["standard_market_name"].strip()
            if m.get("district", "").strip():
                out.at[idx, "district"] = m["district"].strip()
            out.at[idx, "market_mapping_status"] = "APPROVED"
        v = vm.get((normalize_label(row["variety_original"]), commodity_label), vm.get((normalize_label(row["variety_original"]), "")))
        if v:
            out.at[idx, "variety"] = v["standard_variety_name"].strip()
            out.at[idx, "variety_mapping_status"] = "APPROVED"
    unmapped_m = out.loc[out.market_mapping_status.eq("UNMAPPED"), ["market_original", "district_original"]].drop_duplicates()
    unmapped_v = out.loc[out.variety_mapping_status.eq("UNMAPPED"), ["variety_original", "commodity_original"]].drop_duplicates()
    return out, unmapped_m, unmapped_v
