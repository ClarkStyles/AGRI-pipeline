"""CSV and AMIU Excel discovery and conversion into canonical input frames."""
from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Any

import pandas as pd

from .schema import CANONICAL_COLUMNS, REQUIRED_SOURCE

LOGGER = logging.getLogger(__name__)
DEFAULT_ALIASES = {
    "arrival_date": ["arrival date", "market date", "date", "reported date"],
    "district": ["district name"], "market": ["market name", "mandi"],
    "commodity": ["commodity name", "commodity type name"], "variety": ["variety name", "commodity variety name"],
    "min_price": ["minimum price", "min price", "min amt"], "max_price": ["maximum price", "max price", "max amt"],
    "modal_price": ["modal price", "modal amt"], "state": ["state name"],
    "source_record_id": ["source_record_id", "record_id", "id"],
    "source_unit": ["source unit", "price unit", "unit", "unit name"],
    "price_unit_original": ["price unit", "price denomination", "price unit of measure"],
}


def _key(value: Any) -> str:
    return re.sub(r"[^a-z0-9]+", "", str(value).strip().lower())


def _find_column(columns: list[str], target: str, aliases: dict[str, list[str]]) -> str | None:
    candidates = [_key(target), *(_key(x) for x in DEFAULT_ALIASES.get(target, [])), *(_key(x) for x in aliases.get(target, []))]
    lookup = {_key(c): c for c in columns}
    return next((lookup[x] for x in candidates if x in lookup), None)


def read_source(path: Path, column_config: dict[str, list[str]]) -> pd.DataFrame:
    """Read one supported source file and retain original row provenance."""
    if path.suffix.lower() in {".xlsx", ".xlsm"}:
        raw, _ = _read_excel_sheet(path)
    else:
        try:
            raw = pd.read_csv(path, dtype=object, encoding="utf-8-sig")
        except UnicodeDecodeError:
            raw = pd.read_csv(path, dtype=object, encoding="latin-1")
    if raw.empty and len(raw.columns) == 0:
        raise ValueError(f"CSV has no columns: {path}")
    mapped: dict[str, pd.Series] = {}
    missing: list[str] = []
    for field in REQUIRED_SOURCE:
        col = _find_column(list(raw.columns), field, column_config)
        if col is None:
            missing.append(field)
        else:
            mapped[field] = raw[col]
    if missing:
        raise ValueError(f"Cannot identify essential columns {missing} in {path.name}. Found: {list(raw.columns)}")
    for field in ("state", "source_record_id", "source_unit", "price_unit_original"):
        col = _find_column(list(raw.columns), field, column_config)
        mapped[field] = raw[col] if col is not None else pd.Series([None] * len(raw), index=raw.index)
    out = pd.DataFrame(index=raw.index)
    out["arrival_date"] = mapped["arrival_date"]
    out["state"] = mapped["state"]
    out["source_unit_original"] = mapped["source_unit"]
    out["price_unit_original"] = mapped["price_unit_original"]
    for field in ("district", "market", "commodity", "variety"):
        out[f"{field}_original"] = mapped[field]
    for field in ("min_price", "max_price", "modal_price"):
        out[field] = mapped[field]
        out[f"{field}_source"] = mapped[field]
    out["source_file"] = path.name
    out["source_name"] = "AMIU" if path.suffix.lower() in {".xlsx", ".xlsm"} else "AGMARKNET"
    out["source_row_number"] = raw.index + 2
    out["source_record_id"] = mapped["source_record_id"].where(mapped["source_record_id"].notna(), raw.index.to_series().add(2).astype(str))
    out["_source_row"] = raw.index + 2
    if path.suffix.lower() in {".xlsx", ".xlsm"}:
        for source_col, target_col in {
            "ArrivalQty": "arrival_quantity", "UnitName": "arrival_unit_original",
            "RMCMarketName": "rmc_market_name_original", "CommodityGroupName": "commodity_group_original",
            "Remarks": "source_remarks",
        }.items():
            actual = _find_column(list(raw.columns), source_col, {})
            if actual is not None:
                out[target_col] = raw[actual]
    LOGGER.info("Ingested %s: %d rows, %d columns", path.name, len(out), len(raw.columns))
    return out


def _read_excel_sheet(path: Path) -> tuple[pd.DataFrame, str]:
    """Select the worksheet whose headers match the AMIU report fields."""
    required = {_key(x) for x in ("MarketDate", "DistrictName", "MarketName", "CommodityTypeName", "CommodityVarietyName", "MinAmt", "MaxAmt", "ModalAmt")}
    with pd.ExcelFile(path, engine="openpyxl") as workbook:
        for sheet in workbook.sheet_names:
            raw = pd.read_excel(workbook, sheet_name=sheet, dtype=object, header=0)
            if required.issubset({_key(x) for x in raw.columns}):
                return raw, sheet
    raise ValueError(f"No AMIU worksheet with required headers found in {path.name}")


def discover_files(input_path: Path) -> list[Path]:
    """Return CSV and Excel files under input_path deterministically."""
    supported = {".csv", ".xlsx", ".xlsm"}
    if input_path.is_file():
        return [input_path] if input_path.suffix.lower() in supported else []
    return sorted(p for p in input_path.rglob("*") if p.is_file() and p.suffix.lower() in supported)


def ingest(input_path: Path, column_config: dict[str, list[str]]) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Ingest all supported source files; return records and per-file summary."""
    files = discover_files(input_path)
    if not files:
        raise FileNotFoundError(f"No CSV or Excel input files found in {input_path}")
    frames, summaries = [], []
    for path in files:
        try:
            frame = read_source(path, column_config)
            frames.append(frame)
            summaries.append({"source_file": path.name, "status": "ingested", "input_rows": len(frame), "error": ""})
        except Exception as exc:
            LOGGER.exception("Could not ingest %s", path)
            summaries.append({"source_file": path.name, "status": "error", "input_rows": 0, "error": str(exc)})
    if not frames:
        reasons = "; ".join(f"{x['source_file']}: {x['error']}" for x in summaries)
        raise ValueError(f"No files could be ingested. {reasons}")
    failures = [x for x in summaries if x["status"] == "error"]
    if failures:
        reasons = "; ".join(f"{x['source_file']}: {x['error']}" for x in failures)
        raise ValueError(f"Some input files could not be ingested; stopping to prevent incomplete output. {reasons}")
    data = pd.concat(frames, ignore_index=True)
    data["record_id"] = [f"{i:012d}" for i in range(1, len(data) + 1)]
    for col in CANONICAL_COLUMNS:
        if col not in data:
            data[col] = None
    return data, pd.DataFrame(summaries)


