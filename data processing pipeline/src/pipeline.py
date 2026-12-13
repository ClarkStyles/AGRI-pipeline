"""Orchestration for ingestion, validation, anomaly analysis, and export."""
from __future__ import annotations
import json
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
import yaml
import pandas as pd

from .anomaly_detection import detect_anomalies
from .cleaning import clean_types
from .ingestion import ingest
from .quality_report import generate
from .standardization import standardize
from .validation import validate

LOGGER = logging.getLogger(__name__)


def load_settings(path: Path) -> dict:
    with path.open(encoding="utf-8") as stream:
        return yaml.safe_load(stream) or {}


def run_pipeline(root: Path, input_path: Path | None = None, commodity: str | None = None,
                 district: str | None = None, report_only: bool = False) -> dict:
    root = root.resolve()
    settings = load_settings(root / "config" / "settings.yaml")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    raw_input = (input_path or (root / "data" / "raw")).resolve()
    if report_only:
        master = root / "data" / "processed" / "assam_potato_master.csv"
        if not master.exists():
            raise FileNotFoundError("--report-only requires data/processed/assam_potato_master.csv")
        data = pd.read_csv(master, parse_dates=["arrival_date"])
        files = pd.DataFrame([{"source_file": "existing processed master", "status": "report-only", "input_rows": len(data), "error": ""}])
    else:
        data, files = ingest(raw_input, settings.get("columns", {}))
        data = clean_types(data)
        data["state"] = data["state"].fillna(settings.get("state", "Assam"))
        data["price_unit"] = settings.get("price_unit", "INR/kg")
    data, unmapped_m, unmapped_v = standardize(data, root / "config")
    if commodity:
        data = data[data.commodity.astype(str).str.casefold().eq(commodity.casefold())].copy()
    if district:
        data = data[data.district.astype(str).str.casefold().eq(district.casefold())].copy()
    data, duplicates = validate(data, settings)
    anomalies = detect_anomalies(data, settings)
    # Anomalies are review findings in addition to rule-based validation findings.
    if not anomalies.empty:
        anomaly_ids = set(anomalies.record_id.dropna().astype(str))
        mask = data.record_id.astype(str).isin(anomaly_ids)
        data.loc[mask & data.validation_status.eq("Valid"), "validation_status"] = "Needs Review"
        data.loc[mask, "validation_flags"] = data.loc[mask, "validation_flags"].map(lambda x: (x + ";" if x else "") + "statistical_anomaly")
    dirs = [root / "data" / x for x in ("interim", "processed", "rejected")]
    for path in dirs: path.mkdir(parents=True, exist_ok=True)
    report_dir = root / "reports" / "data_quality"; figure_dir = root / "reports" / "figures"
    report_dir.mkdir(parents=True, exist_ok=True)
    outputs = [dirs[1] / "assam_potato_master.csv", dirs[2] / "records_for_review.csv", dirs[2] / "invalid_records.csv",
               report_dir / "assam_potato_data_quality_report.xlsx", report_dir / "pipeline_summary.json", report_dir / "unmapped_labels.csv"]
    existing = [p for p in outputs if p.exists()]
    if existing:
        archive = report_dir / "archive" / run_id
        archive.mkdir(parents=True, exist_ok=True)
        for path in existing:
            shutil.copy2(path, archive / path.name)
    data["arrival_date"] = data["arrival_date"].dt.strftime("%Y-%m-%d")
    data.to_csv(outputs[0], index=False)
    data[data.validation_status.eq("Needs Review")].to_csv(outputs[1], index=False)
    data[data.validation_status.eq("Invalid")].to_csv(outputs[2], index=False)
    labels = pd.concat([unmapped_m.assign(label_type="market", original_label=unmapped_m.get("market_original", pd.Series(dtype=object))),
                        unmapped_v.assign(label_type="variety", original_label=unmapped_v.get("variety_original", pd.Series(dtype=object)))], ignore_index=True, sort=False)
    labels.to_csv(outputs[5], index=False)
    data["arrival_date"] = pd.to_datetime(data["arrival_date"], errors="coerce")
    report = generate(data, files, duplicates, anomalies, unmapped_m, unmapped_v, report_dir, figure_dir, settings, run_id,
                      pd.DataFrame([{"stage": "pipeline", "run_id": run_id, "completed_at_utc": datetime.now(timezone.utc).isoformat(), "input_path": str(raw_input), "record_count": len(data)}]))
    result = {"run_id": run_id, "input_records": len(data), "valid": int(data.validation_status.eq("Valid").sum()),
              "needs_review": int(data.validation_status.eq("Needs Review").sum()), "invalid": int(data.validation_status.eq("Invalid").sum()),
              "anomalies": len(anomalies), "master_csv": str(outputs[0]), "report": str(report)}
    LOGGER.info("Pipeline complete: %s", json.dumps(result))
    return result
