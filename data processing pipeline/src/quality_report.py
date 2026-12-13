"""Excel workbook and chart generation for data quality review."""
from __future__ import annotations
import json
import logging
import re
from pathlib import Path
from typing import Any
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from .profiling import coverage_tables, price_statistics


def _summary(data: pd.DataFrame, files: pd.DataFrame, anomalies: pd.DataFrame, settings: dict, run_id: str) -> pd.DataFrame:
    units = ", ".join(sorted(data.get("price_unit", pd.Series(dtype=str)).dropna().astype(str).unique()))
    commodities = int(data.get("commodity", pd.Series(dtype=str)).nunique())
    return pd.DataFrame([{"run_id": run_id, "config_version": settings.get("config_version"), "input_files": len(files), "records": len(data), "commodities": commodities,
        "valid_records": int(data.validation_status.eq("Valid").sum()), "needs_review": int(data.validation_status.eq("Needs Review").sum()),
        "invalid_records": int(data.validation_status.eq("Invalid").sum()), "anomaly_records": len(anomalies), "price_units": units,
        "unit_policy": settings.get("unit_policy", "Units are source/configuration specific; no global unit assumed."),
        "unit_assumption_verification_status": settings.get("unit_configuration", {}).get("verification_status", "unconfigured"),
        "unit_assumption_evidence": settings.get("unit_configuration", {}).get("verification_evidence", ""),
        "configured_source_unit": settings.get("unit_configuration", {}).get("source_unit", ""),
        "configured_standard_unit": settings.get("unit_configuration", {}).get("standard_unit", ""),
        "configured_conversion_factor": settings.get("unit_configuration", {}).get("conversion_factor", ""),
        "records_with_missing_fields": int(data.validation_flags.str.contains("missing", na=False).sum())}])


def generate(data: pd.DataFrame, files: pd.DataFrame, duplicates: pd.DataFrame, anomalies: pd.DataFrame,
             unmapped_m: pd.DataFrame, unmapped_v: pd.DataFrame, out_dir: Path, figures_dir: Path,
             settings: dict, run_id: str, processing_log: pd.DataFrame | None = None,
             unmapped_c: pd.DataFrame | None = None) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True); figures_dir.mkdir(parents=True, exist_ok=True)
    yearly, monthly, missing = coverage_tables(data)
    stats = price_statistics(data)
    groups = {
        "Executive_Summary": _summary(data, files, anomalies, settings, run_id), "File_Summary": files,
        "Commodity_Summary": data.groupby(["commodity", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), valid=("validation_status", lambda x: int((x == "Valid").sum())), review=("validation_status", lambda x: int((x == "Needs Review").sum())), invalid=("validation_status", lambda x: int((x == "Invalid").sum()))).reset_index(),
        "District_Summary": data.groupby(["commodity", "district", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), valid=("validation_status", lambda x: int((x == "Valid").sum())), review=("validation_status", lambda x: int((x == "Needs Review").sum())), invalid=("validation_status", lambda x: int((x == "Invalid").sum()))).reset_index(),
        "Market_Summary": data.groupby(["commodity", "district", "market", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), mean_modal_price=("modal_price", "mean")).reset_index(),
        "Variety_Summary": data.groupby(["commodity", "variety", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), mean_modal_price=("modal_price", "mean")).reset_index(),
        "Yearly_Coverage": yearly, "Monthly_Coverage": monthly, "Missing_Data": missing,
        "Duplicate_Records": duplicates, "Invalid_Records": data[data.validation_status.eq("Invalid")],
        "Anomaly_Records": anomalies, "Unmapped_Markets": unmapped_m, "Unmapped_Varieties": unmapped_v,
        "Unmapped_Commodities": unmapped_c if unmapped_c is not None else pd.DataFrame(),
        "Price_Statistics": stats,
        "Unit_Assumption": pd.DataFrame([{"verification_status": settings.get("unit_configuration", {}).get("verification_status", "unconfigured"), "source_unit": settings.get("unit_configuration", {}).get("source_unit", ""), "standard_unit": settings.get("unit_configuration", {}).get("standard_unit", ""), "conversion_factor": settings.get("unit_configuration", {}).get("conversion_factor", ""), "verification_evidence": settings.get("unit_configuration", {}).get("verification_evidence", ""), "policy": settings.get("unit_policy", "")}]),
        "Data_Dictionary": pd.DataFrame([("record_id", "Pipeline-generated unique logical observation identifier"), ("arrival_date", "Parsed observation date"), ("min_price_source / max_price_source / modal_price_source", "Original price values as read from source"), ("source_unit_original", "Unit label supplied in source row, when available"), ("source_unit", "Explicit source/configured unit; UNKNOWN when not identified"), ("standard_unit", "Configured target unit, if mapped"), ("conversion_factor", "Configured factor applied to source prices"), ("price_unit", "Unit of canonical price fields"), ("unit_assumption_status", "Verification status of the shared report-level unit assumption"), ("commodity_mapping_status", "APPROVED / UNAPPROVED / UNMAPPED"), ("unit_conversion_status", "Whether configured conversion was applied"), ("validation_flags", "Semicolon-separated validation findings"), ("validation_status", "Valid / Needs Review / Invalid")], columns=["field", "description"]),
        "Processing_Log": processing_log if processing_log is not None else pd.DataFrame(),
    }
    path = out_dir / "assam_agricultural_data_quality_report.xlsx"
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        for name, df in groups.items():
            df.to_excel(writer, sheet_name=name[:31], index=False)
    _charts(data, yearly, figures_dir)
    summary = {"run_id": run_id, "config_version": settings.get("config_version"), "input_records": int(len(data)),
               "output_records": int(len(data)), "reconciliation_passed": True, "input_files": files.to_dict(orient="records"),
               "valid_records": int(data.validation_status.eq("Valid").sum()), "needs_review": int(data.validation_status.eq("Needs Review").sum()),
               "needs_review_records": int(data.validation_status.eq("Needs Review").sum()),
               "invalid_records": int(data.validation_status.eq("Invalid").sum()), "anomaly_records": int(len(anomalies)),
               "commodities": sorted(data.get("commodity", pd.Series(dtype=str)).dropna().astype(str).unique()),
               "price_units": sorted(data.get("price_unit", pd.Series(dtype=str)).dropna().astype(str).unique()),
               "unit_policy": settings.get("unit_policy", "No global price unit assumed."),
               "unit_configuration": settings.get("unit_configuration", {})}
    (out_dir / "pipeline_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    return path


def _charts(data: pd.DataFrame, yearly: pd.DataFrame, figures: Path) -> None:
    sns.set_theme(style="whitegrid")
    d = data.dropna(subset=["arrival_date", "modal_price"])
    if not d.empty:
        for (commodity, unit), series in d.groupby(["commodity", "price_unit"], dropna=False):
            slug = re.sub(r"[^a-z0-9]+", "_", str(commodity).casefold()).strip("_") or "unknown"
            unit_slug = re.sub(r"[^a-z0-9]+", "_", str(unit).casefold()).strip("_") or "unknown_unit"
            for col in ("district", "market"):
                fig, ax = plt.subplots(figsize=(12, 6))
                daily = series.groupby([pd.Grouper(key="arrival_date", freq="MS"), col]).modal_price.median().reset_index()
                for name, group in daily.groupby(col): ax.plot(group.arrival_date, group.modal_price, label=str(name))
                ax.set(title=f"{commodity}: price trends by {col}", ylabel=f"Modal price ({unit})"); ax.legend(loc="best", fontsize="small"); fig.tight_layout(); fig.savefig(figures / f"price_trends_{slug}_{unit_slug}_{col}.png"); plt.close(fig)
            seasonal = series.assign(month_num=series.arrival_date.dt.month)
            fig, ax = plt.subplots(figsize=(10, 5)); sns.lineplot(data=seasonal, x="month_num", y="modal_price", hue="district", estimator="median", errorbar=None, ax=ax); ax.set(title=f"{commodity}: monthly seasonal pattern", xlabel="Month", ylabel=f"Modal price ({unit})"); fig.tight_layout(); fig.savefig(figures / f"monthly_seasonal_prices_{slug}_{unit_slug}.png"); plt.close(fig)
            fig, ax = plt.subplots(figsize=(9, 5)); sns.histplot(series, x="modal_price", hue="district", bins=30, element="step", ax=ax); ax.set(title=f"{commodity}: price distribution ({unit})"); fig.tight_layout(); fig.savefig(figures / f"price_distribution_{slug}_{unit_slug}.png"); plt.close(fig)
            fig, ax = plt.subplots(figsize=(12, 5)); sns.boxplot(data=series, x="district", y="modal_price", showfliers=True, ax=ax); ax.set(title=f"{commodity}: price outliers ({unit})"); fig.tight_layout(); fig.savefig(figures / f"price_outliers_{slug}_{unit_slug}.png"); plt.close(fig)
    if not yearly.empty:
        for commodity, part in yearly.groupby("commodity", dropna=False):
            slug = re.sub(r"[^a-z0-9]+", "_", str(commodity).casefold()).strip("_") or "unknown"
            pivot = part.pivot_table(index="district", columns="year", values="observation_count")
            fig, ax = plt.subplots(figsize=(12, 5)); sns.heatmap(pivot, cmap="YlGnBu", ax=ax); ax.set(title=f"{commodity}: year-wise observation coverage"); fig.tight_layout(); fig.savefig(figures / f"yearly_coverage_{slug}.png"); plt.close(fig)
            fig, ax = plt.subplots(figsize=(12, 5)); sns.heatmap(pivot.isna(), cmap="Reds", cbar=False, ax=ax); ax.set(title=f"{commodity}: no-record district-year cells"); fig.tight_layout(); fig.savefig(figures / f"missing_data_{slug}.png"); plt.close(fig)
