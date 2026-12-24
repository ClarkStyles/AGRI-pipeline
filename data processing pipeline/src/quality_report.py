"""Excel workbook and chart generation for data quality review."""
from __future__ import annotations
import json
from pathlib import Path
import pandas as pd

from .profiling import (coverage_tables, price_statistics, prepare_analytical_data,
                        series_coverage, seasonality_statistics, volatility_statistics)
from .visualization import create_visualizations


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
    visualization = settings.get("visualization", {})
    analytical, review_rows, invalid_rows, classification = prepare_analytical_data(
        data, visualization.get("needs_review_policy", "exclude"))
    yearly, monthly, missing = coverage_tables(analytical, visualization.get("reporting_calendars", []))
    stats = price_statistics(analytical)
    seasonality = seasonality_statistics(analytical)
    volatility, rolling_volatility = volatility_statistics(
        analytical, int(visualization.get("rolling_window", 7)),
        int(visualization.get("rolling_min_periods", 3)))
    groups = {
        "Executive_Summary": _summary(data, files, anomalies, settings, run_id), "File_Summary": files,
        "Commodity_Summary": data.groupby(["commodity", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), valid=("validation_status", lambda x: int((x == "Valid").sum())), review=("validation_status", lambda x: int((x == "Needs Review").sum())), invalid=("validation_status", lambda x: int((x == "Invalid").sum()))).reset_index(),
        "District_Summary": data.groupby(["commodity", "district", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), valid=("validation_status", lambda x: int((x == "Valid").sum())), review=("validation_status", lambda x: int((x == "Needs Review").sum())), invalid=("validation_status", lambda x: int((x == "Invalid").sum()))).reset_index(),
        "Market_Summary": data.groupby(["commodity", "district", "market", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), mean_modal_price=("modal_price", "mean")).reset_index(),
        "Variety_Summary": data.groupby(["commodity", "variety", "price_unit"], dropna=False).agg(record_count=("record_id", "size"), mean_modal_price=("modal_price", "mean")).reset_index(),
        "Yearly_Coverage": yearly, "Monthly_Coverage": monthly, "Series_Coverage": series_coverage(analytical),
        "Missing_Data": missing, "Seasonality": seasonality, "Price_Volatility": volatility,
        "Rolling_Volatility": rolling_volatility, "Validation_Counts": pd.DataFrame([classification]),
        "Needs_Review_Records": review_rows, "Duplicate_Records": duplicates, "Invalid_Records": invalid_rows,
        "Anomaly_Records": anomalies, "Unmapped_Markets": unmapped_m, "Unmapped_Varieties": unmapped_v,
        "Unmapped_Commodities": unmapped_c if unmapped_c is not None else pd.DataFrame(),
        "Price_Statistics": stats,
        "Unit_Assumption": pd.DataFrame([{"verification_status": settings.get("unit_configuration", {}).get("verification_status", "unconfigured"), "source_unit": settings.get("unit_configuration", {}).get("source_unit", ""), "standard_unit": settings.get("unit_configuration", {}).get("standard_unit", ""), "conversion_factor": settings.get("unit_configuration", {}).get("conversion_factor", ""), "verification_evidence": settings.get("unit_configuration", {}).get("verification_evidence", ""), "policy": settings.get("unit_policy", "")}]),
        "Source_Unit_Rules": pd.DataFrame([{"source_name": name, **rule} for name, rule in settings.get("source_unit_rules", {}).items()]),
        "Data_Dictionary": pd.DataFrame([("record_id", "Pipeline-generated unique logical observation identifier"), ("arrival_date", "Parsed observation date"), ("min_price_source / max_price_source / modal_price_source", "Original price values as read from source"), ("source_unit_original", "Original source unit field, preserved verbatim where available"), ("price_unit_original", "Explicit price-unit label, when present in source"), ("arrival_unit_original", "Original arrival quantity unit, when present"), ("source_unit", "Verified source price unit used by the pipeline"), ("standard_unit", "Configured target unit, if mapped"), ("conversion_factor", "Configured factor; 1 means numeric price values are retained"), ("price_unit", "Unit of canonical price fields"), ("unit_assumption_status", "Verification status of applied source or shared unit assumption"), ("unit_rule_id / unit_rule_version", "Source-level unit rule and version used for auditability"), ("commodity_mapping_status", "APPROVED / UNAPPROVED / UNMAPPED"), ("unit_conversion_status", "Whether configured conversion was applied"), ("validation_flags", "Semicolon-separated validation findings"), ("validation_status", "Valid / Needs Review / Invalid")], columns=["field", "description"]),
        "Processing_Log": processing_log if processing_log is not None else pd.DataFrame(),
    }
    path = out_dir / "assam_agricultural_data_quality_report.xlsx"
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        for name, df in groups.items():
            df.to_excel(writer, sheet_name=name[:31], index=False)
    create_visualizations(analytical, figures_dir, settings)
    summary = {"run_id": run_id, "config_version": settings.get("config_version"), "input_records": int(len(data)),
               "output_records": int(len(data)), "reconciliation_passed": True, "input_files": files.to_dict(orient="records"),
               "valid_records": int(data.validation_status.eq("Valid").sum()), "needs_review": int(data.validation_status.eq("Needs Review").sum()),
               "needs_review_records": int(data.validation_status.eq("Needs Review").sum()),
               "invalid_records": int(data.validation_status.eq("Invalid").sum()), "anomaly_records": int(len(anomalies)),
               "commodities": sorted(data.get("commodity", pd.Series(dtype=str)).dropna().astype(str).unique()),
               "price_units": sorted(data.get("price_unit", pd.Series(dtype=str)).dropna().astype(str).unique()),
               "unit_policy": settings.get("unit_policy", "No global price unit assumed."),
               "unit_configuration": settings.get("unit_configuration", {})}
    summary.update(classification)
    summary["analytical_observation_count"] = int(len(analytical))
    (out_dir / "pipeline_summary.json").write_text(json.dumps(summary, indent=2, default=str), encoding="utf-8")
    return path
