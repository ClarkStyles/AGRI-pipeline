"""Orchestration for ingestion, validation, anomaly analysis, and export."""
from __future__ import annotations
import json
import logging
import os
import shutil
import filecmp
import time
from datetime import datetime, timezone
from pathlib import Path
import yaml
import pandas as pd

from .anomaly_detection import detect_anomalies
from .anomaly_approvals import (APPROVAL_COLUMNS, apply_anomaly_approvals,
                                ensure_stable_record_ids, merge_anomaly_approvals)
from .ml_readiness import (ML_APPROVAL_COLUMNS, ML_BATCH_APPROVAL_COLUMNS,
                           apply_ml_readiness, merge_ml_approvals,
                           merge_ml_batch_approvals)
from .cleaning import clean_types
from .ingestion import ingest, read_source
from .quality_report import generate
from .standardization import standardize
from .validation import validate
from .incremental import (HISTORY_FIELDS, MANIFEST_FIELDS, SOURCE_FIELDS, build_manifest, create_incremental_report,
                          RESOLUTION_STATUSES, discover_files, files_for_scope, ingest_paths, observation_key, prepare_conflicts,
                          scan_manifest, utc_now, _read_csv)
from .standardization import _recognized_price_unit, normalize_label

LOGGER = logging.getLogger(__name__)


def _commodity_slug(value: object) -> str:
    import re
    slug = re.sub(r"[^a-z0-9]+", "_", normalize_label(value)).strip("_")
    return slug or "unknown_commodity"


def _legacy_outputs(settings: dict, root: Path, output_type: str) -> dict[str, Path]:
    key = "legacy_commodity_master_files" if output_type == "master" else "legacy_commodity_report_files"
    base = root / "data" / "processed" if output_type == "master" else root / "reports" / "data_quality"
    return {normalize_label(name): base / filename for name, filename in settings.get(key, {}).items()}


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
        master = root / "data" / "processed" / "agricultural_market_master.csv"
        if not master.exists():
            master = root / "data" / "processed" / "assam_agricultural_master.csv"
        if not master.exists():
            legacy_masters = _legacy_outputs(settings, root, "master")
            master = next((path for path in legacy_masters.values() if path.exists()), master)
        if not master.exists():
            raise FileNotFoundError("--report-only requires a processed agricultural master dataset")
        data = pd.read_csv(master, parse_dates=["arrival_date"])
        files = pd.DataFrame([{"source_file": "existing processed master", "status": "report-only", "input_rows": len(data), "error": ""}])
    else:
        data, files = ingest(raw_input, settings.get("columns", {}))
        data = clean_types(data)
        data["state"] = data["state"].fillna(settings.get("state", "Assam"))
    if report_only:
        unmapped_m = data.loc[data.get("market_mapping_status", pd.Series(index=data.index, dtype=str)).eq("UNMAPPED"), ["market_original", "district_original"]].drop_duplicates() if "market_original" in data else pd.DataFrame()
        unmapped_v = data.loc[data.get("variety_mapping_status", pd.Series(index=data.index, dtype=str)).eq("UNMAPPED"), ["variety_original", "commodity_original"]].drop_duplicates() if "variety_original" in data else pd.DataFrame()
        unmapped_c = data.loc[data.get("commodity_mapping_status", pd.Series(index=data.index, dtype=str)).ne("APPROVED"), ["commodity_original", "commodity_mapping_status"]].drop_duplicates() if "commodity_mapping_status" in data else pd.DataFrame()
    else:
        data, unmapped_m, unmapped_v = standardize(data, root / "config", settings.get("unit_configuration"), settings.get("source_unit_rules"))
        data = ensure_stable_record_ids(data)
        unmapped_c = data.loc[data.get("commodity_mapping_status", pd.Series(index=data.index, dtype=str)).ne("APPROVED"), ["commodity_original", "commodity_mapping_status"]].drop_duplicates()
    if commodity:
        data = data[data.commodity.astype(str).str.casefold().eq(commodity.casefold())].copy()
    if district:
        data = data[data.district.astype(str).str.casefold().eq(district.casefold())].copy()
    data, duplicates = validate(data, settings)
    anomalies = detect_anomalies(data, settings)
    metadata_dir = root / "data" / "metadata"
    metadata_dir.mkdir(parents=True, exist_ok=True)
    approvals_path = metadata_dir / "statistical_anomaly_approvals.csv"
    previous_approvals = _read_csv(approvals_path, APPROVAL_COLUMNS)
    approvals = merge_anomaly_approvals(previous_approvals, anomalies,
                                        provenance=None if report_only else data)
    data = apply_anomaly_approvals(data, anomalies, approvals)
    ml_approvals_path = metadata_dir / "ml_review_approvals.csv"
    ml_approvals = merge_ml_approvals(_read_csv(ml_approvals_path, ML_APPROVAL_COLUMNS))
    ml_batch_approvals_path = metadata_dir / "ml_review_batch_approvals.csv"
    ml_batch_approvals = merge_ml_batch_approvals(_read_csv(ml_batch_approvals_path, ML_BATCH_APPROVAL_COLUMNS), data)
    data = apply_ml_readiness(data, ml_approvals, ml_batch_approvals)
    dirs = [root / "data" / x for x in ("interim", "processed", "rejected")]
    for path in dirs: path.mkdir(parents=True, exist_ok=True)
    report_dir = root / "reports" / "data_quality"; figure_dir = root / "reports" / "figures"
    report_dir.mkdir(parents=True, exist_ok=True)
    legacy_master_path = dirs[1] / "assam_agricultural_master.csv"
    outputs = [dirs[2] / "records_for_review.csv", dirs[2] / "invalid_records.csv",
               report_dir / "assam_agricultural_data_quality_report.xlsx", report_dir / "pipeline_summary.json", report_dir / "unmapped_labels.csv",
               dirs[1] / "agricultural_market_master.csv", dirs[1] / "agricultural_market_ml_ready.csv"]
    legacy_masters = _legacy_outputs(settings, root, "master")
    legacy_reports = _legacy_outputs(settings, root, "report")
    report_outputs = outputs[2:4] + [outputs[4]]
    existing = [p for p in (report_outputs + outputs[5:7] if report_only else outputs) if p.exists()]
    if legacy_master_path.exists():
        existing.append(legacy_master_path)
    if existing:
        archive = report_dir / "archive" / run_id
        archive.mkdir(parents=True, exist_ok=True)
        for path in existing:
            shutil.copy2(path, archive / path.name)
    if not report_only:
        data["arrival_date"] = data["arrival_date"].dt.strftime("%Y-%m-%d")
        data.to_csv(outputs[5], index=False)
        data.loc[data.ml_eligible].to_csv(outputs[6], index=False)
        for commodity_key, alias_path in legacy_masters.items():
            subset = data.loc[data.commodity.astype(str).map(normalize_label).eq(commodity_key)]
            if not subset.empty:
                subset.to_csv(alias_path, index=False)
        data[data.validation_status.eq("Needs Review")].to_csv(outputs[0], index=False)
        data[data.validation_status.eq("Invalid")].to_csv(outputs[1], index=False)
        labels = pd.concat([unmapped_m.assign(label_type="market", original_label=unmapped_m.get("market_original", pd.Series(dtype=object))),
                            unmapped_v.assign(label_type="variety", original_label=unmapped_v.get("variety_original", pd.Series(dtype=object)))], ignore_index=True, sort=False)
        labels.to_csv(outputs[4], index=False)
    else:
        full_master = pd.read_csv(master, parse_dates=["arrival_date"])
        full_master = apply_ml_readiness(full_master, ml_approvals, ml_batch_approvals)
        full_master["arrival_date"] = pd.to_datetime(full_master["arrival_date"], errors="coerce").dt.strftime("%Y-%m-%d")
        full_master.to_csv(outputs[5], index=False)
        full_master.loc[full_master.ml_eligible].to_csv(outputs[6], index=False)
    data["arrival_date"] = pd.to_datetime(data["arrival_date"], errors="coerce")
    report = generate(data, files, duplicates, anomalies, unmapped_m, unmapped_v, report_dir, figure_dir, settings, run_id,
                      pd.DataFrame([{"stage": "pipeline", "run_id": run_id, "completed_at_utc": datetime.now(timezone.utc).isoformat(), "input_path": str(raw_input), "record_count": len(data)}]), unmapped_c=unmapped_c)
    approvals.to_csv(approvals_path, index=False, columns=APPROVAL_COLUMNS)
    ml_approvals.to_csv(ml_approvals_path, index=False, columns=ML_APPROVAL_COLUMNS)
    ml_batch_approvals.to_csv(ml_batch_approvals_path, index=False, columns=ML_BATCH_APPROVAL_COLUMNS)
    if not report_only:
        for commodity_key, alias_path in legacy_reports.items():
            if data.commodity.astype(str).map(normalize_label).eq(commodity_key).any():
                shutil.copy2(report, alias_path)
    legacy_master_path.unlink(missing_ok=True)
    result = {"run_id": run_id, "input_records": len(data), "valid": int(data.validation_status.eq("Valid").sum()),
              "needs_review": int(data.validation_status.eq("Needs Review").sum()), "invalid": int(data.validation_status.eq("Invalid").sum()),
              "anomalies": len(anomalies), "master_csv": str(outputs[5]), "report": str(report)}
    LOGGER.info("Pipeline complete: %s", json.dumps(result))
    return result


def run_managed_pipeline(root: Path, input_path: Path, mode: str, commodity: str | None = None,
                         district: str | None = None, resolve_conflicts: bool = False) -> dict:
    """Run full or incremental ingestion with manifest, provenance, and transactional outputs."""
    root = root.resolve()
    settings = load_settings(root / "config" / "settings.yaml")
    settings["_config_dir"] = str(root / "config")
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    timestamp = utc_now()
    metadata_dir = root / "data" / "metadata"
    review_dir = root / "data" / "review"
    processed_dir = root / "data" / "processed"
    rejected_dir = root / "data" / "rejected"
    report_dir = root / "reports" / "data_quality"
    for directory in (metadata_dir, review_dir, processed_dir, rejected_dir, report_dir):
        directory.mkdir(parents=True, exist_ok=True)
    manifest_path = metadata_dir / "file_manifest.csv"
    source_path = metadata_dir / "observation_sources.csv"
    history_path = metadata_dir / "ingestion_history.csv"
    resolution_path = metadata_dir / "conflict_resolutions.csv"
    resolution_audit_path = metadata_dir / "conflict_resolution_audit.csv"
    anomaly_approvals_path = metadata_dir / "statistical_anomaly_approvals.csv"
    ml_approvals_path = metadata_dir / "ml_review_approvals.csv"
    ml_batch_approvals_path = metadata_dir / "ml_review_batch_approvals.csv"
    conflicts_path = review_dir / "observation_conflicts.csv"
    old_manifest = _read_csv(manifest_path, MANIFEST_FIELDS)
    old_sources = _read_csv(source_path, SOURCE_FIELDS)
    old_history = _read_csv(history_path, HISTORY_FIELDS)
    old_conflicts = _read_csv(conflicts_path)
    prior_resolutions = _read_csv(resolution_path)
    resolution_audit = _read_csv(resolution_audit_path)
    old_anomaly_approvals = _read_csv(anomaly_approvals_path, APPROVAL_COLUMNS)
    old_ml_approvals = _read_csv(ml_approvals_path, ML_APPROVAL_COLUMNS)
    old_ml_batch_approvals = _read_csv(ml_batch_approvals_path, ML_BATCH_APPROVAL_COLUMNS)
    ml_approvals = merge_ml_approvals(old_ml_approvals)
    ml_batch_approvals = merge_ml_batch_approvals(old_ml_batch_approvals)
    if resolve_conflicts:
        # Review-only operation: refresh the editable decision sheet without touching the master.
        conflicts = old_conflicts.copy()
        if conflicts.empty:
            conflicts = pd.DataFrame(columns=["conflict_id", "observation_key", "existing_record", "incoming_record", "resolution_status", "resolution_notes"])
        for col, default in [("resolution_status", "Pending"), ("resolution_notes", "")]:
            if col not in conflicts: conflicts[col] = default
        conflicts.loc[conflicts.resolution_status.eq(""), "resolution_status"] = "Pending"
        conflicts.to_csv(conflicts_path, index=False)
        template = conflicts[[c for c in ["conflict_id", "observation_key", "resolution_status", "resolution_notes"] if c in conflicts]].copy()
        if not prior_resolutions.empty:
            by_id = prior_resolutions.drop_duplicates("conflict_id", keep="last").set_index("conflict_id")
            for idx, row in template.iterrows():
                cid = row.get("conflict_id")
                if cid in by_id.index:
                    for col in ("resolution_status", "resolution_notes"):
                        if col in by_id and str(by_id.loc[cid].get(col, "")):
                            template.at[idx, col] = by_id.loc[cid, col]
        template.to_csv(resolution_path, index=False)
        return {"run_id": run_id, "conflict_count": len(conflicts), "conflict_review": str(conflicts_path), "master_unchanged": True}
    files = discover_files(input_path)
    if not files:
        raise FileNotFoundError(f"No CSV or Excel input files found in {input_path}")
    inventory, file_status = scan_manifest(files, old_manifest)
    if mode not in {"full", "incremental"}:
        raise ValueError("mode must be 'full' or 'incremental'")
    legacy_master_path = processed_dir / "assam_agricultural_master.csv"
    master_path = processed_dir / "agricultural_market_master.csv"
    agricultural_master_path = master_path
    ml_ready_path = processed_dir / "agricultural_market_ml_ready.csv"
    legacy_master_paths = _legacy_outputs(settings, root, "master")
    process_files, commodity_scope = files_for_scope(inventory, files, file_status, old_manifest, mode, commodity)
    source_master_path = master_path if master_path.exists() else (legacy_master_path if legacy_master_path.exists() else next((path for path in legacy_master_paths.values() if path.exists()), master_path))
    old_master = pd.read_csv(source_master_path, dtype=object, keep_default_na=False) if source_master_path.exists() else pd.DataFrame()
    stored_potential = pd.DataFrame()
    if not old_master.empty:
        if "potential_duplicate_id" in old_master:
            potential_mask = old_master.potential_duplicate_id.fillna("").astype(str).ne("")
            stored_potential = old_master.loc[potential_mask].copy()
            old_master = old_master.loc[~potential_mask].copy()
        if "observation_conflict_id" in old_master:
            old_master = old_master.loc[old_master.observation_conflict_id.fillna("").astype(str).eq("")].copy()
        # Backfill provenance columns added after historical master files were built.
        # This derives only source identity and worksheet/CSV row location from
        # stored provenance; it does not alter observation values or prices.
        if "source_name" not in old_master:
            old_master["source_name"] = ""
        missing_source_name = old_master["source_name"].fillna("").astype(str).str.strip().eq("")
        old_master.loc[missing_source_name, "source_name"] = old_master.loc[missing_source_name, "source_file"].fillna("").astype(str).map(
            lambda name: "AMIU" if Path(name).suffix.casefold() in {".xlsx", ".xlsm"} else "AGMARKNET")
        if "source_row_number" not in old_master:
            old_master["source_row_number"] = ""
        missing_source_row = old_master["source_row_number"].fillna("").astype(str).str.strip().eq("")
        if "_source_row" in old_master:
            old_master.loc[missing_source_row, "source_row_number"] = old_master.loc[missing_source_row, "_source_row"]
        old_master["arrival_date"] = pd.to_datetime(old_master["arrival_date"], errors="coerce")
        for col in ("min_price", "max_price", "modal_price"):
            old_master[col] = pd.to_numeric(old_master[col], errors="coerce")
        if "source_unit" not in old_master:
            old_master["source_unit"] = "UNKNOWN"
            old_master["source_unit_original"] = "UNKNOWN"
            old_master["standard_unit"] = ""
            old_master["unit_conversion_status"] = "LEGACY_UNIT_UNVERIFIED"
            old_master["price_unit"] = "UNKNOWN"
            for price in ("min_price", "max_price", "modal_price"):
                if f"{price}_source" not in old_master:
                    old_master[f"{price}_source"] = old_master[price]
        shared_unit = settings.get("unit_configuration", {})
        source_rules = {str(k).casefold(): v for k, v in settings.get("source_unit_rules", {}).items()}
        for source_name, rule in source_rules.items():
            if str(rule.get("verification_status", "")).casefold() != "verified":
                continue
            rule_source = str(rule.get("source_price_unit", "")).strip()
            rule_target = str(rule.get("standard_unit", "")).strip()
            factor = pd.to_numeric(rule.get("conversion_factor", ""), errors="coerce")
            if not rule_source or rule_source.casefold() != rule_target.casefold() or pd.isna(factor) or float(factor) != 1.0:
                continue
            mask = old_master.source_name.astype(str).str.casefold().eq(source_name)
            explicit = old_master.get("price_unit_original", pd.Series("", index=old_master.index)).fillna("").astype(str).str.strip()
            if source_name != "amiu":
                source_original = old_master.get("source_unit_original", pd.Series("", index=old_master.index)).fillna("").astype(str).str.strip()
                explicit = explicit.where(explicit.ne(""), source_original)
            explicit_recognized = explicit.map(_recognized_price_unit)
            rule_recognized = _recognized_price_unit(rule_source)
            covered = mask & (explicit_recognized.eq("") | explicit_recognized.eq(rule_recognized))
            old_master.loc[covered, "source_unit"] = rule_source
            old_master.loc[covered, "standard_unit"] = rule_target
            old_master.loc[covered, "conversion_factor"] = 1.0
            old_master.loc[covered, "price_unit"] = rule_target
            old_master.loc[covered, "unit_conversion_status"] = "VERIFIED_SOURCE_UNIT_RETAINED"
            old_master.loc[covered, "unit_assumption_status"] = "VERIFIED_SOURCE_RULE"
            old_master.loc[covered, "unit_rule_id"] = str(rule.get("rule_id", ""))
            old_master.loc[covered, "unit_rule_version"] = str(rule.get("rule_version", ""))
        shared_source = str(shared_unit.get("source_unit", "") or "").strip()
        shared_target = str(shared_unit.get("standard_unit", "") or "").strip()
        shared_factor = pd.to_numeric(shared_unit.get("conversion_factor", ""), errors="coerce")
        # The verified configuration currently retains the source unit at factor 1.
        # Upgrade legacy UNKNOWN metadata without changing any historical price values.
        if (str(shared_unit.get("verification_status", "")).casefold() == "verified"
                and shared_source and shared_source.casefold() == shared_target.casefold()
                and pd.notna(shared_factor) and float(shared_factor) == 1.0):
            unknown = old_master.get("price_unit", pd.Series("UNKNOWN", index=old_master.index)).astype(str).str.casefold().isin(["", "unknown"])
            old_master.loc[unknown, "source_unit"] = shared_source
            old_master.loc[unknown, "standard_unit"] = shared_target
            old_master.loc[unknown, "conversion_factor"] = 1.0
            old_master.loc[unknown, "price_unit"] = shared_target
            old_master.loc[unknown, "unit_conversion_status"] = "VERIFIED_SOURCE_UNIT_RETAINED"
            old_master.loc[unknown, "unit_assumption_status"] = "VERIFIED_COMMON_SOURCE_UNIT"
    original_master_count = len(old_master)
    before = original_master_count
    incoming, file_summary = ingest_paths(process_files, settings, run_id, commodity, district)
    if mode == "full" and not old_master.empty:
        current_names = set(inventory.source_filename.astype(str))
        current_paths = {str(Path(path).resolve()) for path in inventory.source_path.astype(str)}
        incoming_keys = set(incoming.apply(observation_key, axis=1).dropna().astype(str)) if not incoming.empty else set()
        source_by_id = {str(record_id): group for record_id, group in old_sources.groupby("record_id", dropna=False)} if not old_sources.empty else {}
        keep_rows = []
        for _, prior in old_master.iterrows():
            if commodity and normalize_label(prior.get("commodity", "")) != normalize_label(commodity):
                keep_rows.append(True)
                continue
            if district and normalize_label(prior.get("district", "")) != normalize_label(district):
                keep_rows.append(True)
                continue
            # Keep a matching prior key long enough to reconcile exact matches and
            # price conflicts. Drop obsolete keys from present source files; they
            # remain in the archived master/provenance history.
            key = observation_key(prior)
            if key and key in incoming_keys:
                keep_rows.append(True)
                continue
            links = source_by_id.get(str(prior.get("record_id")))
            if links is not None and not links.empty:
                linked_paths = {str(Path(path).resolve()) for path in links.source_path.dropna().astype(str) if str(path).strip()}
                keep_rows.append(not bool(linked_paths & current_paths))
            else:
                keep_rows.append(str(prior.get("source_file", "")) not in current_names)
        old_master = old_master.loc[keep_rows].copy()
    # A byte-identical alias is skipped for parsing, but gets explicit provenance aliases
    # for source rows already associated with the same content hash.
    alias_sources = old_sources.copy()
    for _, info in inventory[inventory.discovery_status.eq("unchanged")].iterrows():
        matches = old_sources.loc[old_sources.get("source_file_hash", pd.Series(dtype=str)).astype(str).eq(str(info.file_hash))] if not old_sources.empty else pd.DataFrame()
        if not matches.empty:
            aliases = matches.copy()
            aliases["source_filename"] = info.source_filename
            aliases["source_path"] = info.source_path
            aliases["ingestion_run_id"] = run_id
            aliases["ingestion_timestamp"] = timestamp
            alias_sources = pd.concat([alias_sources, aliases], ignore_index=True, sort=False)
    # Decisions edited in the review workbook are accepted only when they use an
    # explicit supported status; empty or unknown values never imply approval.
    reviewed = old_conflicts[[c for c in ["conflict_id", "resolution_status", "resolution_notes"] if c in old_conflicts.columns]].copy() if not old_conflicts.empty else pd.DataFrame()
    if not reviewed.empty:
        reviewed = reviewed.loc[~reviewed.resolution_status.fillna("").isin(["", "Pending"])]
    resolution_inputs = pd.concat([prior_resolutions, reviewed], ignore_index=True, sort=False).drop_duplicates("conflict_id", keep="last") if not reviewed.empty and not prior_resolutions.empty else (reviewed if not reviewed.empty else prior_resolutions)
    if not resolution_inputs.empty and "resolution_status" in resolution_inputs:
        supplied = resolution_inputs.resolution_status.fillna("").astype(str)
        invalid = sorted(set(supplied) - RESOLUTION_STATUSES - {""})
        if invalid:
            raise ValueError(f"Unsupported conflict resolution status values: {invalid}")
    # Full mode reconciles current input against matching prior keys, while keys
    # absent from current source files were filtered above and remain in archives.
    reconciled = prepare_conflicts(old_master, incoming, alias_sources, run_id, resolution_inputs)
    master = reconciled["master"]
    classified_count = sum(len(reconciled[name]) for name in ("new", "exact", "conflicts", "potential"))
    if classified_count != len(incoming):
        raise ValueError(f"Record reconciliation failed: processed {len(incoming)} input rows but classified {classified_count}")
    if not master.empty:
        bad_status = master.validation_status.isna() | ~master.validation_status.isin(["Valid", "Needs Review", "Invalid"])
        if bad_status.any():
            raise ValueError("Staged master has rows without a recognized validation status")
        keys = master.apply(observation_key, axis=1)
        if keys.dropna().duplicated().any():
            raise ValueError("Staged master contains duplicate logical observation keys")
    conflicts = (reconciled["conflicts"].copy() if mode == "full"
                 else pd.concat([old_conflicts, reconciled["conflicts"]], ignore_index=True, sort=False))
    if conflicts.empty:
        conflict_columns = list(old_conflicts.columns) if len(old_conflicts.columns) else [
            "conflict_id", "observation_key", "record_id", "existing_record", "incoming_record",
            "existing_source", "incoming_source", "existing_modal_price", "incoming_modal_price",
            "existing_min_price", "incoming_min_price", "existing_max_price", "incoming_max_price",
            "price_difference", "min_price_difference", "max_price_difference", "conflict_type",
            "resolution_status", "resolution_notes", "existing_ingestion_timestamp", "incoming_ingestion_timestamp",
        ]
        conflicts = pd.DataFrame(columns=conflict_columns)
    if not conflicts.empty:
        conflicts = conflicts.drop_duplicates(subset=["conflict_id"], keep="last")
        conflicts.loc[conflicts.resolution_status.fillna("").eq(""), "resolution_status"] = "Pending"
        if not resolution_inputs.empty and "conflict_id" in resolution_inputs:
            decisions = resolution_inputs.drop_duplicates("conflict_id", keep="last").set_index("conflict_id")
            for idx, conflict in conflicts.iterrows():
                cid = conflict.get("conflict_id")
                if cid in decisions.index:
                    status = str(decisions.loc[cid].get("resolution_status", "") or "")
                    if status:
                        if status not in RESOLUTION_STATUSES:
                            raise ValueError(f"Invalid conflict resolution status for {cid}: {status}")
                        conflicts.at[idx, "resolution_status"] = status
                        conflicts.at[idx, "resolution_notes"] = decisions.loc[cid].get("resolution_notes", "")
    audit_rows = []
    if not resolution_inputs.empty and "conflict_id" in resolution_inputs:
        decisions = resolution_inputs.drop_duplicates("conflict_id", keep="last")
        applied = decisions.loc[~decisions.resolution_status.fillna("").isin(["", "Pending"])]
        for _, decision in applied.iterrows():
            audit_rows.append({"run_id": run_id, "execution_timestamp": timestamp, "conflict_id": decision.conflict_id,
                               "resolution_status": decision.resolution_status, "resolution_notes": decision.resolution_notes,
                               "applied_to_master": decision.resolution_status in {"Verified Incoming", "Invalid Existing"}})
    if audit_rows:
        resolution_audit = pd.concat([resolution_audit, pd.DataFrame(audit_rows)], ignore_index=True, sort=False)
    resolutions = prior_resolutions.copy()
    if resolutions.empty and len(resolutions.columns) == 0:
        resolutions = pd.DataFrame(columns=["conflict_id", "resolution_status", "resolution_notes"])
    if resolution_audit.empty and len(resolution_audit.columns) == 0:
        resolution_audit = pd.DataFrame(columns=["run_id", "execution_timestamp", "conflict_id", "resolution_status", "resolution_notes", "applied_to_master"])
    # Recalculate validation and anomaly results across the complete staged master.
    # This prevents retained rows from carrying stale statuses from prior runs.
    if not master.empty:
        master, _ = validate(master, settings)
        bad_status = master.validation_status.isna() | ~master.validation_status.isin(["Valid", "Needs Review", "Invalid"])
        if bad_status.any():
            raise ValueError("Revalidated master contains an unrecognized validation status")
    from .anomaly_detection import detect_anomalies
    anomalies = detect_anomalies(master.copy(), settings) if not master.empty else pd.DataFrame()
    def add_flag(value: object, flag: str) -> str:
        text = "" if pd.isna(value) else str(value)
        flags = list(dict.fromkeys(x for x in text.split(";") if x))
        if flag not in flags:
            flags.append(flag)
        return ";".join(flags)
    if not anomalies.empty:
        anomaly_ids = set(anomalies.record_id.dropna().astype(str))
        anomaly_mask = master.record_id.astype(str).isin(anomaly_ids)
        master.loc[anomaly_mask & master.validation_status.eq("Valid"), "validation_status"] = "Needs Review"
        master.loc[anomaly_mask, "validation_flags"] = master.loc[anomaly_mask, "validation_flags"].map(lambda value: add_flag(value, "statistical_anomaly"))
    conflict_ids = set(conflicts.loc[conflicts.resolution_status.eq("Pending"), "record_id"].dropna().astype(str)) if "record_id" in conflicts else set()
    mask = master.record_id.astype(str).isin(conflict_ids) if not master.empty else pd.Series(dtype=bool)
    if mask.any():
        master.loc[mask & master.validation_status.eq("Valid"), "validation_status"] = "Needs Review"
        master.loc[mask, "validation_flags"] = master.loc[mask, "validation_flags"].map(lambda value: add_flag(value, "conflicting_observation_pending"))
    anomaly_approvals = merge_anomaly_approvals(old_anomaly_approvals, anomalies,
                                                provenance=reconciled["sources"],
                                                current_files=inventory)
    master = apply_anomaly_approvals(master, anomalies, anomaly_approvals)
    if "conflict_resolution_status" not in master:
        master["conflict_resolution_status"] = ""
    if not conflicts.empty and "record_id" in conflicts:
        conflict_status_by_record = conflicts.drop_duplicates("record_id", keep="last").set_index("record_id").resolution_status.to_dict()
        master["conflict_resolution_status"] = master.record_id.astype(str).map(conflict_status_by_record).fillna("")
    conflict_observations = []
    if not conflicts.empty:
        for _, conflict in conflicts.loc[conflicts.resolution_status.eq("Pending")].iterrows():
            try:
                observation = json.loads(str(conflict.get("incoming_record", "")))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            conflict_id = str(conflict.get("conflict_id", "")).strip()
            if not conflict_id or not observation:
                continue
            base_record_id = str(conflict.get("record_id", observation.get("record_id", "")))
            observation["record_id"] = "conflict_" + conflict_id
            observation["conflict_observation_record_id"] = base_record_id
            observation["observation_conflict_id"] = conflict_id
            observation["conflict_resolution_status"] = "Pending"
            observation["source_path"] = conflict.get("incoming_source_path", "")
            flags = [flag for flag in str(observation.get("validation_flags", "") or "").split(";") if flag]
            if "conflicting_observation_pending" not in flags:
                flags.append("conflicting_observation_pending")
            observation["validation_flags"] = ";".join(flags)
            if observation.get("validation_status") != "Invalid":
                observation["validation_status"] = "Needs Review"
            conflict_observations.append(observation)
    if conflict_observations:
        master = pd.concat([master, pd.DataFrame(conflict_observations)], ignore_index=True, sort=False)
    processed_paths = {str(path.resolve()) for path in process_files}
    current_input_paths = {str(Path(path).resolve()) for path in inventory.source_path.astype(str)}
    retained_potential = stored_potential
    if not retained_potential.empty:
        path_column = "source_path" if "source_path" in retained_potential else "_source_path"
        replace_paths = current_input_paths if mode == "full" else processed_paths
        retained_potential = retained_potential.loc[
            ~retained_potential[path_column].astype(str).map(lambda path: str(Path(path).resolve()) in replace_paths)
        ].copy()
    new_potential = []
    if not reconciled["potential"].empty:
        for _, potential in reconciled["potential"].iterrows():
            try:
                observation = json.loads(str(potential.get("incoming_record", "")))
            except (TypeError, ValueError, json.JSONDecodeError):
                continue
            potential_id = str(potential.get("record_id", observation.get("record_id", ""))).strip()
            if not potential_id or not observation:
                continue
            observation["record_id"] = potential_id
            observation["potential_duplicate_id"] = potential_id
            observation["potential_duplicate_status"] = "Pending"
            observation["source_path"] = potential.get("source_path", "")
            new_potential.append(observation)
    if not retained_potential.empty or new_potential:
        master = pd.concat([master, retained_potential, pd.DataFrame(new_potential)], ignore_index=True, sort=False)
    if "arrival_date" in master:
        master["arrival_date"] = pd.to_datetime(master["arrival_date"], errors="coerce")
    for price_column in ("min_price", "max_price", "modal_price"):
        if price_column in master:
            master[price_column] = pd.to_numeric(master[price_column], errors="coerce")
    ml_batch_approvals = merge_ml_batch_approvals(ml_batch_approvals, master)
    master = apply_ml_readiness(master, ml_approvals, ml_batch_approvals)
    row_counts = {}
    for _, item in inventory.iterrows():
        try:
            row_counts[str(item.source_path)] = int(len(read_source(Path(item.source_path), settings.get("columns", {}))))
        except Exception:
            row_counts[str(item.source_path)] = 0
    file_statistics: dict[str, dict[str, int]] = {}
    if not incoming.empty:
        for path, group in incoming.groupby("_source_path", dropna=False):
            file_statistics[str(path)] = {
                "successfully_processed_rows": int(group.validation_status.isin(["Valid", "Needs Review"]).sum()),
                "invalid_rows": int(group.validation_status.eq("Invalid").sum()),
                "needs_review_rows": int(group.validation_status.eq("Needs Review").sum()),
            }
    def add_classification_counts(frame: pd.DataFrame, source_column: str, statistic: str) -> None:
        if frame.empty or source_column not in frame:
            return
        counts = frame[source_column].dropna().astype(str).value_counts()
        for source, count in counts.items():
            file_statistics.setdefault(source, {})[statistic] = int(count)
    add_classification_counts(reconciled["exact"], "duplicate_source_path", "exact_duplicate_rows")
    add_classification_counts(reconciled["conflicts"], "incoming_source_path", "conflicting_rows")
    add_classification_counts(reconciled["potential"], "source_path", "potential_duplicate_rows")
    for path, row_count in row_counts.items():
        stats = file_statistics.setdefault(path, {})
        stats["total_rows"] = int(row_count)
        for statistic in ("successfully_processed_rows", "invalid_rows", "needs_review_rows", "exact_duplicate_rows", "conflicting_rows", "potential_duplicate_rows"):
            stats.setdefault(statistic, 0)
    now_summary = {
        "run_id": run_id, "execution_timestamp": timestamp, "execution_mode": mode,
        "commodity_scope": commodity_scope, "files_processed": len(process_files),
        "input_files_discovered": len(files), "new_files": int(inventory.discovery_status.eq("new").sum()),
        "unchanged_files": int(inventory.discovery_status.eq("unchanged").sum()), "modified_files": int(inventory.discovery_status.eq("modified").sum()),
        "input_record_count": int(sum(row_counts.values())), "processed_record_count": len(incoming), "new_observation_count": len(reconciled["new"]),
        "exact_duplicate_count": len(reconciled["exact"]), "conflicting_observation_count": len(reconciled["conflicts"]),
        "potential_duplicate_count": len(reconciled["potential"]),
        "invalid_record_count": int(incoming.validation_status.eq("Invalid").sum()) if not incoming.empty else 0,
        "needs_review_record_count": int(incoming.validation_status.eq("Needs Review").sum()) if not incoming.empty else 0,
        "output_record_count": len(master),
        "output_valid_record_count": int(master.validation_status.eq("Valid").sum()) if not master.empty else 0,
        "output_needs_review_record_count": int(master.validation_status.eq("Needs Review").sum()) if not master.empty else 0,
        "output_invalid_record_count": int(master.validation_status.eq("Invalid").sum()) if not master.empty else 0,
        "ml_eligible_observation_count": int(master.ml_eligible.sum()) if not master.empty else 0,
        "ml_pending_observation_count": int(master.review_status.eq("Pending").sum()) if not master.empty else 0,
        "ml_rejected_observation_count": int(master.review_status.eq("Rejected").sum()) if not master.empty else 0,
        "ml_validation_exclusion_count": int(master.validation_status.ne("Valid").sum()) if not master.empty else 0,
        "ml_unit_exclusion_count": int(master.exclusion_reason.fillna("").str.contains("unit:").sum()) if not master.empty else 0,
        "ml_label_exclusion_count": int(master.exclusion_reason.fillna("").str.contains("unresolved_labels:").sum()) if not master.empty else 0,
        "ml_conflict_exclusion_count": int(master.exclusion_reason.fillna("").str.contains("unresolved_conflict").sum()) if not master.empty else 0,
        "ml_potential_duplicate_exclusion_count": int(master.exclusion_reason.fillna("").str.contains("potential_duplicate").sum()) if not master.empty else 0,
        "master_record_count_before": before, "master_record_count_after": len(master),
        "reconciliation_status": "passed", "config_version": settings.get("config_version")}
    processing_version = str(settings.get("config_version", "unknown"))
    processed_paths = {str(p.resolve()) for p in process_files}
    manifest_inventory = inventory[inventory.source_path.astype(str).isin(processed_paths)].copy()
    manifest = build_manifest(manifest_inventory, old_manifest, run_id, processing_version, file_statistics)
    history = pd.concat([old_history, pd.DataFrame([{k: now_summary.get(k, "") for k in HISTORY_FIELDS}])], ignore_index=True)
    if not conflicts.empty:
        decisions = conflicts[["conflict_id", "resolution_status", "resolution_notes"]].drop_duplicates("conflict_id", keep="last")
        if resolutions.empty:
            resolutions = decisions
        else:
            resolutions = pd.concat([resolutions, decisions], ignore_index=True).drop_duplicates("conflict_id", keep="last")
    unmapped_market = incoming.loc[incoming.get("market_mapping_status", pd.Series(index=incoming.index, dtype=str)).eq("UNMAPPED"), ["market_original", "district_original"]].drop_duplicates() if not incoming.empty else pd.DataFrame()
    unmapped_variety = incoming.loc[incoming.get("variety_mapping_status", pd.Series(index=incoming.index, dtype=str)).eq("UNMAPPED"), ["variety_original", "commodity_original"]].drop_duplicates() if not incoming.empty else pd.DataFrame()
    unmapped_commodity = incoming.loc[incoming.get("commodity_mapping_status", pd.Series(index=incoming.index, dtype=str)).ne("APPROVED"), ["commodity_original", "commodity_mapping_status"]].drop_duplicates() if not incoming.empty else pd.DataFrame()
    report_data = master.copy()
    report_data["arrival_date"] = pd.to_datetime(report_data.get("arrival_date"), errors="coerce")
    archive_dir = metadata_dir / "archive" / run_id
    staging = root / "data" / "interim" / f".staging-{run_id}"
    stage_reports = staging / "reports" / "data_quality"
    stage_figures = staging / "reports" / "figures"
    for directory in (stage_reports, stage_figures): directory.mkdir(parents=True, exist_ok=True)
    staged: dict[Path, Path] = {}
    staged_csv_counts: dict[str, int] = {}
    def write_csv(frame: pd.DataFrame, target: Path) -> None:
        temp = staging / target.relative_to(root)
        temp.parent.mkdir(parents=True, exist_ok=True)
        if len(frame.columns) == 0:
            raise ValueError(f"Refusing to stage a headerless CSV: {target}")
        frame.to_csv(temp, index=False)
        try:
            check = pd.read_csv(temp, dtype=object, keep_default_na=False)
        except Exception as exc:
            raise ValueError(f"Staged CSV cannot be read: {target}") from exc
        if list(check.columns) != list(frame.columns) or len(check) != len(frame):
            raise ValueError(f"Staged CSV failed schema/count validation: {target}")
        staged_csv_counts[str(target)] = len(check)
        staged[temp] = target
    master_export = master.copy()
    master_export["arrival_date"] = pd.to_datetime(master_export.get("arrival_date"), errors="coerce").dt.strftime("%Y-%m-%d")
    write_csv(master_export, agricultural_master_path)
    ml_export = master_export.loc[master_export.ml_eligible.astype(bool)].copy()
    write_csv(ml_export, ml_ready_path)
    commodity_master_paths = {}
    if "commodity" in master_export:
        for commodity_name, group in master_export.groupby("commodity", dropna=False, sort=True):
            commodity_slug = _commodity_slug(commodity_name)
            commodity_path = processed_dir / "commodities" / f"{commodity_slug}_master.csv"
            write_csv(group, commodity_path)
            commodity_master_paths[str(commodity_name)] = str(commodity_path)
    for commodity_key, alias_path in legacy_master_paths.items():
        subset = master_export.loc[master_export.get("commodity", pd.Series(index=master_export.index, dtype=str)).astype(str).map(normalize_label).eq(commodity_key)]
        if not subset.empty:
            write_csv(subset, alias_path)
    write_csv(master[master.validation_status.eq("Needs Review")], rejected_dir / "records_for_review.csv")
    write_csv(master[master.validation_status.eq("Invalid")], rejected_dir / "invalid_records.csv")
    write_csv(reconciled["sources"], source_path)
    write_csv(manifest, manifest_path)
    write_csv(history, history_path)
    write_csv(conflicts, conflicts_path)
    write_csv(resolutions, resolution_path)
    write_csv(resolution_audit, resolution_audit_path)
    write_csv(anomaly_approvals, anomaly_approvals_path)
    write_csv(ml_approvals, ml_approvals_path)
    write_csv(ml_batch_approvals, ml_batch_approvals_path)
    potential_export = reconciled["potential"]
    if potential_export.empty and len(potential_export.columns) == 0:
        potential_export = pd.DataFrame(columns=["classification", "record_id", "source_file", "source_path", "source_row_number", "reason", "incoming_record"])
    write_csv(potential_export, review_dir / "potential_duplicates.csv")
    labels = pd.concat([unmapped_market.assign(label_type="market"), unmapped_variety.assign(label_type="variety"), unmapped_commodity.assign(label_type="commodity")], ignore_index=True, sort=False)
    write_csv(labels, report_dir / "unmapped_labels.csv")
    report_path = generate(report_data, file_summary, pd.concat([reconciled["exact"], reconciled["conflicts"]], ignore_index=True, sort=False), anomalies,
                           unmapped_market, unmapped_variety, stage_reports, stage_figures, settings, run_id,
                           pd.DataFrame([{"run_id": run_id, "mode": mode, "timestamp": timestamp, **now_summary}]), unmapped_c=unmapped_commodity)
    report_summary_path = stage_reports / "pipeline_summary.json"
    report_summary = json.loads(report_summary_path.read_text(encoding="utf-8"))
    if report_summary.get("run_id") != run_id or int(report_summary.get("output_records", -1)) != len(master):
        raise ValueError("Staged processing summary does not match this run or master record count")
    with pd.ExcelFile(report_path) as workbook_check:
        if not workbook_check.sheet_names:
            raise ValueError("Staged quality report workbook has no sheets")
    legacy_report_paths = _legacy_outputs(settings, root, "report")
    for commodity_key, alias_path in legacy_report_paths.items():
        if report_data.get("commodity", pd.Series(dtype=str)).astype(str).map(normalize_label).eq(commodity_key).any():
            shutil.copy2(report_path, stage_reports / alias_path.name)
    inc_report = stage_reports / "incremental_ingestion_report.xlsx"
    before_labels = {field: set(old_master[field].dropna().astype(str)) if not old_master.empty and field in old_master else set() for field in ("commodity", "district", "market", "variety")}
    create_incremental_report(inc_report, now_summary, inventory,
        inventory[inventory.discovery_status.eq("unchanged") & ~inventory.processing_required], inventory[inventory.discovery_status.eq("modified")], reconciled, incoming, before_labels)
    inc_summary_path = stage_reports / "incremental_ingestion_summary.json"
    inc_summary_path.write_text(json.dumps(now_summary, indent=2), encoding="utf-8")
    # Include all staged report files and figures in the same archive/commit flow.
    for p in stage_reports.iterdir(): staged[p] = report_dir / p.name
    for p in stage_figures.iterdir(): staged[p] = root / "reports" / "figures" / p.name
    current_figure_names = {p.name for p in stage_figures.glob("*.png")}
    if (now_summary["output_valid_record_count"] + now_summary["output_needs_review_record_count"]
            + now_summary["output_invalid_record_count"] != now_summary["output_record_count"]):
        raise ValueError("Master validation-status counts do not reconcile")
    expected_csv_counts = {
        str(agricultural_master_path): len(master),
        str(ml_ready_path): int(master.ml_eligible.sum()) if not master.empty else 0,
        str(rejected_dir / "records_for_review.csv"): now_summary["output_needs_review_record_count"],
        str(rejected_dir / "invalid_records.csv"): now_summary["output_invalid_record_count"],
        str(conflicts_path): len(conflicts),
        str(manifest_path): len(manifest),
        str(anomaly_approvals_path): len(anomaly_approvals),
        str(ml_approvals_path): len(ml_approvals),
        str(ml_batch_approvals_path): len(ml_batch_approvals),
    }
    for target, expected_count in expected_csv_counts.items():
        if staged_csv_counts.get(target) != expected_count:
            raise ValueError(f"Staged output count does not match the latest run: {target}")
    # Preserve old files, then replace atomically one-by-one. Roll back all replacements on failure.
    archive_dir.mkdir(parents=True, exist_ok=True)
    active_staged: dict[Path, Path] = {}
    for temp, target in staged.items():
        if target.exists() and filecmp.cmp(temp, target, shallow=False):
            temp.unlink(missing_ok=True)
        else:
            active_staged[temp] = target
    changed: list[Path] = []
    backups: dict[Path, Path] = {}
    try:
        for target in active_staged.values():
            if target.exists():
                backup = archive_dir / target.relative_to(root)
                backup.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(target, backup)
                backups[target] = backup
        for temp, target in active_staged.items():
            target.parent.mkdir(parents=True, exist_ok=True)
            last_error = None
            for attempt in range(10):
                try:
                    os.replace(temp, target)
                    changed.append(target)
                    last_error = None
                    break
                except PermissionError as exc:
                    last_error = exc
                    time.sleep(0.4)
            if last_error is not None:
                # If a Windows watcher denies rename-over, try a direct copy after
                # waiting for the transient handle to close. The archived backup
                # remains available for rollback.
                for attempt in range(10):
                    try:
                        shutil.copy2(temp, target)
                        changed.append(target)
                        temp.unlink(missing_ok=True)
                        last_error = None
                        break
                    except PermissionError as exc:
                        last_error = exc
                        time.sleep(0.4)
                if last_error is not None:
                    raise last_error
    except Exception:
        for target in reversed(changed):
            if target in backups:
                restore_error = None
                for _ in range(10):
                    try:
                        shutil.copy2(backups[target], target)
                        restore_error = None
                        break
                    except PermissionError as exc:
                        restore_error = exc
                        time.sleep(0.4)
                if restore_error is not None:
                    raise RuntimeError(f"Failed to restore prior output {target}; backup remains at {backups[target]}") from restore_error
            elif target.exists():
                target.unlink()
        raise
    figure_root = root / "reports" / "figures"
    for obsolete_figure in figure_root.glob("*.png"):
        if obsolete_figure.name not in current_figure_names:
            archived_figure = archive_dir / "reports" / "figures" / obsolete_figure.name
            archived_figure.parent.mkdir(parents=True, exist_ok=True)
            if not archived_figure.exists():
                shutil.copy2(obsolete_figure, archived_figure)
            obsolete_figure.unlink()
    if legacy_master_path.exists():
        retired_backup = archive_dir / "data" / "processed" / legacy_master_path.name
        retired_backup.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(legacy_master_path, retired_backup)
        legacy_master_path.unlink()
    result = {**now_summary, "master_csv": str(master_path), "agricultural_master_csv": str(agricultural_master_path),
              "ml_ready_csv": str(ml_ready_path), "ml_approval_csv": str(ml_approvals_path),
              "ml_batch_approval_csv": str(ml_batch_approvals_path),
              "commodity_master_paths": commodity_master_paths, "conflicts_csv": str(conflicts_path),
              "incremental_report": str(report_dir / "incremental_ingestion_report.xlsx"),
              "provenance_csv": str(source_path)}
    LOGGER.info("Managed pipeline complete: %s", json.dumps(result))
    return result

