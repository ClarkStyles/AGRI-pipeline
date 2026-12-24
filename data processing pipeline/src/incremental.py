"""File manifests, stable observation reconciliation, provenance, and run reports."""
from __future__ import annotations

import hashlib
import json
import logging
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from .ingestion import discover_files, read_source
from .schema import PRICE_COLUMNS

LOGGER = logging.getLogger(__name__)
MANIFEST_FIELDS = ["file_id", "source_filename", "source_path", "file_hash", "commodity_scope", "file_size", "ingestion_timestamp", "last_modified_timestamp", "total_rows", "successfully_processed_rows", "invalid_rows", "needs_review_rows", "exact_duplicate_rows", "conflicting_rows", "potential_duplicate_rows", "processing_status", "processing_version"]
SOURCE_FIELDS = ["logical_observation_key", "record_id", "source_filename", "source_path", "source_row_number", "source_file_hash", "ingestion_run_id", "ingestion_timestamp", "source_data_values"]
HISTORY_FIELDS = ["run_id", "execution_timestamp", "execution_mode", "commodity_scope", "files_processed", "input_record_count", "processed_record_count", "new_observation_count", "exact_duplicate_count", "conflicting_observation_count", "potential_duplicate_count", "invalid_record_count", "needs_review_record_count", "master_record_count_before", "master_record_count_after", "config_version", "reconciliation_status"]
RESOLUTION_STATUSES = {"Pending", "Verified Existing", "Verified Incoming", "Both Valid", "Invalid Existing", "Invalid Incoming"}
OBSERVATION_FIELDS = ["arrival_date", "state", "district", "market", "commodity", "variety"]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def observation_key(row: pd.Series | dict[str, Any]) -> str | None:
    """Return normalized stable key; incomplete identity is deliberately unkeyed."""
    values = []
    for field in OBSERVATION_FIELDS:
        value = row.get(field)
        if pd.isna(value) or not str(value).strip():
            return None
        if field == "arrival_date":
            try:
                value = pd.Timestamp(value).strftime("%Y-%m-%d")
            except (ValueError, TypeError):
                return None
        else:
            value = " ".join(str(value).strip().split()).casefold()
        values.append(value)
    encoded = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def stable_record_id(key: str) -> str:
    return "obs_" + key[:24]


def _read_csv(path: Path, columns: list[str] | None = None) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame(columns=columns or [])
    try:
        return pd.read_csv(path, dtype=object, keep_default_na=False)
    except pd.errors.EmptyDataError:
        return pd.DataFrame(columns=columns or [])


def scan_manifest(files: list[Path], old_manifest: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, str]]:
    """Classify paths by content hash and path history without treating names as identity."""
    old_hashes = set(old_manifest.get("file_hash", pd.Series(dtype=str)).astype(str))
    path_latest: dict[str, str] = {}
    if not old_manifest.empty:
        for _, row in old_manifest.iterrows():
            source = str(row.get("source_path", ""))
            digest = str(row.get("file_hash", ""))
            path_latest[source] = digest
    inventory, statuses = [], {}
    for path in files:
        absolute = str(path.resolve())
        digest = file_sha256(path)
        if absolute in path_latest:
            status = "unchanged" if path_latest[absolute] == digest else "modified"
        else:
            status = "unchanged" if digest in old_hashes else "new"
        statuses[absolute] = status
        stat = path.stat()
        inventory.append({"file_id": digest, "source_filename": path.name, "source_path": absolute,
                          "file_hash": digest, "file_size": stat.st_size,
                          "last_modified_timestamp": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(),
                          "discovery_status": status})
    return pd.DataFrame(inventory), statuses


def files_for_scope(inventory: pd.DataFrame, files: list[Path], statuses: dict[str, str],
                    manifest: pd.DataFrame, mode: str, commodity: str | None) -> tuple[list[Path], str]:
    """Choose files needing processing for this commodity scope.

    A '*' manifest scope means the entire file was processed, so later commodity
    scoped runs can safely skip it. Partial scopes remain independently ingestible.
    """
    scope = " ".join(str(commodity).strip().casefold().split()) if commodity else "*"
    inventory["commodity_scope"] = scope
    by_hash: dict[str, set[str]] = {}
    if not manifest.empty:
        for _, row in manifest.iterrows():
            by_hash.setdefault(str(row.get("file_hash", "")), set()).add(str(row.get("commodity_scope", "")))
    selected = []
    for path in files:
        absolute = str(path.resolve())
        processed_scopes = by_hash.get(str(inventory.loc[inventory.source_path.eq(absolute), "file_hash"].iloc[0]), set())
        if mode == "full" or statuses.get(absolute) in {"new", "modified"}:
            selected.append(path)
        elif "*" not in processed_scopes and scope not in processed_scopes:
            selected.append(path)
    selected_paths = {str(p.resolve()) for p in selected}
    inventory["processing_required"] = inventory.source_path.astype(str).isin(selected_paths)
    return selected, scope


def ingest_paths(paths: list[Path], settings: dict, run_id: str, commodity: str | None = None,
                 district: str | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    frames, summary = [], []
    timestamp = utc_now()
    for path in paths:
        file_hash = file_sha256(path)
        data = read_source(path, settings.get("columns", {}))
        data["_source_row"] = data["_source_row"].astype(int)
        data["_source_path"] = str(path.resolve())
        data["_source_file_hash"] = file_hash
        data["_ingestion_run_id"] = run_id
        data["_ingestion_timestamp"] = timestamp
        data["state"] = data["state"].where(data["state"].notna(), settings.get("state", "Assam"))
        frames.append(data)
        summary.append({"source_file": path.name, "source_path": str(path.resolve()), "file_hash": file_hash,
                        "status": "processed", "input_rows": len(data), "error": ""})
    if not frames:
        return pd.DataFrame(), pd.DataFrame(summary)
    data = pd.concat(frames, ignore_index=True)
    data["record_id"] = ["src_" + hashlib.sha256(f"{file_hash}|{row_number}".encode()).hexdigest()[:20]
                         for file_hash, row_number in zip(data["_source_file_hash"], data["_source_row"])]
    from .cleaning import clean_types
    from .standardization import standardize
    from .standardization import normalize_label
    data = clean_types(data)
    config_dir = Path(settings["_config_dir"])
    data, _, _ = standardize(data, config_dir, settings.get("unit_configuration"), settings.get("source_unit_rules"))
    if commodity:
        target_commodity = normalize_label(commodity)
        match = data.commodity.astype(str).map(normalize_label).eq(target_commodity)
        match |= data.commodity_original.astype(str).map(normalize_label).eq(target_commodity)
        data = data[match].copy()
    if district:
        target_district = normalize_label(district)
        data = data[data.district.astype(str).map(normalize_label).eq(target_district)].copy()
    from .validation import validate
    data, _ = validate(data, settings)
    from .anomaly_detection import detect_anomalies
    anomalies = detect_anomalies(data, settings)
    if not anomalies.empty:
        ids = set(anomalies.record_id.dropna().astype(str))
        mask = data.record_id.astype(str).isin(ids)
        data.loc[mask & data.validation_status.eq("Valid"), "validation_status"] = "Needs Review"
        data.loc[mask, "validation_flags"] = data.loc[mask, "validation_flags"].map(lambda s: (s + ";" if s else "") + "statistical_anomaly")
    return data.reset_index(drop=True), pd.DataFrame(summary)


def _price_equal(left: pd.Series, right: pd.Series) -> bool:
    if str(left.get("price_unit", "UNKNOWN")).strip().casefold() != str(right.get("price_unit", "UNKNOWN")).strip().casefold():
        return False
    for field in PRICE_COLUMNS:
        a, b = pd.to_numeric(left.get(field), errors="coerce"), pd.to_numeric(right.get(field), errors="coerce")
        if pd.isna(a) and pd.isna(b):
            continue
        if pd.isna(a) or pd.isna(b) or float(a) != float(b):
            return False
    return True


def _json_record(row: pd.Series) -> str:
    return json.dumps({k: (None if pd.isna(v) else v) for k, v in row.items() if not str(k).startswith("_")}, default=str, ensure_ascii=False)


def reconcile(existing: pd.DataFrame, incoming: pd.DataFrame, existing_sources: pd.DataFrame,
              run_id: str, resolutions: pd.DataFrame | None = None) -> dict[str, Any]:
    """Deduplicate by full logical key; retain conflicting versions outside master."""
    master = existing.copy()
    for col in incoming.columns:
        if col not in master:
            master[col] = pd.NA
    if "arrival_date" in master:
        master["arrival_date"] = pd.to_datetime(master["arrival_date"], errors="coerce")
    master_rows: dict[str, pd.Series] = {}
    for _, row in master.iterrows():
        key = observation_key(row)
        if key and key not in master_rows:
            row = row.copy()
            row["record_id"] = stable_record_id(key)
            row["logical_observation_key"] = key
            master_rows[key] = row
    sources = existing_sources.copy()
    known_source_ids = set(sources.get("record_id", pd.Series(dtype=str)).astype(str))
    for key, row in master_rows.items():
        record_id = str(row.get("record_id"))
        if record_id not in known_source_ids:
            source_record = {"logical_observation_key": key, "record_id": record_id,
                "source_filename": row.get("source_file", ""), "source_path": row.get("source_path", ""),
                "source_row_number": row.get("source_row_number", ""), "source_file_hash": row.get("source_file_hash", ""),
                "ingestion_run_id": row.get("ingestion_run_id", "legacy-migration"),
                "ingestion_timestamp": row.get("ingestion_timestamp", ""), "source_data_values": _json_record(row)}
            sources = pd.concat([sources, pd.DataFrame([source_record])], ignore_index=True, sort=False)
    new_rows, exact_rows, conflict_rows, potential_rows, source_rows = [], [], [], [], []
    conflict_existing_ids = set()
    for _, row in incoming.iterrows():
        key = observation_key(row)
        if key is None:
            potential_id = hashlib.sha256(f"{row.get('_source_file_hash')}|{row.get('_source_row')}".encode()).hexdigest()[:24]
            row = row.copy()
            row["record_id"] = "potential_" + potential_id
            potential_rows.append({"classification": "POTENTIAL DUPLICATE", "record_id": row.get("record_id"), "source_file": row.get("source_file"), "source_path": row.get("_source_path"), "source_row_number": row.get("_source_row"), "reason": "One or more logical key fields are missing or invalid", "incoming_record": _json_record(row)})
            source_rows.append(_source_entry(row, "", str(row["record_id"]), run_id))
            continue
        record_id = stable_record_id(key)
        row = row.copy()
        row["record_id"] = record_id
        row["logical_observation_key"] = key
        existing_row = master_rows.get(key)
        source_rows.append(_source_entry(row, key, record_id, run_id))
        if existing_row is None:
            new_rows.append(row)
            master_rows[key] = row
            continue
        if _price_equal(existing_row, row):
            exact_rows.append({"observation_key": key, "record_id": record_id, "existing_source": existing_row.get("source_file"), "duplicate_source": row.get("source_file"), "duplicate_source_path": row.get("_source_path"), "duplicate_source_row": row.get("_source_row"), "classification": "EXACT DUPLICATE"})
            continue
        fingerprint = {"key": key, "existing_prices": [existing_row.get(c) for c in PRICE_COLUMNS],
                       "incoming_prices": [row.get(c) for c in PRICE_COLUMNS],
                       "existing_source": existing_row.get("source_file"), "incoming_source": row.get("source_file")}
        conflict_id = hashlib.sha256(json.dumps(fingerprint, default=str, sort_keys=True).encode()).hexdigest()[:24]
        status, notes = "Pending", ""
        if resolutions is not None and not resolutions.empty and "conflict_id" in resolutions.columns:
            match = resolutions.loc[resolutions["conflict_id"].astype(str).eq(conflict_id)]
            if not match.empty:
                status = str(match.iloc[-1].get("resolution_status", "Pending") or "Pending")
                notes = str(match.iloc[-1].get("resolution_notes", "") or "")
                if status not in RESOLUTION_STATUSES:
                    raise ValueError(f"Invalid conflict resolution status for {conflict_id}: {status}")
                if status == "Verified Incoming":
                    master_rows[key] = row
                elif status == "Invalid Existing":
                    master_rows[key] = row
                # Existing remains master for Pending, Verified Existing, Both Valid, Invalid Incoming.
        conflict_existing_ids.add(record_id)
        conflict_rows.append({"conflict_id": conflict_id, "observation_key": key, "record_id": record_id,
            "existing_record": _json_record(existing_row), "incoming_record": _json_record(row),
            "existing_source": existing_row.get("source_file"), "incoming_source": row.get("source_file"), "incoming_source_path": row.get("_source_path"), "incoming_source_row": row.get("_source_row"),
            "existing_modal_price": existing_row.get("modal_price"), "incoming_modal_price": row.get("modal_price"),
            "existing_min_price": existing_row.get("min_price"), "incoming_min_price": row.get("min_price"),
            "existing_max_price": existing_row.get("max_price"), "incoming_max_price": row.get("max_price"),
            "price_difference": _difference(existing_row.get("modal_price"), row.get("modal_price")),
            "min_price_difference": _difference(existing_row.get("min_price"), row.get("min_price")),
            "max_price_difference": _difference(existing_row.get("max_price"), row.get("max_price")),
            "conflict_type": "revised_historical_observation", "resolution_status": status, "resolution_notes": notes,
            "existing_ingestion_timestamp": _source_time(sources, record_id), "incoming_ingestion_timestamp": row.get("_ingestion_timestamp")})
    master_out = pd.DataFrame(list(master_rows.values()))
    if not master_out.empty:
        master_out["arrival_date"] = pd.to_datetime(master_out["arrival_date"], errors="coerce").dt.strftime("%Y-%m-%d")
        master_out = master_out.sort_values(["arrival_date", "state", "district", "market", "commodity", "variety"], kind="stable", na_position="last").reset_index(drop=True)
    source_out = pd.concat([sources, pd.DataFrame(source_rows)], ignore_index=True, sort=False)
    if not source_out.empty:
        source_out = source_out.drop_duplicates(subset=["logical_observation_key", "source_path", "source_file_hash", "source_row_number"], keep="first")
    return {"master": master_out, "sources": source_out, "new": pd.DataFrame(new_rows), "exact": pd.DataFrame(exact_rows),
            "conflicts": pd.DataFrame(conflict_rows), "potential": pd.DataFrame(potential_rows),
            "conflict_record_ids": conflict_existing_ids}


def _source_entry(row: pd.Series, key: str, record_id: str, run_id: str) -> dict[str, Any]:
    return {"logical_observation_key": key, "record_id": record_id, "source_filename": row.get("source_file"),
            "source_path": row.get("_source_path", ""), "source_row_number": row.get("_source_row"),
            "source_file_hash": row.get("_source_file_hash", ""), "ingestion_run_id": row.get("_ingestion_run_id", run_id),
            "ingestion_timestamp": row.get("_ingestion_timestamp", utc_now()), "source_data_values": _json_record(row)}


def _source_time(sources: pd.DataFrame, record_id: str) -> str:
    if sources.empty or "record_id" not in sources:
        return ""
    rows = sources.loc[sources.record_id.astype(str).eq(str(record_id))]
    return str(rows.iloc[-1].get("ingestion_timestamp", "")) if not rows.empty else ""


def _difference(old: Any, new: Any) -> Any:
    a, b = pd.to_numeric(old, errors="coerce"), pd.to_numeric(new, errors="coerce")
    return float(b - a) if pd.notna(a) and pd.notna(b) else ""


def build_manifest(inventory: pd.DataFrame, old: pd.DataFrame, run_id: str, processing_version: str,
                   file_statistics: dict[str, dict[str, int]] | None = None) -> pd.DataFrame:
    old_rows = old.to_dict("records") if not old.empty else []
    latest_indices: dict[tuple[str, str], int] = {}
    for index, row in enumerate(old_rows):
        latest_indices[(str(row.get("source_path", "")), str(row.get("commodity_scope", "")))] = index
    old_rows = [row for index, row in enumerate(old_rows)
                if latest_indices[(str(row.get("source_path", "")), str(row.get("commodity_scope", "")))] == index]
    # The manifest represents the latest state per path and ingestion scope.
    # A changed content hash replaces the prior manifest row for that file.
    positions = {(str(x.get("source_path", "")), str(x.get("commodity_scope", ""))): i for i, x in enumerate(old_rows)}
    now = utc_now()
    for _, item in inventory.iterrows():
        digest = str(item.file_hash)
        scope = str(item.get("commodity_scope", "*"))
        identity = (str(item.source_path), scope)
        stats = (file_statistics or {}).get(str(item.source_path), {})
        entry = {"file_id": digest, "source_filename": item.source_filename, "source_path": item.source_path,
            "file_hash": digest, "commodity_scope": scope, "file_size": item.file_size, "ingestion_timestamp": now,
            "last_modified_timestamp": item.last_modified_timestamp,
            "total_rows": stats.get("total_rows", ""),
            "successfully_processed_rows": stats.get("successfully_processed_rows", ""),
            "invalid_rows": stats.get("invalid_rows", ""),
            "needs_review_rows": stats.get("needs_review_rows", ""),
            "exact_duplicate_rows": stats.get("exact_duplicate_rows", ""),
            "conflicting_rows": stats.get("conflicting_rows", ""),
            "potential_duplicate_rows": stats.get("potential_duplicate_rows", ""),
            "processing_status": "processed", "processing_version": processing_version}
        if identity in positions:
            old_rows[positions[identity]].update(entry)
        else:
            positions[identity] = len(old_rows)
            old_rows.append(entry)
    return pd.DataFrame(old_rows, columns=MANIFEST_FIELDS)


def create_incremental_report(path: Path, summary: dict[str, Any], inventory: pd.DataFrame, skipped: pd.DataFrame,
                              modified: pd.DataFrame, result: dict[str, Any], incoming: pd.DataFrame,
                              before_labels: dict[str, set[str]] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    date_rows = result["new"].dropna(subset=["arrival_date"]).copy() if not result["new"].empty else pd.DataFrame()
    coverage = date_rows.groupby(["district", "market", "commodity", "variety"], dropna=False).arrival_date.agg(first_date="min", last_date="max", input_rows="size").reset_index() if not date_rows.empty else pd.DataFrame()
    master = result["master"]
    with pd.ExcelWriter(path, engine="openpyxl") as writer:
        pd.DataFrame([summary]).to_excel(writer, sheet_name="Run_Summary", index=False)
        inventory.loc[inventory.discovery_status.eq("new") | (inventory.discovery_status.eq("unchanged") & inventory.processing_required)].to_excel(writer, sheet_name="New_Files", index=False)
        skipped.to_excel(writer, sheet_name="Skipped_Files", index=False)
        modified.to_excel(writer, sheet_name="Modified_Files", index=False)
        result["new"].to_excel(writer, sheet_name="New_Observations", index=False)
        result["exact"].to_excel(writer, sheet_name="Exact_Duplicates", index=False)
        result["conflicts"].to_excel(writer, sheet_name="Conflicting_Observations", index=False)
        result["potential"].to_excel(writer, sheet_name="Potential_Duplicates", index=False)
        (incoming.loc[incoming.validation_status.eq("Invalid")] if not incoming.empty else incoming).to_excel(writer, sheet_name="Invalid_Records", index=False)
        for sheet, field in [("New_Commodities", "commodity"), ("New_Districts", "district"), ("New_Markets", "market"), ("New_Varieties", "variety")]:
            seen = (before_labels or {}).get(field, set())
            values = sorted(set(incoming[field].dropna().astype(str)) - seen) if not incoming.empty else []
            pd.DataFrame({field: values}).to_excel(writer, sheet_name=sheet, index=False)
        coverage.to_excel(writer, sheet_name="New_Date_Coverage", index=False)
        pd.DataFrame([{"master_before": summary["master_record_count_before"], "added": summary["new_observation_count"],
                       "master_after": summary["master_record_count_after"], "exact_duplicates": summary["exact_duplicate_count"],
                       "conflicts": summary["conflicting_observation_count"], "potential_duplicates": summary.get("potential_duplicate_count", 0)}]).to_excel(writer, sheet_name="Reconciliation_Summary", index=False)


def prepare_conflicts(existing: pd.DataFrame, incoming: pd.DataFrame, sources: pd.DataFrame, run_id: str,
                      resolution_path: Path | pd.DataFrame) -> dict[str, Any]:
    resolutions = resolution_path.copy() if isinstance(resolution_path, pd.DataFrame) else _read_csv(resolution_path)
    return reconcile(existing, incoming, sources, run_id, resolutions)

