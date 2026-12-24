"""Persistent, minimal approvals for statistical anomaly findings."""
from __future__ import annotations

import hashlib
import json
import logging

import pandas as pd

from .incremental import observation_key, stable_record_id

LOGGER = logging.getLogger(__name__)
APPROVAL_COLUMNS = ["source_csv_file", "row_number", "record_id", "anomaly_type", "status"]
APPROVAL_STATUSES = {"Pending", "Approved", "Rejected"}


def ensure_stable_record_ids(frame: pd.DataFrame) -> pd.DataFrame:
    """Use logical observation IDs; hash semantic values for incomplete keys."""
    result = frame.copy()

    def stable_id(row: pd.Series) -> str:
        key = observation_key(row)
        if key:
            return stable_record_id(key)
        fields = ("arrival_date", "state", "district", "market", "commodity", "variety",
                  "min_price", "max_price", "modal_price", "price_unit")
        values = {field: (None if pd.isna(row.get(field)) else str(row.get(field)).strip()) for field in fields}
        digest = hashlib.sha256(json.dumps(values, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()
        return "obs_" + digest[:24]

    result["record_id"] = result.apply(stable_id, axis=1)
    return result


def anomaly_categories(anomaly: pd.Series) -> list[str]:
    kind = str(anomaly.get("anomaly_type", ""))
    method = str(anomaly.get("detection_method", ""))
    categories = []
    if kind == "price_scale_inconsistency":
        categories.append("Price Scale Anomaly")
    if "IQR" in method:
        categories.append("IQR outlier")
    if "rolling_median_MAD" in method:
        categories.append("Rolling MAD outlier")
    return categories


def _current_locations(provenance: pd.DataFrame | None,
                       current_files: pd.DataFrame | None) -> dict[str, set[tuple[str, str]]]:
    if provenance is None:
        return {}
    sources = provenance.copy()
    if current_files is not None:
        if not current_files.empty and {"source_path", "file_hash"}.issubset(current_files.columns):
            active = {(str(row.source_path), str(row.file_hash)): str(row.get("source_filename", ""))
                      for _, row in current_files.iterrows()}
            if not {"source_path", "source_file_hash"}.issubset(sources.columns):
                return {}
            sources = sources.loc[[
                (str(row.source_path), str(row.source_file_hash)) in active
                for _, row in sources.iterrows()
            ]].copy()
            sources["_approval_filename"] = [
                active.get((str(row.source_path), str(row.source_file_hash)), "")
                for _, row in sources.iterrows()
            ]
        else:
            sources = sources.iloc[0:0].copy()
    else:
        sources["_approval_filename"] = sources.get("source_filename", sources.get("source_file", ""))
    row_column = "source_row_number" if "source_row_number" in sources else "_source_row"
    if "record_id" not in sources or row_column not in sources:
        return {}
    locations: dict[str, set[tuple[str, str]]] = {}
    for _, row in sources.iterrows():
        record_id = str(row.get("record_id", "")).strip()
        filename = str(row.get("_approval_filename", "")).strip()
        raw_row = str(row.get(row_column, "")).strip()
        try:
            number = int(float(raw_row))
        except (TypeError, ValueError, OverflowError):
            continue
        if not record_id or not filename or number < 2:
            continue
        locations.setdefault(record_id, set()).add((filename, str(number)))
    return locations


def _resolve_location(record_id: str, preferred_filename: str,
                      locations: dict[str, set[tuple[str, str]]]) -> tuple[str, str] | None:
    candidates = locations.get(record_id, set())
    if not candidates:
        return None
    preferred = {(filename, number) for filename, number in candidates
                 if filename.casefold() == preferred_filename.casefold()}
    selected = preferred if preferred else candidates
    return next(iter(selected)) if len(selected) == 1 else None


def merge_anomaly_approvals(existing: pd.DataFrame, anomalies: pd.DataFrame,
                            provenance: pd.DataFrame | None = None,
                            current_files: pd.DataFrame | None = None) -> pd.DataFrame:
    """Add new detections as Pending, retain decisions, and refresh source rows."""
    current = existing.copy()
    for column in APPROVAL_COLUMNS:
        if column not in current:
            current[column] = ""
    current = current[APPROVAL_COLUMNS].fillna("").astype(str)
    if not current.empty:
        invalid_statuses = sorted(set(current.status) - APPROVAL_STATUSES - {""})
        if invalid_statuses:
            raise ValueError(f"Unsupported statistical anomaly approval status: {invalid_statuses}")
        current.loc[current.status.eq(""), "status"] = "Pending"

    decisions: dict[tuple[str, str], str] = {}
    for _, row in current.iterrows():
        key = (row.record_id.strip(), row.anomaly_type.strip())
        if all(key):
            decisions[key] = row.status
    filenames = { (row.record_id.strip(), row.anomaly_type.strip()): row.source_csv_file.strip()
                  for _, row in current.iterrows() }
    row_numbers = {(row.record_id.strip(), row.anomaly_type.strip()): row.row_number.strip()
                   for _, row in current.iterrows()}
    detected: dict[tuple[str, str], str] = {}
    for _, anomaly in anomalies.iterrows():
        record_id = str(anomaly.get("record_id", "") or "").strip()
        if not record_id:
            continue
        source_file = str(anomaly.get("source_file", "") or "").strip()
        for category in anomaly_categories(anomaly):
            key = (record_id, category)
            detected[key] = source_file or filenames.get(key, "")
            decisions.setdefault(key, "Pending")
    locations = _current_locations(provenance, current_files)
    refresh_locations = provenance is not None
    rows = []
    unresolved = 0
    for key, status in decisions.items():
        filename = detected.get(key, filenames.get(key, ""))
        row_number = row_numbers.get(key, "")
        if refresh_locations:
            location = _resolve_location(key[0], filename, locations)
            if location is None:
                row_number = ""
                unresolved += 1
            else:
                filename, row_number = location
        rows.append({"source_csv_file": filename, "row_number": row_number,
                     "record_id": key[0], "anomaly_type": key[1], "status": status})
    if unresolved:
        LOGGER.warning("Could not match %d anomaly approval row number(s) to one current source row; row_number left blank for investigation", unresolved)
    if not rows:
        return pd.DataFrame(columns=APPROVAL_COLUMNS)
    return pd.DataFrame(rows, columns=APPROVAL_COLUMNS).sort_values(
        ["source_csv_file", "record_id", "anomaly_type"], kind="stable").reset_index(drop=True)


def apply_anomaly_approvals(frame: pd.DataFrame, anomalies: pd.DataFrame,
                            approvals: pd.DataFrame) -> pd.DataFrame:
    """Apply saved decisions even when a previously detected anomaly is not redetected.

    Pending and Rejected decisions keep records out of trusted analysis. An
    Approved decision only restores Valid when no other validation findings
    remain; structural and logical failures stay Invalid.
    """
    result = frame.copy()
    if result.empty or "record_id" not in result:
        return result
    category_status = {(str(row.record_id), str(row.anomaly_type)): str(row.status)
                       for _, row in approvals.iterrows()} if not approvals.empty else {}
    saved_statuses: dict[str, set[str]] = {}
    for _, row in approvals.iterrows():
        record_id = str(row.get("record_id", "")).strip()
        status = str(row.get("status", "Pending")).strip() or "Pending"
        if record_id:
            saved_statuses.setdefault(record_id, set()).add(status)
    by_record: dict[str, set[str]] = {}
    for _, anomaly in (anomalies.iterrows() if not anomalies.empty else []):
        record_id = str(anomaly.get("record_id", "") or "").strip()
        if record_id:
            by_record.setdefault(record_id, set()).update(anomaly_categories(anomaly))
    affected_ids = set(by_record) | set(saved_statuses)
    record_ids = result.record_id.astype(str)
    for record_id in affected_ids:
        mask = record_ids.eq(record_id)
        categories = by_record.get(record_id, set())
        flags = result.loc[mask, "validation_flags"].fillna("").astype(str)
        result.loc[mask, "validation_flags"] = flags.map(
            lambda value: ";".join(dict.fromkeys([*filter(None, value.split(";")), "statistical_anomaly"])))
        statuses = saved_statuses.get(record_id, set())
        approved = bool(categories or statuses) \
            and all(status == "Approved" for status in statuses) \
            and all(category_status.get((record_id, category)) == "Approved" for category in categories)
        if approved:
            # The ingestion path may already have marked the record Needs Review
            # for the anomaly. Restore Valid only when no other validation or
            # conflict flags remain; structural failures stay Invalid.
            review = mask & result.validation_status.eq("Needs Review")
            other_findings = result.validation_flags.fillna("").astype(str).map(
                lambda value: any(flag and flag != "statistical_anomaly" for flag in value.split(";")))
            result.loc[review & ~other_findings, "validation_status"] = "Valid"
        else:
            result.loc[mask & result.validation_status.eq("Valid"), "validation_status"] = "Needs Review"
    return result
