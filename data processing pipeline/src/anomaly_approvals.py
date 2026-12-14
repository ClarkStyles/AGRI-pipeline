"""Persistent, minimal approvals for statistical anomaly findings."""
from __future__ import annotations

import hashlib
import json

import pandas as pd

from .incremental import observation_key, stable_record_id

APPROVAL_COLUMNS = ["source_csv_file", "record_id", "anomaly_type", "status"]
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


def merge_anomaly_approvals(existing: pd.DataFrame, anomalies: pd.DataFrame) -> pd.DataFrame:
    """Add newly detected categories as Pending and retain all saved decisions."""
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
    rows = [{"source_csv_file": detected.get(key, filenames.get(key, "")),
             "record_id": key[0], "anomaly_type": key[1], "status": status}
            for key, status in decisions.items()]
    if not rows:
        return pd.DataFrame(columns=APPROVAL_COLUMNS)
    return pd.DataFrame(rows, columns=APPROVAL_COLUMNS).sort_values(
        ["source_csv_file", "record_id", "anomaly_type"], kind="stable").reset_index(drop=True)


def apply_anomaly_approvals(frame: pd.DataFrame, anomalies: pd.DataFrame,
                            approvals: pd.DataFrame) -> pd.DataFrame:
    """Keep flagged anomalies in review unless every current category is approved.

    Approval only retains the pre-anomaly status. Structural, logical, and other
    review findings therefore continue to control the final validation status.
    """
    result = frame.copy()
    if anomalies.empty or result.empty:
        return result
    category_status = {(str(row.record_id), str(row.anomaly_type)): str(row.status)
                       for _, row in approvals.iterrows()}
    by_record: dict[str, set[str]] = {}
    for _, anomaly in anomalies.iterrows():
        record_id = str(anomaly.get("record_id", "") or "").strip()
        if record_id:
            by_record.setdefault(record_id, set()).update(anomaly_categories(anomaly))
    anomaly_ids = set(by_record)
    record_ids = result.record_id.astype(str)
    for record_id, categories in by_record.items():
        mask = record_ids.eq(record_id)
        flags = result.loc[mask, "validation_flags"].fillna("").astype(str)
        result.loc[mask, "validation_flags"] = flags.map(
            lambda value: ";".join(dict.fromkeys([*filter(None, value.split(";")), "statistical_anomaly"])))
        approved = bool(categories) and all(category_status.get((record_id, category)) == "Approved"
                                            for category in categories)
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
