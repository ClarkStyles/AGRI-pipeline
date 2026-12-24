"""Explicit human review decisions and ML eligibility for master observations."""
from __future__ import annotations

import pandas as pd

ML_APPROVAL_COLUMNS = ["record_id", "review_status"]
ML_BATCH_APPROVAL_COLUMNS = ["source_name", "source_file", "commodity", "review_status"]
ML_REVIEW_STATUSES = {"Pending", "Approved", "Rejected"}
VERIFIED_UNIT_STATUSES = {"VERIFIED_SOURCE_UNIT_RETAINED", "CONVERTED_COMMON_CONFIGURATION"}


def merge_ml_approvals(existing: pd.DataFrame) -> pd.DataFrame:
    """Validate and retain explicit ML review decisions without auto-approving."""
    decisions = existing.copy()
    for column in ML_APPROVAL_COLUMNS:
        if column not in decisions:
            decisions[column] = ""
    decisions = decisions[ML_APPROVAL_COLUMNS].fillna("").astype(str)
    decisions["record_id"] = decisions.record_id.str.strip()
    decisions["review_status"] = decisions.review_status.str.strip().replace("", "Pending")
    invalid = sorted(set(decisions.review_status) - ML_REVIEW_STATUSES)
    if invalid:
        raise ValueError(f"Unsupported ML review status values: {invalid}")
    decisions = decisions.loc[decisions.record_id.ne("")]
    decisions = decisions.drop_duplicates("record_id", keep="last")
    return decisions.sort_values("record_id", kind="stable").reset_index(drop=True)


def merge_ml_batch_approvals(existing: pd.DataFrame, observations: pd.DataFrame | None = None) -> pd.DataFrame:
    """Validate explicit source-file and commodity cohort decisions."""
    decisions = existing.copy()
    for column in ML_BATCH_APPROVAL_COLUMNS:
        if column not in decisions:
            decisions[column] = ""
    decisions = decisions[ML_BATCH_APPROVAL_COLUMNS].fillna("").astype(str)
    for column in ML_BATCH_APPROVAL_COLUMNS:
        decisions[column] = decisions[column].str.strip()
    decisions["review_status"] = decisions.review_status.replace("", "Pending")
    if decisions[["source_name", "source_file", "commodity"]].eq("").any(axis=None):
        raise ValueError("Each ML batch decision must specify source_name, source_file, and commodity")
    invalid = sorted(set(decisions.review_status) - ML_REVIEW_STATUSES)
    if invalid:
        raise ValueError(f"Unsupported ML batch review status values: {invalid}")
    keys = ["source_name", "source_file", "commodity"]
    normalized_keys = decisions[keys].apply(lambda row: tuple(_cohort_text(value) for value in row), axis=1)
    if normalized_keys.duplicated(keep=False).any():
        raise ValueError("Duplicate ML batch approval cohorts found")
    if observations is not None and not observations.empty:
        observed_columns = [column for column in keys if column in observations.columns]
        if len(observed_columns) == len(keys):
            observed = observations[keys].fillna("").astype(str).drop_duplicates()
            existing_keys = set(normalized_keys)
            additions = []
            for _, row in observed.iterrows():
                key = tuple(_cohort_text(row[column]) for column in keys)
                if not all(key) or key in existing_keys:
                    continue
                existing_keys.add(key)
                additions.append({**row.to_dict(), "review_status": "Pending"})
            if additions:
                decisions = pd.concat([decisions, pd.DataFrame(additions)], ignore_index=True)
    return decisions.sort_values(keys, kind="stable").reset_index(drop=True)


def apply_ml_readiness(master: pd.DataFrame, decisions: pd.DataFrame,
                       batch_decisions: pd.DataFrame | None = None) -> pd.DataFrame:
    """Attach review state, eligibility, and explicit exclusion reasons."""
    result = master.copy()
    decision_by_id = dict(zip(decisions.record_id.astype(str), decisions.review_status.astype(str))) \
        if not decisions.empty else {}
    cohort_by_key = {}
    if batch_decisions is not None and not batch_decisions.empty:
        cohort_by_key = {
            tuple(_cohort_text(row.get(column, "")) for column in ("source_name", "source_file", "commodity")): str(row.review_status)
            for _, row in batch_decisions.iterrows()
        }
    if "record_id" not in result:
        result["record_id"] = ""
    for column in ("observation_conflict_id", "conflict_observation_record_id",
                   "conflict_resolution_status", "potential_duplicate_id", "potential_duplicate_status"):
        if column not in result:
            result[column] = ""
    reasons: list[str] = []
    effective_statuses: list[str] = []
    for _, row in result.iterrows():
        row_reasons: list[str] = []
        validation = str(row.get("validation_status", "Unknown") or "Unknown").strip()
        if validation != "Valid":
            row_reasons.append(f"validation:{validation}")

        flags = [flag.strip() for flag in str(row.get("validation_flags", "") or "").split(";") if flag.strip()]
        if "conflicting_observation_pending" in flags or str(row.get("conflict_resolution_status", "")).strip() == "Pending":
            row_reasons.append("unresolved_conflict")
        if ("potential_duplicate_observation" in flags
                or str(row.get("potential_duplicate_status", "")).strip() == "Pending"):
            row_reasons.append("potential_duplicate")
        unresolved_flags = [flag for flag in flags if flag != "statistical_anomaly"]
        if unresolved_flags:
            row_reasons.append("quality_flags:" + ";".join(unresolved_flags))

        unit = str(row.get("price_unit", "") or "").strip()
        if not unit or unit.casefold() in {"unknown", "nan", "none"}:
            row_reasons.append("unit:unknown")
        else:
            assumption = str(row.get("unit_assumption_status", "")).strip()
            conversion_status = str(row.get("unit_conversion_status", "")).strip()
            conversion_factor = pd.to_numeric(row.get("conversion_factor", None), errors="coerce")
            source_rule_verified = (assumption == "VERIFIED_SOURCE_RULE"
                and conversion_status == "VERIFIED_SOURCE_UNIT_RETAINED"
                and bool(str(row.get("unit_rule_id", "")).strip())
                and bool(str(row.get("unit_rule_version", "")).strip()))
            common_unit_verified = (assumption == "VERIFIED_COMMON_SOURCE_UNIT" and conversion_status in VERIFIED_UNIT_STATUSES) or source_rule_verified
            configured_commodity_conversion = (
                str(row.get("commodity_mapping_status", "")).strip().upper() == "APPROVED"
                and conversion_status == "CONVERTED"
                and bool(str(row.get("source_unit", "")).strip())
                and bool(str(row.get("standard_unit", "")).strip())
                and pd.notna(conversion_factor)
                and float(conversion_factor) > 0
            )
            if not (common_unit_verified or configured_commodity_conversion):
                row_reasons.append("unit:unverified")

        unresolved_labels = []
        for field, label in [("commodity_mapping_status", "commodity"),
                             ("market_mapping_status", "market"),
                             ("variety_mapping_status", "variety")]:
            status = row.get(field)
            if status is not None and not pd.isna(status) and str(status).strip().upper() != "APPROVED":
                unresolved_labels.append(label)
        for field, label in [("district", "district"), ("market", "market"),
                             ("commodity", "commodity"), ("variety", "variety")]:
            value = row.get(field)
            if value is None or pd.isna(value) or not str(value).strip():
                if label not in unresolved_labels:
                    unresolved_labels.append(label)
        if unresolved_labels:
            row_reasons.append("unresolved_labels:" + ",".join(unresolved_labels))

        record_id = str(row.get("record_id", ""))
        cohort_key = tuple(_cohort_text(row.get(column, "")) for column in ("source_name", "source_file", "commodity"))
        batch_status = cohort_by_key.get(cohort_key)
        if record_id in decision_by_id:
            review_status = decision_by_id[record_id]
        elif batch_status == "Approved":
            # A cohort approval is applied only after all automated gates pass.
            review_status = "Approved" if not row_reasons else "Pending"
        else:
            review_status = batch_status or "Pending"
        effective_statuses.append(review_status)
        if review_status != "Approved":
            row_reasons.append(f"review:{review_status.casefold()}")
        reasons.append(";".join(dict.fromkeys(row_reasons)))

    result["review_status"] = effective_statuses
    result["exclusion_reason"] = reasons
    result["ml_eligible"] = result.exclusion_reason.eq("")
    return result


def _cohort_text(value: object) -> str:
    return " ".join(str(value or "").strip().casefold().split())
