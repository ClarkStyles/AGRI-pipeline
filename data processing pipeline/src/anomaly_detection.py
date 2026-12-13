"""Robust per-series anomaly flags for price scale and temporal outliers."""
from __future__ import annotations
import numpy as np
import pandas as pd

SERIES = ["district", "market", "commodity", "variety", "price_unit"]


def detect_anomalies(frame: pd.DataFrame, settings: dict) -> pd.DataFrame:
    cfg = settings.get("anomaly", {})
    out = frame.copy()
    anomalies: list[dict] = []
    valid = out.dropna(subset=["arrival_date", "modal_price"]).sort_values("arrival_date")
    groups = valid.groupby([c for c in SERIES if c in valid], dropna=False, sort=False)
    for _, group in groups:
        prices = group.modal_price.astype(float)
        q1, q3 = prices.quantile(.25), prices.quantile(.75)
        iqr = q3 - q1
        low, high = q1 - float(cfg.get("iqr_multiplier", 1.5))*iqr, q3 + float(cfg.get("iqr_multiplier", 1.5))*iqr
        median = prices.rolling(int(cfg.get("rolling_window", 7)), center=True, min_periods=3).median()
        mad = (prices - median).abs().rolling(int(cfg.get("rolling_window", 7)), center=True, min_periods=3).median()
        score = .6745 * (prices - median).abs() / mad.replace(0, np.nan)
        poslist = list(group.index)
        for position, idx in enumerate(poslist):
            methods = []
            if prices.iloc[position] < low or prices.iloc[position] > high:
                methods.append("IQR")
            if pd.notna(score.iloc[position]) and score.iloc[position] > float(cfg.get("rolling_mad_threshold", 6.0)):
                methods.append("rolling_median_MAD")
            if methods:
                anomalies.append(_anomaly(out.loc[idx], "modal_price_statistical_outlier", "+".join(methods), "medium", "Verify against original AGMARKNET record and neighboring observations."))
    # Detect abrupt multiplicative scale changes against nearby observations within the same series.
    scale_thresholds = sorted(float(x) for x in cfg.get("scale_change_thresholds", [cfg.get("scale_ratio_threshold", 50)]))
    for _, group in groups:
        p = group.modal_price.astype(float)
        med = p.rolling(int(cfg.get("scale_window", 7)), center=True, min_periods=3).median()
        # Pairwise adjacent scale jumps also work for short series where a rolling
        # baseline cannot be estimated (for example, a two-row synthetic check).
        for i, idx in enumerate(group.index):
            base = med.iloc[i]
            ratio = max(p.iloc[i], base) / min(p.iloc[i], base) if base > 0 and p.iloc[i] > 0 else 0
            if len(p) > 1:
                neighbors = [p.iloc[j] for j in (i - 1, i + 1) if 0 <= j < len(p) and p.iloc[j] > 0]
                if neighbors:
                    ratio = max([ratio, *(max(p.iloc[i], other) / min(p.iloc[i], other) for other in neighbors)])
            if scale_thresholds and ratio >= scale_thresholds[0]:
                tier = next((threshold for threshold in reversed(scale_thresholds) if ratio >= threshold), scale_thresholds[0])
                tier_label = f"{tier:g}x"
                anomalies.append(_anomaly(out.loc[idx], "price_scale_inconsistency", f"abrupt_{tier_label}_scale_change", "high", f"Observed local price scale ratio is {ratio:.1f}x (at least {tier_label}); review source records. No value or unit correction was applied."))
    result = pd.DataFrame(anomalies)
    return result


def _anomaly(row: pd.Series, kind: str, method: str, severity: str, action: str) -> dict:
    return {"record_id": row.get("record_id"), "source_file": row.get("source_file"), "source_record_id": row.get("source_record_id"),
            "arrival_date": row.get("arrival_date"), "district_original": row.get("district_original"), "market_original": row.get("market_original"),
            "commodity_original": row.get("commodity_original"), "variety_original": row.get("variety_original"),
            "min_price_original": row.get("min_price_source", row.get("min_price")), "max_price_original": row.get("max_price_source", row.get("max_price")), "modal_price_original": row.get("modal_price_source", row.get("modal_price")),
            "anomaly_type": kind, "detection_method": method, "severity": severity, "suggested_verification_action": action}
