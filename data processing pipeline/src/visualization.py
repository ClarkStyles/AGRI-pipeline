"""Generate the pipeline's two analytical price visualisations."""
from __future__ import annotations

import re
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd


def gap_segments(frame: pd.DataFrame, max_gap_days: int = 60) -> list[pd.DataFrame]:
    """Split observed monthly points without filling missing dates or prices."""
    if max_gap_days < 0:
        raise ValueError("max_gap_days must be non-negative")
    if frame.empty:
        return []
    ordered = frame.copy()
    ordered["arrival_date"] = pd.to_datetime(ordered.arrival_date, errors="coerce")
    price_column = "median_price" if "median_price" in ordered else "modal_price"
    ordered = ordered.dropna(subset=["arrival_date", price_column]).sort_values("arrival_date")
    if ordered.empty:
        return []
    breaks = ordered.arrival_date.diff().dt.total_seconds().div(86400).gt(max_gap_days)
    return [part for _, part in ordered.groupby(breaks.cumsum(), sort=False)]


def _slug(value: object) -> str:
    return re.sub(r"[^a-z0-9]+", "_", str(value).casefold()).strip("_") or "unknown"


def _selection(frame: pd.DataFrame, config: dict) -> pd.DataFrame:
    selected = frame.copy()
    for column, key in (("commodity", "commodity"), ("district", "district"), ("market", "market")):
        value = config.get(key)
        if value not in (None, ""):
            selected = selected.loc[selected[column].fillna("").astype(str).str.casefold().eq(str(value).strip().casefold())]
    for key, inclusive in (("start_date", True), ("end_date", False)):
        value = config.get(key)
        if value not in (None, ""):
            date = pd.to_datetime(value, errors="raise")
            mask = selected.arrival_date.ge(date) if inclusive else selected.arrival_date.le(date)
            selected = selected.loc[mask]
    return selected


def _period_label(frame: pd.DataFrame) -> str:
    if frame.empty:
        return ""
    return f"{frame.arrival_date.min():%Y-%m} to {frame.arrival_date.max():%Y-%m}"


def _trend_chart(frame: pd.DataFrame, series_column: str, commodity: str,
                 unit: str, period: str, path: Path, max_gap_days: int) -> None:
    monthly = frame.assign(month_start=frame.arrival_date.dt.to_period("M").dt.to_timestamp())
    monthly = monthly.groupby([series_column, "month_start"], dropna=False).agg(
        median_price=("modal_price", "median"), observation_count=("modal_price", "size")).reset_index()
    fig, ax = plt.subplots(figsize=(12, 6))
    palette = plt.rcParams["axes.prop_cycle"].by_key()["color"]
    for position, (name, series) in enumerate(monthly.groupby(series_column, dropna=False, sort=True)):
        colour = palette[position % len(palette)]
        series = series.rename(columns={"month_start": "arrival_date"})
        label = f"{name} (n={int(series.observation_count.sum())})"
        segments = gap_segments(series, max_gap_days)
        for segment_index, segment in enumerate(segments):
            ax.plot(segment.arrival_date, segment.median_price, marker="o", markersize=3,
                    linewidth=1.3, color=colour, label=label if segment_index == 0 else None)
    ax.set(title=f"{commodity}: monthly median modal price by {series_column} — {period}",
           xlabel="Month", ylabel=f"Median modal price ({unit})")
    ax.grid(True, alpha=.25)
    ax.legend(title=series_column.title(), loc="best", fontsize="small")
    fig.tight_layout()
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)


def _market_comparison(frame: pd.DataFrame, commodity: str, unit: str,
                       period: str, path: Path) -> None:
    summary = frame.groupby(["district", "market"], dropna=False).agg(
        median_price=("modal_price", "median"), observation_count=("modal_price", "size")).reset_index()
    summary["market_label"] = summary.district.fillna("Unknown").astype(str) + " — " + summary.market.fillna("Unknown").astype(str)
    summary = summary.sort_values("median_price")
    height = max(5, min(18, .34 * len(summary) + 1.5))
    fig, ax = plt.subplots(figsize=(12, height))
    bars = ax.barh(summary.market_label, summary.median_price, color="#4472A8")
    for bar, count in zip(bars, summary.observation_count):
        ax.annotate(f"n={int(count)}", (bar.get_width(), bar.get_y() + bar.get_height() / 2),
                    xytext=(4, 0), textcoords="offset points", va="center", fontsize=8)
    ax.set(title=f"{commodity}: market median modal price — {period}",
           xlabel=f"Median modal price ({unit})", ylabel="District — Market")
    ax.grid(axis="x", alpha=.25)
    fig.tight_layout()
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)


def create_visualizations(frame: pd.DataFrame, figures: Path, settings: dict) -> list[Path]:
    """Write historical monthly trends and market median comparisons only."""
    figures.mkdir(parents=True, exist_ok=True)
    config = settings.get("visualization", {})
    max_gap_days = int(config.get("max_gap_days", 60))
    historical = config.get("historical_trend", {}) or {}
    comparison = config.get("market_comparison", {}) or {}
    group_by = str(historical.get("group_by", "district")).casefold()
    if group_by not in {"district", "market"}:
        raise ValueError("visualization.historical_trend.group_by must be 'district' or 'market'")

    data = frame.copy()
    if data.empty:
        produced: list[Path] = []
    else:
        data["arrival_date"] = pd.to_datetime(data.arrival_date, errors="coerce")
        data["modal_price"] = pd.to_numeric(data.modal_price, errors="coerce")
        data = data.dropna(subset=["arrival_date", "modal_price", "commodity", "price_unit"])
        produced = []
        historical_data = _selection(data, historical)
        for (commodity, unit), group in historical_data.groupby(["commodity", "price_unit"], dropna=False, sort=True):
            if group.empty:
                continue
            if group_by == "market":
                series_groups = list(group.groupby(["district", "market"], dropna=False, sort=True))
            else:
                series_groups = [(None, group)]
            for series_key, trend_frame in series_groups:
                period = _period_label(trend_frame)
                suffix = f"_{_slug(series_key[0])}_{_slug(series_key[1])}" if series_key is not None else ""
                path = figures / f"historical_price_trend_{_slug(commodity)}_{_slug(unit)}_by_{group_by}{suffix}.png"
                _trend_chart(trend_frame, group_by, str(commodity), str(unit), period, path, max_gap_days)
                produced.append(path)

        comparison_data = _selection(data, comparison)
        for (commodity, unit), group in comparison_data.groupby(["commodity", "price_unit"], dropna=False, sort=True):
            if group.empty:
                continue
            period = _period_label(group)
            path = figures / f"market_price_comparison_{_slug(commodity)}_{_slug(unit)}.png"
            _market_comparison(group, str(commodity), str(unit), period, path)
            produced.append(path)

    keep = {path.name for path in produced}
    for old_figure in figures.glob("*.png"):
        if old_figure.name not in keep:
            old_figure.unlink()
    return produced
