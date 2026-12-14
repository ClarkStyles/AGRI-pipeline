"""Coverage, seasonality, and volatility summaries for observed prices."""
from __future__ import annotations
from collections.abc import Iterable
import pandas as pd


ANALYTICAL_STATUSES = {"Valid", "Needs Review"}


def prepare_analytical_data(frame: pd.DataFrame, needs_review_policy: str = "exclude") -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict[str, int]]:
    """Separate validation classes and select observations for summaries.

    Invalid and unclassified rows are never included. Needs Review rows are
    included only when the explicit policy says ``include``.
    """
    policy = str(needs_review_policy).strip().casefold()
    if policy not in {"exclude", "include"}:
        raise ValueError("visualization.needs_review_policy must be 'exclude' or 'include'")
    data = frame.copy()
    if "validation_status" not in data:
        data["validation_status"] = "Unknown"
    status = data.validation_status.fillna("Unknown").astype(str)
    valid = data.loc[status.eq("Valid")].copy()
    review = data.loc[status.eq("Needs Review")].copy()
    invalid = data.loc[status.eq("Invalid")].copy()
    counts = {
        "valid_observations": len(valid),
        "needs_review_observations": len(review),
        "invalid_observations": len(invalid),
        "unclassified_observations": int((~status.isin(["Valid", "Needs Review", "Invalid"])).sum()),
        "needs_review_policy": policy,
    }
    chosen = pd.concat([valid, review], ignore_index=False) if policy == "include" else valid
    if "arrival_date" in chosen:
        chosen["arrival_date"] = pd.to_datetime(chosen["arrival_date"], errors="coerce")
    if "modal_price" in chosen:
        chosen["modal_price"] = pd.to_numeric(chosen["modal_price"], errors="coerce")
    analytical = chosen.dropna(subset=[c for c in ["arrival_date", "modal_price"] if c in chosen]).copy()
    return analytical, review, invalid, counts


def _common_groupby(frame: pd.DataFrame, cols: list[str]):
    return frame.groupby(cols, dropna=False, sort=True, observed=False)


def coverage_tables(frame: pd.DataFrame, reporting_calendars: Iterable[dict] | None = None) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Return yearly, monthly, and explicitly scheduled missing periods.

    Missing periods are emitted only for calendars declared by the caller;
    elapsed time between observations is not interpreted as missing reporting.
    """
    d = frame.copy()
    if d.empty:
        d = d.reindex(columns=list(dict.fromkeys([*d.columns, "arrival_date", "commodity", "district", "market", "price_unit", "record_id"])))
        return (pd.DataFrame(columns=["commodity", "district", "price_unit", "year", "observation_count", "unique_observation_dates"]),
                pd.DataFrame(columns=["commodity", "district", "market", "price_unit", "month", "observation_count", "unique_observation_dates"]),
                pd.DataFrame(columns=["commodity", "district", "market", "frequency", "expected_date"]))
    d["arrival_date"] = pd.to_datetime(d.arrival_date, errors="coerce")
    d["modal_price"] = pd.to_numeric(d.modal_price, errors="coerce")
    d = d.dropna(subset=["arrival_date", "modal_price"]).copy()
    d["year"] = d.arrival_date.dt.year
    d["month"] = d.arrival_date.dt.to_period("M").astype(str)
    d["_date"] = d.arrival_date.dt.normalize()
    for col in ("commodity", "district", "market", "price_unit"):
        if col not in d:
            d[col] = "Unknown"
    yearly = _common_groupby(d, ["commodity", "district", "price_unit", "year"]).agg(
        observation_count=("modal_price", "size"), unique_observation_dates=("_date", "nunique"),
        first_date=("arrival_date", "min"), last_date=("arrival_date", "max")).reset_index()
    monthly = _common_groupby(d, ["commodity", "district", "market", "price_unit", "month"]).agg(
        observation_count=("modal_price", "size"), unique_observation_dates=("_date", "nunique"),
        first_date=("arrival_date", "min"), last_date=("arrival_date", "max")).reset_index()

    missing_rows: list[dict] = []
    calendars = list(reporting_calendars or [])
    for calendar in calendars:
        required = {"commodity", "district", "market", "frequency"}
        if not required.issubset(calendar) or not str(calendar.get("frequency", "")).strip():
            raise ValueError("Each reporting calendar requires commodity, district, market, and frequency")
        mask = pd.Series(True, index=d.index)
        for col in ("commodity", "district", "market"):
            mask &= d[col].astype(str).str.casefold().eq(str(calendar[col]).casefold())
        observed = set(d.loc[mask, "_date"].drop_duplicates())
        start = pd.to_datetime(calendar.get("start_date"), errors="coerce") if calendar.get("start_date") else (min(observed) if observed else pd.NaT)
        end = pd.to_datetime(calendar.get("end_date"), errors="coerce") if calendar.get("end_date") else (max(observed) if observed else pd.NaT)
        if pd.isna(start) or pd.isna(end):
            continue
        expected = pd.date_range(start.normalize(), end.normalize(), freq=str(calendar["frequency"]))
        for date in expected:
            if date.normalize() not in observed:
                missing_rows.append({"commodity": calendar["commodity"], "district": calendar["district"],
                                     "market": calendar["market"], "frequency": calendar["frequency"],
                                     "expected_date": date.normalize(), "interpretation": "Scheduled period without a source observation."})
    missing = pd.DataFrame(missing_rows, columns=["commodity", "district", "market", "frequency", "expected_date", "interpretation"])
    return yearly, monthly, missing


def series_coverage(frame: pd.DataFrame) -> pd.DataFrame:
    """First/last date, rows, and distinct observed dates for district/market series."""
    cols = ["commodity", "district", "market", "price_unit"]
    if frame.empty:
        return pd.DataFrame(columns=[*cols, "observation_count", "unique_observation_dates", "first_date", "last_date", "span_days"])
    d = frame.copy()
    d["arrival_date"] = pd.to_datetime(d.arrival_date, errors="coerce")
    d = d.dropna(subset=["arrival_date"])
    d["_date"] = d.arrival_date.dt.normalize()
    for col in cols:
        if col not in d:
            d[col] = "Unknown"
    result = _common_groupby(d, cols).agg(observation_count=("arrival_date", "size"),
        unique_observation_dates=("_date", "nunique"), first_date=("arrival_date", "min"),
        last_date=("arrival_date", "max")).reset_index()
    result["span_days"] = (result.last_date - result.first_date).dt.days
    return result


def price_statistics(frame: pd.DataFrame) -> pd.DataFrame:
    return frame.groupby(["commodity", "district", "market", "variety", "price_unit"], dropna=False).modal_price.agg(observation_count="count", mean="mean", median="median", std="std", minimum="min", maximum="max").reset_index()


def seasonality_statistics(frame: pd.DataFrame) -> pd.DataFrame:
    """Observed-price aggregates by calendar month across years."""
    if frame.empty:
        return pd.DataFrame(columns=["commodity", "price_unit", "month", "monthly_median", "monthly_mean", "standard_deviation", "observation_count", "unique_observation_dates"])
    d = frame.copy()
    d["arrival_date"] = pd.to_datetime(d.arrival_date, errors="coerce")
    d["modal_price"] = pd.to_numeric(d.modal_price, errors="coerce")
    d = d.dropna(subset=["arrival_date", "modal_price"]).copy()
    d["month"] = d.arrival_date.dt.month
    d["_date"] = d.arrival_date.dt.normalize()
    return _common_groupby(d, ["commodity", "price_unit", "month"]).agg(
        monthly_median=("modal_price", "median"), monthly_mean=("modal_price", "mean"),
        standard_deviation=("modal_price", "std"), observation_count=("modal_price", "size"),
        unique_observation_dates=("_date", "nunique")).reset_index()


def volatility_statistics(frame: pd.DataFrame, window: int = 7, min_periods: int = 3) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Market- and district-level volatility plus rolling std of daily medians."""
    columns = ["series_level", "commodity", "district", "market", "price_unit", "observation_count", "unique_observation_dates", "mean", "standard_deviation", "coefficient_of_variation_pct", "rolling_volatility_latest", "rolling_window"]
    rolling_columns = ["series_level", "commodity", "district", "market", "price_unit", "date", "daily_median", "observation_count", "rolling_standard_deviation"]
    if frame.empty:
        return pd.DataFrame(columns=columns), pd.DataFrame(columns=rolling_columns)
    d = frame.copy()
    d["arrival_date"] = pd.to_datetime(d.arrival_date, errors="coerce")
    d["modal_price"] = pd.to_numeric(d.modal_price, errors="coerce")
    d = d.dropna(subset=["arrival_date", "modal_price"]).copy()
    d["date"] = d.arrival_date.dt.normalize()
    for col in ("commodity", "district", "market", "price_unit"):
        if col not in d:
            d[col] = "Unknown"
    summaries: list[dict] = []
    rolling_rows: list[dict] = []
    definitions = [("district", ["commodity", "district", "price_unit"]),
                   ("market", ["commodity", "district", "market", "price_unit"])]
    for level, cols in definitions:
        for key, group in _common_groupby(d, cols):
            key_values = key if isinstance(key, tuple) else (key,)
            values = group.modal_price.astype(float)
            std = values.std(ddof=1)
            mean = values.mean()
            daily = group.groupby("date", sort=True).modal_price.median()
            rolled = daily.rolling(window=window, min_periods=min_periods).std(ddof=1)
            mapping = dict(zip(cols, key_values))
            market = mapping.get("market", "")
            last_rolling = rolled.dropna().iloc[-1] if rolled.notna().any() else float("nan")
            summaries.append({"series_level": level, **mapping, "market": market,
                              "observation_count": int(len(values)), "unique_observation_dates": int(group.date.nunique()),
                              "mean": mean, "standard_deviation": std,
                              "coefficient_of_variation_pct": (std / abs(mean) * 100) if pd.notna(std) and mean else float("nan"),
                              "rolling_volatility_latest": last_rolling,
                              "rolling_window": int(window)})
            for date, price in daily.items():
                rolling_rows.append({"series_level": level, **mapping, "market": market, "date": date,
                                     "daily_median": price, "observation_count": int((group.date == date).sum()),
                                     "rolling_standard_deviation": rolled.loc[date]})
    return pd.DataFrame(summaries, columns=columns), pd.DataFrame(rolling_rows, columns=rolling_columns)
