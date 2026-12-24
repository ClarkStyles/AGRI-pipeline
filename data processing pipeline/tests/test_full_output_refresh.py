from pathlib import Path

import pandas as pd
import pytest

import src.pipeline as pipeline


def _setup(root: Path) -> Path:
    raw = root / "raw"
    config = root / "config"
    raw.mkdir(parents=True)
    config.mkdir(parents=True)
    (config / "settings.yaml").write_text(
        "config_version: full-refresh-test\nstate: Assam\ncolumns: {}\n"
        "unit_configuration:\n  source_unit: INR/quintal\n  standard_unit: INR/quintal\n"
        "  conversion_factor: 1\n  verification_status: verified\n"
        "validation:\n  commodity_thresholds:\n    Potato: {unit: INR/quintal, max_price: 100}\n"
        "anomaly: {scale_change_thresholds: [10, 100], scale_window: 7}\n",
        encoding="utf-8",
    )
    return raw


def _write_rows(raw: Path, review_count: int, invalid_count: int, total: int = 10, start_day: int = 1) -> None:
    rows = []
    for day in range(1, total + 1):
        modal = 150 if day <= review_count else 50
        date = pd.Timestamp("2025-01-01") + pd.Timedelta(days=start_day + day - 2)
        rows.append([date.strftime("%Y-%m-%d"), "Assam", "Kamrup", "Mandi A", "Potato", "FAQ", modal - 10, modal + 10, modal])
    for n in range(invalid_count):
        date = pd.Timestamp("2025-01-01") + pd.Timedelta(days=start_day + total + n - 1)
        rows.append([date.strftime("%Y-%m-%d"), "Assam", "Kamrup", "Mandi A", "Potato", "FAQ", -1, 20, 10])
    pd.DataFrame(rows, columns=["Arrival_Date", "State", "District", "Market", "Commodity", "Variety", "Min_Price", "Max_Price", "Modal_Price"]).to_csv(raw / "prices.csv", index=False)


def _outputs(root: Path) -> dict[str, Path]:
    return {
        "master": root / "data/processed/agricultural_market_master.csv",
        "review": root / "data/rejected/records_for_review.csv",
        "invalid": root / "data/rejected/invalid_records.csv",
        "conflicts": root / "data/review/observation_conflicts.csv",
        "manifest": root / "data/metadata/file_manifest.csv",
    }


def _run(root: Path, raw: Path):
    return pipeline.run_managed_pipeline(root, raw, "full")


def test_full_rebuild_replaces_review_and_invalid_csvs(tmp_path):
    raw = _setup(tmp_path)
    _write_rows(raw, review_count=10, invalid_count=2)
    first = _run(tmp_path, raw)
    assert first["output_needs_review_record_count"] == len(pd.read_csv(_outputs(tmp_path)["review"])) == 10
    assert first["output_invalid_record_count"] == len(pd.read_csv(_outputs(tmp_path)["invalid"])) == 2

    _write_rows(raw, review_count=5, invalid_count=1, start_day=15)
    second = _run(tmp_path, raw)
    assert second["output_needs_review_record_count"] == len(pd.read_csv(_outputs(tmp_path)["review"])) == 5
    assert second["output_invalid_record_count"] == len(pd.read_csv(_outputs(tmp_path)["invalid"])) == 1
    assert set(pd.read_csv(_outputs(tmp_path)["invalid"]).validation_status) == {"Invalid"}


def test_empty_review_export_keeps_headers_and_replaces_previous_rows(tmp_path):
    raw = _setup(tmp_path)
    _write_rows(raw, review_count=10, invalid_count=0)
    _run(tmp_path, raw)
    settings = tmp_path / "config/settings.yaml"
    settings.write_text(settings.read_text(encoding="utf-8").replace("max_price: 100", "max_price: 200"), encoding="utf-8")
    result = _run(tmp_path, raw)
    review = pd.read_csv(_outputs(tmp_path)["review"])
    assert result["output_needs_review_record_count"] == 0
    assert review.empty
    assert len(review.columns) > 0


def test_empty_invalid_export_keeps_headers_and_replaces_previous_rows(tmp_path):
    raw = _setup(tmp_path)
    _write_rows(raw, review_count=0, invalid_count=5, total=5)
    _run(tmp_path, raw)
    _write_rows(raw, review_count=0, invalid_count=0, total=5, start_day=11)
    result = _run(tmp_path, raw)
    invalid = pd.read_csv(_outputs(tmp_path)["invalid"])
    assert result["output_invalid_record_count"] == 0
    assert invalid.empty
    assert len(invalid.columns) > 0


def test_report_generation_failure_preserves_previous_outputs(tmp_path, monkeypatch):
    raw = _setup(tmp_path)
    _write_rows(raw, review_count=10, invalid_count=2)
    _run(tmp_path, raw)
    targets = _outputs(tmp_path)
    before = {name: path.read_bytes() for name, path in targets.items()}
    _write_rows(raw, review_count=5, invalid_count=1)

    def fail_report(*args, **kwargs):
        raise RuntimeError("injected report-generation failure")

    monkeypatch.setattr(pipeline, "generate", fail_report)
    with pytest.raises(RuntimeError, match="injected report-generation failure"):
        _run(tmp_path, raw)
    assert {name: path.read_bytes() for name, path in targets.items()} == before


def test_identical_full_runs_keep_master_and_classification_counts_stable(tmp_path):
    raw = _setup(tmp_path)
    _write_rows(raw, review_count=5, invalid_count=1)
    first = _run(tmp_path, raw)
    targets = _outputs(tmp_path)
    logical_columns = ["logical_observation_key", "min_price", "max_price", "modal_price", "validation_status", "validation_flags"]
    first_master = pd.read_csv(targets["master"])[logical_columns].sort_values("logical_observation_key").reset_index(drop=True)
    first_review = pd.read_csv(targets["review"])[logical_columns].sort_values("logical_observation_key").reset_index(drop=True)
    first_invalid = pd.read_csv(targets["invalid"])[logical_columns].sort_values("logical_observation_key").reset_index(drop=True)

    second = _run(tmp_path, raw)
    second_master = pd.read_csv(targets["master"])[logical_columns].sort_values("logical_observation_key").reset_index(drop=True)
    pd.testing.assert_frame_equal(first_master, second_master)
    second_review = pd.read_csv(targets["review"])[logical_columns].sort_values("logical_observation_key").reset_index(drop=True)
    second_invalid = pd.read_csv(targets["invalid"])[logical_columns].sort_values("logical_observation_key").reset_index(drop=True)
    pd.testing.assert_frame_equal(first_review, second_review)
    pd.testing.assert_frame_equal(first_invalid, second_invalid)
    assert first["output_record_count"] == second["output_record_count"]
    assert first["output_needs_review_record_count"] == second["output_needs_review_record_count"] == 5
    assert first["output_invalid_record_count"] == second["output_invalid_record_count"] == 1
    assert second["run_id"] != first["run_id"]


def test_legacy_assam_master_is_read_once_then_retired(tmp_path):
    raw = _setup(tmp_path)
    _write_rows(raw, review_count=0, invalid_count=0)
    _run(tmp_path, raw)
    canonical = tmp_path / "data/processed/agricultural_market_master.csv"
    legacy = tmp_path / "data/processed/assam_agricultural_master.csv"
    legacy.write_bytes(canonical.read_bytes())
    canonical.unlink()

    _run(tmp_path, raw)

    assert canonical.exists()
    assert len(pd.read_csv(canonical)) == 10
    assert not legacy.exists()

