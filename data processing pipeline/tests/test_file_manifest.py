import pandas as pd

from src.pipeline import run_managed_pipeline
from src.incremental import build_manifest


def _manifest_fixture(root):
    raw = root / "raw"
    config = root / "config"
    raw.mkdir()
    config.mkdir()
    (config / "settings.yaml").write_text(
        "config_version: manifest-test\nstate: Assam\ncolumns: {}\nanomaly:\n  scale_ratio_threshold: 50\n",
        encoding="utf-8",
    )
    rows = [
        ["2025-01-01", "Assam", "Barpeta", "Mandi A", "Potato", "FAQ", 10, 20, 15],
        ["2025-01-01", "Assam", "Barpeta", "Mandi A", "Potato", "FAQ", 10, 20, 15],
        ["2025-01-01", "Assam", "Barpeta", "Mandi A", "Potato", "FAQ", 12, 22, 16],
        ["2025-01-02", "Assam", "Barpeta", "Mandi A", "Potato", "FAQ", -1, 2, 1],
    ]
    pd.DataFrame(rows, columns=["Arrival_Date", "State", "District", "Market", "Commodity", "Variety", "Min_Price", "Max_Price", "Modal_Price"]).to_csv(raw / "barpeta.csv", index=False)
    return raw


def test_full_rebuild_refreshes_manifest_and_incremental_repeat_is_stable(tmp_path):
    raw = _manifest_fixture(tmp_path)

    first = run_managed_pipeline(tmp_path, raw, "full")
    manifest_path = tmp_path / "data/metadata/file_manifest.csv"
    history_path = tmp_path / "data/metadata/ingestion_history.csv"
    initial_manifest = pd.read_csv(manifest_path)
    assert "rejected_rows" not in initial_manifest.columns
    assert initial_manifest.loc[0, "total_rows"] == 4
    assert initial_manifest.loc[0, "successfully_processed_rows"] == 3
    assert initial_manifest.loc[0, "invalid_rows"] == 1
    assert initial_manifest.loc[0, "needs_review_rows"] == 3
    assert initial_manifest.loc[0, "exact_duplicate_rows"] == 1
    assert initial_manifest.loc[0, "conflicting_rows"] == 1
    assert initial_manifest.loc[0, "potential_duplicate_rows"] == 0
    first_history = pd.read_csv(history_path)
    assert len(first_history) == 1
    assert first_history.loc[0, "invalid_record_count"] == 1
    assert first_history.loc[0, "needs_review_record_count"] == 3

    rebuilt = run_managed_pipeline(tmp_path, raw, "full")
    rebuilt_manifest = pd.read_csv(manifest_path)
    row = rebuilt_manifest.iloc[0]
    assert len(rebuilt_manifest) == 1
    assert row.total_rows == 4
    assert row.successfully_processed_rows == 3
    assert row.invalid_rows == 1
    assert row.needs_review_rows == 3
    assert row.exact_duplicate_rows == 2
    assert row.conflicting_rows == 1
    assert rebuilt["invalid_record_count"] == int(row.invalid_rows)
    assert rebuilt["needs_review_record_count"] == int(row.needs_review_rows)
    assert rebuilt["exact_duplicate_count"] == int(row.exact_duplicate_rows)
    assert rebuilt["conflicting_observation_count"] == int(row.conflicting_rows)

    repeated = run_managed_pipeline(tmp_path, raw, "incremental")
    repeated_manifest = pd.read_csv(manifest_path)
    pd.testing.assert_series_equal(repeated_manifest.iloc[0][row.index], row, check_names=False)
    history = pd.read_csv(history_path)
    assert len(history) == 3
    assert history.iloc[0]["run_id"] == first_history.iloc[0]["run_id"]
    assert repeated["processed_record_count"] == 0
    assert repeated["master_record_count_after"] == rebuilt["master_record_count_after"]


def test_manifest_replaces_stale_file_hash_and_legacy_rejected_count():
    path = r"C:\\raw\\barpeta.csv"
    old = pd.DataFrame([
        {"file_hash": "old-hash", "source_path": path, "commodity_scope": "*", "rejected_rows": 2596, "total_rows": 2596},
        {"file_hash": "latest-hash", "source_path": path, "commodity_scope": "*", "total_rows": 4, "invalid_rows": 1},
    ])
    inventory = pd.DataFrame([{"file_hash": "latest-hash", "source_path": path, "source_filename": "barpeta.csv", "commodity_scope": "*", "file_size": 100, "last_modified_timestamp": "2025-01-01"}])
    refreshed = build_manifest(inventory, old, "run-2", "test", {path: {"total_rows": 4, "successfully_processed_rows": 3, "invalid_rows": 1, "needs_review_rows": 2, "exact_duplicate_rows": 1, "conflicting_rows": 0, "potential_duplicate_rows": 0}})
    assert len(refreshed) == 1
    assert refreshed.loc[0, "file_hash"] == "latest-hash"
    assert refreshed.loc[0, "invalid_rows"] == 1
    assert refreshed.loc[0, "needs_review_rows"] == 2
    assert "rejected_rows" not in refreshed.columns
