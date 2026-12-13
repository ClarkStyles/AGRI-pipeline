"""Run the Assam agricultural price data pipeline."""
from __future__ import annotations
import argparse
import logging
from pathlib import Path
from src.pipeline import run_managed_pipeline, run_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description="Standardise and validate agricultural market prices")
    parser.add_argument("--input", type=Path, help="Input CSV file or directory (default: data/raw/)")
    parser.add_argument("--commodity", help="Filter records to a commodity")
    parser.add_argument("--district", help="Filter records to a district")
    parser.add_argument("--report-only", action="store_true", help="Regenerate reports from the existing processed master")
    parser.add_argument("--mode", choices=["full", "incremental"], default="incremental", help="Full rebuild or incremental reconciliation (default: incremental)")
    parser.add_argument("--resolve-conflicts", action="store_true", help="Refresh the conflict-review CSV without changing the master")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    (root / "logs").mkdir(exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        handlers=[logging.StreamHandler(), logging.FileHandler(root / "logs" / "pipeline.log", encoding="utf-8")])
    try:
        if args.report_only:
            result = run_pipeline(root, args.input, args.commodity, args.district, True)
            print(f"Reports regenerated for {result['input_records']} records.")
        else:
            result = run_managed_pipeline(root, args.input or (root / "data" / "raw"), args.mode, args.commodity, args.district, args.resolve_conflicts)
            if args.resolve_conflicts:
                print(f"Conflict review refreshed: {result['conflict_count']} records in {result['conflict_review']}")
            else:
                print(f"Completed {result['run_id']} ({result['execution_mode']}): {result['input_record_count']} input rows; +{result['new_observation_count']} observations, {result['exact_duplicate_count']} exact duplicates, {result['conflicting_observation_count']} conflicts; master {result['master_record_count_after']} rows.")
        return 0
    except Exception as exc:
        logging.getLogger(__name__).exception("Pipeline failed")
        print(f"Pipeline failed: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
