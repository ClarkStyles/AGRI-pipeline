"""Run the Assam agricultural price data pipeline."""
from __future__ import annotations
import argparse
import logging
from pathlib import Path
from src.pipeline import run_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description="Standardise and validate agricultural market prices")
    parser.add_argument("--input", type=Path, help="Input CSV file or directory (default: data/raw/)")
    parser.add_argument("--commodity", help="Filter records to a commodity")
    parser.add_argument("--district", help="Filter records to a district")
    parser.add_argument("--report-only", action="store_true", help="Regenerate reports from the existing processed master")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    (root / "logs").mkdir(exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s",
                        handlers=[logging.StreamHandler(), logging.FileHandler(root / "logs" / "pipeline.log", encoding="utf-8")])
    try:
        result = run_pipeline(root, args.input, args.commodity, args.district, args.report_only)
        print(f"Completed {result['run_id']}: {result['input_records']} records; {result['valid']} valid, {result['needs_review']} review, {result['invalid']} invalid, {result['anomalies']} anomalies")
        return 0
    except Exception as exc:
        logging.getLogger(__name__).exception("Pipeline failed")
        print(f"Pipeline failed: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
