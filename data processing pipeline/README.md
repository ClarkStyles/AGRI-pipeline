# Assam Agricultural Price Data Standardisation and Validation Pipeline

Phase 1 builds an auditable, reproducible dataset for later forecasting and farmer decision support. It does not train forecasting models or alter suspicious source observations.

## Architecture

`main.py` orchestrates CSV discovery, ingestion, type parsing, approved label mapping, structural and logical validation, duplicate detection, robust anomaly flags, coverage profiling, exports, charts, and an Excel workbook. Modules under `src/` isolate each stage. Raw files are read only.

## Installation

Use Python 3.11 or later:

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

## Folders and input format

Place the consolidated AGMARKNET CSV and/or district CSV files in `data/raw/`, or pass their existing directory with `--input`. The project workspace currently has four district files in `raw data/AGMARKET/`; run them with `python main.py --input "raw data/AGMARKET"`. The pipeline reads every CSV recursively and accepts common header variants such as `Arrival_Date`/`Date`, `Min_Price`/`Minimum Price`, and `Market`/`Market Name`. Required fields are arrival date, district, market, commodity, variety, and minimum, maximum, and modal prices. Optional state and source record identifiers are retained when present. Input rows that have missing values are not discarded.

The current source files were initially converted by dividing presumed INR/quintal values by 100. The configuration labels `INR/kg` as the intended unit while explicitly recording that this assumption is unverified. Values are not re-converted by this pipeline.

## Configuration and mappings

`config/settings.yaml` controls header aliases, state, intended unit, rule thresholds, and anomaly parameters. `config/market_mapping.csv` and `config/variety_mapping.csv` contain mappings. A mapping applies only when `mapping_status` is exactly `approved` (case-insensitive). Matching ignores case and repeated whitespace, but does not fuzzy-merge names; punctuation remains significant. Original labels are preserved. Unmapped labels are included in the workbook and `reports/data_quality/unmapped_labels.csv`.

To map a market, add its exact source spelling, chosen standard spelling, verified district, `approved`, and a note documenting the decision. Variety mappings also specify commodity. FAQ and F.A.Q., and Pamohi(Garchuk) and Pamohi(Garchuk) APMC, remain distinct unless explicitly approved.

## Validation and anomaly methods

The validator flags missing or unparsable dates and values, missing labels, negative/zero prices, inverted min/max, modal prices outside the range, and configured extreme values. Exact duplicate rows and repeated observation keys are flagged; conflicting observations stay in the output. IQR and centered rolling median/MAD checks run separately by district, market, commodity, and variety. Multiplicative scale jumps are checked against nearby observations. These are investigation signals, not automatic corrections.

Coverage reports count observed rows by year and month. A district-year cell with no rows means no record was found in supplied files; it is not proof that a market failed to report. The files do not supply a reporting calendar, so confirmed missing reporting dates cannot be inferred. Price trends and plots summarize observations and may be affected by unit or source errors.

## Run

```bash
python main.py
python main.py --input data/raw/
python main.py --input path/to/one_district.csv
python main.py --commodity Potato
python main.py --district Kamrup
python main.py --report-only
pytest
```

Filters limit records before export. `--report-only` rebuilds reports from the current processed master. Set `columns` aliases and mapping files for new source formats; new districts and commodities do not require code changes.

## Outputs

- `data/processed/assam_potato_master.csv`: every ingested row with canonical and original labels plus validation findings.
- `data/rejected/records_for_review.csv`: rows marked Needs Review; “rejected” means held for manual verification.
- `data/rejected/invalid_records.csv`: structurally or logically invalid rows.
- `reports/data_quality/assam_potato_data_quality_report.xlsx`: requested summary, coverage, duplicate, invalid, anomaly, unmapped-label, statistic, dictionary, and processing sheets.
- `reports/data_quality/pipeline_summary.json`: run ID, config version, row reconciliation, and assumption metadata.
- `reports/data_quality/unmapped_labels.csv` and `reports/figures/*.png`.
- Prior versions of replaced named outputs are copied to `reports/data_quality/archive/<run_id>/` before the next run.

Every execution generates a UTC run ID and logs to `logs/pipeline.log`. Each pipeline-generated `record_id` is deterministic with respect to the sorted input-file order and row order in that execution. `source_file` and `source_record_id` provide source traceability; source row number is used when a source identifier is absent.

## Limitations

The district CSVs supplied in `raw data/AGMARKET/` include prices at visibly different scales (including 100x differences in Bongaigaon) and the Kamrup observation with min 950, max 0, and modal 1000. These are flagged and retained for source verification. The pipeline does not infer or apply unit conversions. Header discovery is alias-based rather than a general fuzzy parser. Reporting gaps are descriptive only, and INR/kg remains an explicit unverified assumption.
