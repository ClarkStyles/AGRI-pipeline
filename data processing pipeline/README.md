# Assam Agricultural Price Data Standardisation and Validation Pipeline

Phase 1 builds auditable, reproducible agricultural market-price datasets for later forecasting and farmer decision support. It supports multiple commodities in the same source directory and does not train forecasting models or alter suspicious observations.

## Architecture

`main.py` orchestrates CSV discovery, ingestion, type parsing, approved label mapping, structural and logical validation, duplicate detection, robust anomaly flags, coverage profiling, exports, charts, and Excel workbooks. `src/incremental.py` adds file hashing, stable logical observation keys, reconciliation, provenance, conflict handling, and incremental reports. Raw files are read only.

## Installation

Use Python 3.11 or later:

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
```

## Folders and input format

Place consolidated or district CSV files in `data/raw/`, or pass an existing directory with `--input`. The current Assam Potato run uses `raw data/AGMARKET/`; this is a separate directory from `data/raw/`. The pipeline reads every CSV recursively under the directory passed to `--input` and identifies commodity labels from source rows. It accepts common header variants such as `Arrival_Date`/`Date`, `Min_Price`/`Minimum Price`, and `Market`/`Market Name`. Required fields are arrival date, district, market, commodity, variety, and minimum, maximum, and modal prices. Optional state, source record ID, and source unit are retained when present. Input rows with missing data are not silently discarded.

The currently included AMIU and AGMARKNET price observations are verified as INR/quintal. Their source-level rules are recorded in `config/settings.yaml` under `source_unit_rules`, including a rule ID, version, evidence, and factor `1`. This keeps all numeric prices unchanged. Explicit contradictory price-unit labels remain mismatches; absent or unrecognised labels are covered by the verified rule for these sources. AMIU `UnitName` is retained as arrival-unit metadata and is not treated as a price-unit assertion. The quality workbook lists the applied source rules on `Source_Unit_Rules`.

Original price values are retained in `min_price_source`, `max_price_source`, and `modal_price_source`; `source_unit_original`, `price_unit_original`, and arrival-unit metadata are preserved when present. Applied source unit rules are stamped on observations with `unit_rule_id` and `unit_rule_version`. Unusual magnitudes and abrupt 10x/100x scale changes are review flags only; the pipeline never automatically corrects suspicious prices or units.

### AMIU Excel inputs

The managed pipeline accepts AGMARKNET CSV files and AMIU `.xlsx` workbooks in the same input directory tree. AMIU workbook sheets are selected by their report headers, not by workbook filename. The AMIU fields map into the existing canonical date, district, market, commodity type, variety, and price fields. Additional source details, including arrival quantity, arrival unit, RMC market, commodity group, and remarks, are retained in the consolidated master. `source_name`, `source_file`, and `source_row_number` identify the source; row 1 is the worksheet header, so the first observation is row 2.

AMIU `UnitName` is preserved as source unit metadata and no price conversion is applied unless an explicit matching conversion is configured. The shared AGMARKNET unit configuration does not convert AMIU rows whose reported unit differs. The consolidated master remains `data/processed/assam_agricultural_master.csv` and contains observations from both formats; duplicate and conflict reconciliation remains active.

## Adding commodities, units, and mappings

`config/commodity_mapping.csv` contains `original_commodity_name`, `standard_commodity_name`, `source_unit`, `standard_unit`, `conversion_factor`, `mapping_status`, and `notes`. Add new labels with `mapping_status=pending` while names or units are under review. The pipeline still recognizes the source commodity label, keeps its original values, and does not convert its prices. An unknown or pending mapping is never auto-approved.

For the shared AGMARKNET input, use the single verified configuration under `unit_configuration`; it takes precedence over per-commodity unit fields. For example, if report metadata verifies INR/quintal and the desired standard is INR/kg, configure factor `0.01`. An explicit row-level unit label that disagrees with the verified report unit is left unconverted and marked `SOURCE_UNIT_MISMATCH`. In other datasets without a shared report-level configuration, approved commodity mappings can define explicit conversions. Neither path infers a unit from price magnitude.

`config/market_mapping.csv` and `config/variety_mapping.csv` remain separate, approved-only mappings. Add an optional `commodity` column to market mappings to scope a market label; variety mappings are matched by both source variety and commodity. This prevents a mapping decision for one commodity from changing another commodity's labels. New commodities require configuration rows only; no Python source edit is needed.

Commodity-specific absolute validation bounds are configured in `config/settings.yaml` under `validation.commodity_thresholds`. Include a `unit` with any threshold; the rule only runs when the row has the same price unit. Structural checks such as negative prices and min/max ordering apply regardless of unit.

## Configuration and mappings

`config/settings.yaml` controls header aliases, state, intended unit, rule thresholds, and anomaly parameters. `config/market_mapping.csv` and `config/variety_mapping.csv` contain mappings. A mapping applies only when `mapping_status` is exactly `approved` (case-insensitive). Matching ignores case and repeated whitespace, but does not fuzzy-merge names; punctuation remains significant. Original labels are preserved. Unmapped labels are included in the workbook and `reports/data_quality/unmapped_labels.csv`.

To map a market, add its exact source spelling, chosen standard spelling, verified district, `approved`, and a note documenting the decision. Variety mappings also specify commodity. FAQ and F.A.Q., and Pamohi(Garchuk) and Pamohi(Garchuk) APMC, remain distinct unless explicitly approved.

## Validation and anomaly methods

The validator flags missing or unparsable dates and values, missing labels, negative/zero prices, inverted min/max, modal prices outside the range, and configured extreme values. Exact duplicate rows and repeated observation keys are flagged; conflicting observations stay in the output. IQR and centered rolling median/MAD checks run separately by district, market, commodity, and variety. Abrupt 10x and 100x price-scale changes are checked against nearby observations. Unusual magnitudes and scale changes are investigation signals only: the pipeline never changes a price or unit automatically.

Statistical anomaly decisions are kept in `data/metadata/statistical_anomaly_approvals.csv`, with exactly five columns in order: `source_csv_file`, `row_number`, stable `record_id`, `anomaly_type`, and `status`. Row numbers refer to the original CSV and count the header as row 1. New detections start as `Pending`. Change a status to `Approved` or `Rejected`; incremental runs and full rebuilds retain that decision and refresh row numbers by stable record ID. If the source row cannot be matched unambiguously, `row_number` is left blank and the pipeline logs a warning. Approved anomalies can remain `Valid` only when structural and logical validation also passes. Their `statistical_anomaly` flag remains in the master. Pending and Rejected anomalies remain outside the trusted Valid dataset.

Coverage reports count observed rows by year and month. A district-year cell with no rows means no record was found in supplied files; it is not proof that a market failed to report. The files do not supply a reporting calendar, so confirmed missing reporting dates cannot be inferred.

The figure output is limited to two views: monthly median modal-price trends and market median comparisons. Historical trends default to district series; set `visualization.historical_trend.group_by` to `market` for market-level trends. Both charts accept commodity/date filters, and historical trends also accept district and market filters. Trend lines break at gaps longer than `visualization.max_gap_days` (60 days by default); no missing prices are interpolated. Market comparisons are calculated within each commodity and price unit, with optional commodity, district, and date filters under `visualization.market_comparison`.

## Run

```bash
python main.py
python main.py --input data/raw/
python main.py --input path/to/one_district.csv
python main.py --commodity Potato
python main.py --district Kamrup
python main.py --input "raw data/AGMARKET" --commodity Potato --mode full
python main.py --input "raw data/AGMARKET" --commodity Potato --mode incremental
python main.py --input "raw data/AGMARKET" --district Kamrup --commodity Potato --mode incremental
python main.py --input "raw data/AGMARKET" --commodity Onion --mode incremental
python main.py --input "data/raw" --mode full
python main.py --report-only
python main.py --resolve-conflicts
python -m pytest -q
pytest
```

`--mode incremental` is the default. It skips byte-identical files already processed for the requested commodity scope, processes new or modified files and missing commodity scopes, and reconciles records against the master. A run without `--commodity` processes all commodity rows in each selected file. `--commodity Onion` maintains Onion's ingestion scope independently; `--commodity Potato` does not mark Onion rows in a mixed file as processed. `--mode full` processes all rows in each selected file and carries forward master observations whose contributing source is no longer available. A commodity-scoped full run preserves other commodities already in the consolidated master. `--report-only` regenerates reports from the current consolidated master, with the legacy master as a fallback.

The command `python main.py --input "raw data/AGMARKET" --mode full` reads only `raw data/AGMARKET/`; removing a row from `data/raw/` does not change that run. The active AGMARKET input still contains the Kamrup Potato record on CSV row 458 (`23-03-2018`, min 950, max 0, modal 1000) in `potato 2012 - 2026 kamrup.csv`, so it appears in `data/rejected/invalid_records.csv`. To exclude it from a run, remove or correct it in the directory supplied to `--input`, or run full mode against the cleaned `data/raw/` directory instead.

### Conflict review and resolution

`data/metadata/conflict_resolutions.csv` is the decision file. Run `--resolve-conflicts` to refresh it from the conflict queue, then set an explicit supported status and add notes for the selected `conflict_id`. Empty values and unknown statuses are not approvals. A subsequent full run reapplies the raw data and that saved decision. `Verified Incoming` selects the incoming price values; `Verified Existing`, `Both Valid`, and `Invalid Incoming` retain the current master values; `Invalid Existing` selects the incoming values as a replacement. Every explicit decision encountered during a run is recorded in `conflict_resolution_audit.csv`. Conflicts remain in the review dataset for traceability.

## Outputs

- `data/processed/assam_agricultural_master.csv`: consolidated master for all processed commodities.
- `data/processed/agricultural_market_master.csv`: general-name consolidated master, including review and conflict records.
- `data/processed/agricultural_market_ml_ready.csv`: only explicitly approved observations that also pass validation, unit, label, and conflict checks. It is written with headers when no rows qualify.
- `data/processed/commodities/<commodity>_master.csv`: separate master for each commodity.
- `data/processed/assam_potato_master.csv`: compatibility output for existing potato workflows, configured through legacy output aliases.
- `data/rejected/records_for_review.csv`: rows marked Needs Review; “rejected” means held for manual verification.
- `data/rejected/invalid_records.csv`: structurally or logically invalid rows.
- `reports/data_quality/assam_agricultural_data_quality_report.xlsx`: commodity, district, market, variety, unit, and year summaries with validation, anomaly, coverage, and mapping sheets.
- `reports/data_quality/pipeline_summary.json`: run ID, config version, row reconciliation, and assumption metadata.
- `reports/data_quality/unmapped_labels.csv` and the two retained chart types under `reports/figures/`.
- `data/metadata/file_manifest.csv`: latest processed-file statistics by content and commodity scope, including total, successfully processed, invalid, needs-review, exact-duplicate, conflicting, and potential-duplicate row counts. Full rebuilds refresh these statistics even for unchanged source files. `data/metadata/ingestion_history.csv` retains the history of prior runs.
- `data/metadata/observation_sources.csv`: record-to-file and source-row provenance, including duplicate contributing sources and source values.
- `data/metadata/statistical_anomaly_approvals.csv`: persistent five-column decisions and source row locations for IQR, Rolling MAD, and price-scale anomaly categories.
- `data/metadata/conflict_resolutions.csv`, `data/metadata/conflict_resolution_audit.csv`, and `data/metadata/ingestion_history.csv`.

ML review is separate from statistical anomaly review. `data/metadata/ml_review_approvals.csv` contains optional per-record `record_id,review_status` decisions (`Pending`, `Approved`, or `Rejected`). For bulk decisions, use `data/metadata/ml_review_batch_approvals.csv`, with exactly `source_name,source_file,commodity,review_status`. Add one row per source-file and commodity cohort you have reviewed. The match is exact after case and whitespace normalization; batch rules do not cover other files or commodities. A batch approval applies only to cohort records that already pass validation, unit, label, conflict, duplicate, and quality-flag checks. Records that fail those checks remain Pending. Per-record decisions override the cohort decision. New cohorts default to Pending. Approval never bypasses an automated exclusion.

Example batch file:

```csv
source_name,source_file,commodity,review_status
AGMARKNET,potato 2012 - 2026 kamrup.csv,Potato,Approved
AMIU,2021-2026 potato arga AMIU.xlsx,Potato(Agra),Approved
```

Only enter `Approved` after reviewing the named cohort. Use `Rejected` to reject the cohort; use `Pending` to hold it. Unresolved labels still block ML eligibility, so resolve those through the mapping files before an approved cohort can enter `agricultural_market_ml_ready.csv`.

Saved statistical anomaly decisions apply to the master even when a later run does not redetect the anomaly. Pending and Rejected records remain Needs Review and are excluded from trusted analytical data; Approved records can return to Valid only when no other validation findings remain. The anomaly flag remains on the observation.
- `data/review/observation_conflicts.csv` and `data/review/potential_duplicates.csv`.
- `reports/data_quality/incremental_ingestion_report.xlsx` and `incremental_ingestion_summary.json`, including commodity-scoped file processing and new commodity labels.

Every managed execution generates a unique UTC run ID and archives replaced files under `data/metadata/archive/<run_id>/`. Managed outputs are staged and validated; failed processing leaves the previous master untouched. Each logical observation ID includes normalized date, state, district, standard market, commodity, and standard variety. Price comparisons also require the same canonical price unit. Exact duplicate records link additional provenance without adding a master row. A price or unit conflict creates a pending review record; the current master value stays in place. Incomplete-key records are kept in potential-duplicate review and provenance. Source filenames, record IDs, row numbers, hashes, units, original prices, and source-value JSON remain auditable.

## Limitations

The supplied Assam district CSVs contain large price-scale differences and the invalid Kamrup observation identified above. Values are preserved for review; scale checks do not automatically correct them. CSV columns do not carry unit labels, so the verified report-level INR/quintal metadata is recorded separately in the master and quality report. Header discovery is alias-based rather than a general fuzzy parser. Reporting gaps are descriptive only. Full mode retains historical master rows whose contributing source file is unavailable; mapping changes to those carried-forward rows require re-ingestion of their source data.
