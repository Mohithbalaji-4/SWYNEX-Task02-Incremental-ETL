# Task 02: Incremental ETL

## Tools and setup
VS Code, Python, pandas: `py -m pip install pandas`

## Run
`py scripts\run_tests.py` (clears output and runs six tests)

## Workflow
1. Read the input CSV and validate it.
2. Select rows with updated_at >= the saved watermark.
3. Upsert by order_id: insert new orders, update only if newer.
4. Save output/orders.csv, output/watermark.txt and output/run_log.txt.

## Baseline
Task 01 produced only a report, so the baseline is the first 100 rows.

## Data
practice-data.csv is the supplied synthetic data and is never changed.
working-copy.csv is an unchanged copy. synthetic_*.csv are synthetic test files.
Test results are in references/validation-template.csv.

## Assumptions
updated_at is UTC, event_id is unique in a file, amount is non-negative and no field is blank.
A file that breaks a rule is rejected.

## Limitations
Late rows older than the watermark are skipped. Deletes are not detected.
Changes with the same timestamp are ignored. region and status are not checked.
Amount has no stated unit. Only one run at a time is supported.