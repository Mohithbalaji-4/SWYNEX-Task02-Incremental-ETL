"""Creates synthetic test inputs, runs the ETL and records observed results."""
import shutil
import pandas as pd
from etl import ROOT, main, read_csv

INPUT, OUTPUT = ROOT / "input", ROOT / "output"
shutil.rmtree(OUTPUT, ignore_errors=True)  # start clean every time
data = read_csv(INPUT / "practice-data.csv")

# Synthetic inputs made from the practice data
data.head(100).to_csv(INPUT / "synthetic_baseline.csv", index=False)
changes = pd.DataFrame([
    ["EVENT-0161", "ORDER-0001", "2026-01-08T09:00:00Z", "North", "500", "closed"],
    ["EVENT-0162", "ORDER-0161", "2026-01-08T10:00:00Z", "East", "250", "open"],
], columns=data.columns)
changes.to_csv(INPUT / "synthetic_changes.csv", index=False)
(INPUT / "synthetic_empty.csv").write_text("")
bad = changes.copy()
bad.loc[0, "amount"] = "-5"
bad.to_csv(INPUT / "synthetic_negative.csv", index=False)

tests = [
    ("T01", "Baseline load (first 100 rows)", "synthetic_baseline.csv", "inserted=100 updated=0"),
    ("T02", "Incremental load (full file)", "practice-data.csv", "selected=61 inserted=60 updated=0 unchanged=1 total=160"),
    ("T03", "Rerun same file", "practice-data.csv", "inserted=0 updated=0 unchanged=1 total=160"),
    ("T04", "Upsert one old and one new order", "synthetic_changes.csv", "inserted=1 updated=1 unchanged=0 total=161"),
    ("T05", "Empty input", "synthetic_empty.csv", "REJECTED"),
    ("T06", "Constraint violation: negative amount", "synthetic_negative.csv", "REJECTED invalid or negative amount"),
]

results = []
for test_id, case, name, expected in tests:
    target = OUTPUT / "orders.csv"
    before = target.read_bytes() if target.exists() else b""
    observed = main(INPUT / name, OUTPUT)
    passed = expected in observed
    if expected.startswith("REJECTED"):
        passed = passed and target.read_bytes() == before  # target must not change
    results.append([test_id, case, expected, observed, "Pass" if passed else "Fail", "output/run_log.txt"])

table = pd.DataFrame(results, columns=["test_id", "test_case", "expected", "observed", "pass_fail", "evidence"])
table.to_csv(ROOT / "references" / "validation-template.csv", index=False)
print(f"\n{(table.pass_fail == 'Pass').sum()} of {len(table)} tests passed")