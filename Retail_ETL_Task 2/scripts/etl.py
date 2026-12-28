"""Incremental ETL: updated_at watermark + upsert by order_id."""
import sys
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
FIELDS = ["event_id", "order_id", "updated_at", "region", "amount", "status"]
TIME_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def read_csv(path):
    return pd.read_csv(path, dtype=str, keep_default_na=False)


def parse_time(values):
    return pd.to_datetime(values, format=TIME_FORMAT, errors="coerce", utc=True)


def validate(df):
    """Reject the whole batch if any rule is broken."""
    missing = [c for c in FIELDS if c not in df.columns]
    if missing:
        raise ValueError(f"missing columns {missing}")
    if df.empty:
        raise ValueError("no data rows")
    if df[FIELDS].apply(lambda c: c.str.strip().eq("")).any().any():
        raise ValueError("blank values found")
    if parse_time(df["updated_at"]).isna().any():
        raise ValueError("invalid updated_at")
    amounts = pd.to_numeric(df["amount"], errors="coerce")
    if (amounts.isna() | (amounts < 0)).any():
        raise ValueError("invalid or negative amount")
    if df["event_id"].duplicated().any():
        raise ValueError("duplicate event_id")
    if df.duplicated(["order_id", "updated_at"]).any():
        raise ValueError("same order_id and updated_at appear twice")


def run(source, out_dir):
    target_file = out_dir / "orders.csv"
    watermark_file = out_dir / "watermark.txt"

    # EXTRACT
    batch = read_csv(source)
    validate(batch)
    watermark = watermark_file.read_text().strip() if watermark_file.exists() else ""
    if watermark:
        # >= so a late row with the same timestamp is not missed
        batch = batch[parse_time(batch["updated_at"]) >= pd.Timestamp(watermark)]

    # TRANSFORM: keep only the latest row for each order_id
    latest = batch[FIELDS].sort_values("updated_at").drop_duplicates("order_id", keep="last")

    # LOAD: upsert by order_id
    target = read_csv(target_file) if target_file.exists() else pd.DataFrame(columns=FIELDS)
    orders = {row["order_id"]: row for row in target.to_dict("records")}
    inserted = updated = unchanged = 0
    for row in latest.to_dict("records"):
        old = orders.get(row["order_id"])
        if old is None:
            inserted += 1
        elif row["updated_at"] > old["updated_at"]:
            updated += 1
        else:
            unchanged += 1
            continue
        orders[row["order_id"]] = row

    out_dir.mkdir(parents=True, exist_ok=True)
    result = pd.DataFrame(list(orders.values()), columns=FIELDS).sort_values("order_id")
    result.to_csv(target_file, index=False)
    if len(result):
        watermark = result["updated_at"].max()
        watermark_file.write_text(watermark)
    return (f"selected={len(batch)} inserted={inserted} updated={updated} "
            f"unchanged={unchanged} total={len(result)} watermark={watermark}")


def main(source, out_dir):
    try:
        message = "SUCCESS " + run(source, out_dir)
    except (FileNotFoundError, pd.errors.EmptyDataError, ValueError) as error:
        message = f"REJECTED {error}"
    message = f"{source.name}: {message}"
    out_dir.mkdir(parents=True, exist_ok=True)
    with open(out_dir / "run_log.txt", "a", encoding="utf-8") as log:
        log.write(message + "\n")
    print(message)
    return message


if __name__ == "__main__":
    source = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "input" / "practice-data.csv"
    main(source, ROOT / "output")