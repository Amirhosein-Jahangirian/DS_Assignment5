"""The analyst's record of work started. The pipeline never writes or deletes it."""
import argparse
import csv
import json
from datetime import datetime, timezone
from pathlib import Path


def open_case(published, cases, date, rank):
    base = Path(published) / f"date={date}"
    run_id = json.loads((base / "current.json").read_text())["run_id"]
    with open(base / "versions" / run_id / "queue.csv", newline="") as f:
        row = next(r for r in csv.DictReader(f) if int(r["rank"]) == rank)
    record = {"opened_at": datetime.now(timezone.utc).isoformat(), "date": date, "run_id": run_id,
              "case_ref": row["case_ref"], "rank": rank, "score": float(row["score"])}
    Path(cases).mkdir(parents=True, exist_ok=True)
    with open(Path(cases) / "case_log.jsonl", "a") as f:
        f.write(json.dumps(record) + "\n")
    return record


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    p.add_argument("--rank", type=int, default=50)
    p.add_argument("--published", default="/opt/lake/published")
    p.add_argument("--cases", default="/opt/cases")
    a = p.parse_args()
    print(open_case(a.published, a.cases, a.date, a.rank))
