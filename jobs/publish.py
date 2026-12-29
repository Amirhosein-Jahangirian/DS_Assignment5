"""Publish one day's queue as an immutable, masked version, then move the "current" pointer.

Readers follow current.json. It is replaced in one step, only after the version is complete.
"""
import argparse
import csv
import hashlib
import hmac
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from jobs.quality import require_passed
from jobs.session import get_spark

PRIVATE = ("bronze", "bronze_deliveries", "runs", "deliveries")


def mask(bank, account):
    key = os.environ.get("MASK_KEY", "dev-only-change-me").encode()
    return "acct_" + hmac.new(key, f"{bank}|{account}".encode(), hashlib.sha256).hexdigest()[:16]


def code_version():
    root = Path(__file__).resolve().parents[1]
    digest = hashlib.sha256()
    for path in sorted(root.glob("jobs/*.py")):
        digest.update(path.name.encode() + path.read_bytes())
    return {"git_commit": os.environ.get("CODE_REVISION", "unknown"), "jobs_sha256": digest.hexdigest()}


def lock_down(lake):
    """Only the pipeline user may enter the raw and intermediate folders."""
    for name in PRIVATE:
        folder = Path(lake) / name
        if folder.exists():
            folder.chmod(0o750)


def write_csv(path, columns, rows):
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(columns)
        for row in rows:
            writer.writerow([row[c] for c in columns])


def current_version(lake, date):
    pointer = Path(lake) / "published" / f"date={date}" / "current.json"
    return json.loads(pointer.read_text()) if pointer.exists() else None


def publish(spark, lake, run_id, date, rules_path="config/rules.json"):
    lake = Path(lake)
    run = lake / "runs" / run_id
    require_passed(run)
    lock_down(lake)
    quality = json.loads((run / "quality.json").read_text())
    base = lake / "published" / f"date={date}"
    final, tmp = base / "versions" / run_id, base / "versions" / f".{run_id}.tmp"

    if not final.exists():  # a finished version is never changed
        shutil.rmtree(tmp, ignore_errors=True)
        tmp.mkdir(parents=True)
        silver = spark.read.parquet(str(run / "silver"))
        queue = (spark.read.parquet(str(run / "gold" / "queue"))
                 .withColumn("event_date", F.lit(date)).orderBy("rank").collect())
        rows = [{**r.asDict(), "case_ref": r.transaction_id[:16],
                 "from_ref": mask(r.from_bank, r.from_account),
                 "to_ref": mask(r.to_bank, r.to_account)} for r in queue]
        write_csv(tmp / "queue.csv",
                  ["rank", "case_ref", "event_time", "from_ref", "to_ref", "amount_paid",
                   "payment_currency", "score", "prior_24h", "new_payees", "incoming_sum",
                   "reason", "rule_version"], rows)

        cases = spark.read.parquet(str(run / "gold" / "evidence")).withColumnRenamed("case_id", "case")
        support = (cases.join(silver.select("transaction_id", "event_time", "from_bank", "from_account",
                                            "amount_paid", "payment_currency", "amount_received",
                                            "receiving_currency"), "transaction_id")
                   .orderBy("case", "signal", "event_time", "transaction_id"))
        write_csv(tmp / "evidence.csv",
                  ["case_ref", "signal", "row_ref", "event_time", "from_ref", "amount_paid",
                   "payment_currency", "amount_received", "receiving_currency"],
                  ({**r.asDict(), "case_ref": r["case"][:16],
                    "row_ref": f"{r.file_sha256}:{r.row_number}",
                    "from_ref": mask(r.from_bank, r.from_account)} for r in support.toLocalIterator()))

        summary = (spark.read.parquet(str(run / "gold" / "bank_summary"))
                   .orderBy("bank", "currency").collect())
        write_csv(tmp / "bank_summary.csv",
                  ["bank", "currency", "payments_out", "total_paid", "payments_in", "total_received"],
                  summary)

        inputs = [json.loads(f.read_text()) for f in sorted((lake / "bronze_deliveries").glob("*.json"))]
        manifest = {
            "run_id": run_id, "date": date, "as_of": quality["as_of"],
            "published_at": datetime.now(timezone.utc).isoformat(),
            "rules": json.loads(Path(rules_path).read_text()),
            "code": code_version(),
            "inputs": [i for i in inputs if i["delivery_time"] <= quality["as_of"]],
            "quality": {k: quality[k] for k in ("passed", "checks", "counts")},
            "cases": len(rows),
        }
        (tmp / "manifest.json").write_text(json.dumps(manifest, indent=2))
        os.replace(tmp, final)

    live = current_version(lake, date)
    if live is None or quality["as_of"] >= live["as_of"]:  # an old retry never rolls back
        pointer = base / "current.json.tmp"
        pointer.write_text(json.dumps({"run_id": run_id, "as_of": quality["as_of"]}))
        os.replace(pointer, base / "current.json")
    return final


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--date", required=True)
    p.add_argument("--lake", default="/opt/lake")
    p.add_argument("--rules", default="config/rules.json")
    a = p.parse_args()
    spark = get_spark("publish")
    print(publish(spark, a.lake, a.run_id, a.date, a.rules))
    spark.stop()
