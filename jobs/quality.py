"""Quality gate: schema, row counts and per-currency totals. Exit code 1 blocks publishing."""
import argparse
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

from jobs.session import get_spark
from jobs.silver import arrived, split_fields
from tools.make_sample import HEADER

SCHEMA = {
    "transaction_id": "string", "file_sha256": "string", "row_number": "bigint",
    "delivery_time": "timestamp", "event_time": "timestamp", "event_date": "string",
    "from_bank": "string", "from_account": "string", "to_bank": "string", "to_account": "string",
    "amount_paid": "decimal(28,8)", "payment_currency": "string",
    "amount_received": "decimal(28,8)", "receiving_currency": "string",
    "payment_format": "string", "is_laundering": "int",
}


def totals(df, amount, currency):
    rows = df.groupBy(currency).agg(F.sum(amount).cast("decimal(38,8)").alias("total")).collect()
    return {r[currency]: str(r["total"]) for r in rows}


def unresolved_headers(bronze):
    """Files with a wrong header and no later, correct file of the same name."""
    files = bronze.select("source_file", "header", "delivery_time").distinct()
    bad = files.filter(F.col("header") != HEADER).alias("bad")
    good = files.filter(F.col("header") == HEADER).alias("good")
    fixed = ((F.col("bad.source_file") == F.col("good.source_file"))
             & (F.col("good.delivery_time") > F.col("bad.delivery_time")))
    return sorted(r.source_file for r in bad.join(good, fixed, "left_anti").collect())


def check(spark, lake, run_id, as_of):
    run = Path(lake) / "runs" / run_id
    bronze = arrived(spark, lake, as_of)
    silver = spark.read.parquet(str(run / "silver"))
    quarantine = spark.read.parquet(str(run / "quarantine"))
    readable = bronze.filter(F.col("header") == HEADER)

    # Recompute totals from the raw text, not from the Silver code's output.
    source = (split_fields(readable)
              .join(quarantine.select("file_sha256", "row_number"),
                    ["file_sha256", "row_number"], "left_anti")
              .withColumn("amount_paid", F.expr("try_cast(amount_paid as decimal(28,8))"))
              .withColumn("amount_received", F.expr("try_cast(amount_received as decimal(28,8))")))
    counts = {"bronze": readable.count(), "silver": silver.count(), "quarantine": quarantine.count()}
    paid = {"source": totals(source, "amount_paid", "payment_currency"),
            "silver": totals(silver, "amount_paid", "payment_currency")}
    received = {"source": totals(source, "amount_received", "receiving_currency"),
                "silver": totals(silver, "amount_received", "receiving_currency")}
    bad_files = unresolved_headers(bronze)

    checks = {
        "schema": {f.name: f.dataType.simpleString() for f in silver.schema} == SCHEMA,
        "headers": not bad_files,
        "row_counts": counts["bronze"] == counts["silver"] + counts["quarantine"],
        "paid_totals": paid["source"] == paid["silver"],
        "received_totals": received["source"] == received["silver"],
    }
    report = {"run_id": run_id, "as_of": as_of, "passed": all(checks.values()), "checks": checks,
              "counts": counts, "bad_files": bad_files, "paid": paid, "received": received}
    (run / "quality.json").write_text(json.dumps(report, indent=2))
    return report


def require_passed(run):
    path = Path(run) / "quality.json"
    if not path.exists() or not json.loads(path.read_text())["passed"]:
        raise SystemExit(f"Quality gate has not passed for {run}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--as-of", required=True, help="same value as for Silver")
    p.add_argument("--lake", default="/opt/lake")
    a = p.parse_args()
    spark = get_spark("quality")
    report = check(spark, a.lake, a.run_id, a.as_of)
    print(json.dumps(report, indent=2))
    spark.stop()
    sys.exit(0 if report["passed"] else 1)
