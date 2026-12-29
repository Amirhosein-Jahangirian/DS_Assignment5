"""For small inputs: the 11 original fields in source order, then prior_24h and score."""
import argparse
import csv
import json
from pathlib import Path

from pyspark.sql import functions as F

from jobs.queue import score
from jobs.session import get_spark
from tools.make_sample import HEADER


def write_audit(spark, lake, run_id, rules, out):
    run = Path(lake) / "runs" / run_id
    silver = spark.read.parquet(str(run / "silver"))
    raw = spark.read.parquet(str(Path(lake) / "bronze")).select("file_sha256", "row_number", "raw_line")
    rows = (score(silver, rules).join(raw, ["file_sha256", "row_number"])
            .orderBy("event_time", "file_sha256", "row_number")
            .select("raw_line", "prior_24h", "score").collect())
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(HEADER.split(",") + ["prior_24h", "score"])
        for row in rows:
            writer.writerow(row.raw_line.split(",") + [row.prior_24h, row.score])


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--lake", default="/opt/lake")
    p.add_argument("--rules", default="config/rules.json")
    p.add_argument("--out", default="/opt/lake/results/audit.csv")
    a = p.parse_args()
    spark = get_spark("audit")
    write_audit(spark, a.lake, a.run_id, json.loads(Path(a.rules).read_text()), a.out)
    spark.stop()
