"""Time the Gold pipeline on Silver from an existing run and record the evidence.

Same code for 1 and 2 workers. --partitioning account repartitions by sending account first.
"""
import argparse
import contextlib
import io
import json
import time
import urllib.request
from pathlib import Path

from pyspark.sql import functions as F

from jobs.queue import rank, score
from jobs.session import get_spark
from jobs.summaries import summarize


def api(spark, path):
    base = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}"
    with urllib.request.urlopen(f"{base}/{path}") as response:
        return json.load(response)


def fingerprint(df):
    """Order-independent: row count and sum of row hashes."""
    row = df.agg(F.count("*").alias("n"),
                 F.sum(F.xxhash64(*sorted(df.columns)).cast("decimal(38,0)")).alias("h")).first()
    return [row.n, str(row.h)]


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--label", required=True, help="e.g. 2workers-account")
    p.add_argument("--partitioning", choices=["default", "account"], default="default")
    p.add_argument("--lake", default="/opt/lake")
    a = p.parse_args()
    rules = json.loads(Path("config/rules.json").read_text())
    spark = get_spark(f"benchmark-{a.label}")
    partitions = int(spark.conf.get("spark.sql.shuffle.partitions"))

    start = time.monotonic()
    silver = spark.read.parquet(str(Path(a.lake) / "runs" / a.run_id / "silver"))
    if a.partitioning == "account":
        silver = silver.repartition(partitions, "from_bank", "from_account")
    queue = rank(score(silver, rules), rules)
    banks = summarize(silver)
    output = {"queue": fingerprint(queue), "bank_summary": fingerprint(banks)}
    seconds = time.monotonic() - start

    time.sleep(3)  # let the UI receive the last task events
    stages = api(spark, "stages")
    executors = [e for e in api(spark, "allexecutors") if e["id"] != "driver"]
    plan = io.StringIO()
    with contextlib.redirect_stdout(plan):
        queue.explain("formatted")
    result = {
        "label": a.label, "partitioning": a.partitioning, "seconds": round(seconds, 1),
        "shuffle_write_bytes": sum(s["shuffleWriteBytes"] for s in stages),
        "shuffle_read_bytes": sum(s["shuffleReadBytes"] for s in stages),
        "executor_cores": spark.conf.get("spark.executor.cores"),
        "executor_memory": spark.conf.get("spark.executor.memory"),
        "shuffle_partitions": partitions,
        "executors": [{"id": e["id"], "host": e["hostPort"].split(":")[0],
                       "tasks": e["completedTasks"]} for e in executors],
        "output": output,
    }
    out = Path(a.lake) / "results" / "benchmarks"
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{a.label}-{int(time.time())}.json").write_text(json.dumps(result, indent=2))
    (out / f"{a.label}-plan.txt").write_text(plan.getvalue())
    print(json.dumps(result, indent=2))
    spark.stop()
