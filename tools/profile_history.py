"""Show how the signals are distributed on the earlier dates. Never reads the labels."""
import argparse
from pathlib import Path

from pyspark.sql import functions as F

from jobs.features import new_payees_24h, prior_24h
from jobs.session import get_spark

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--lake", default="/opt/lake")
    a = p.parse_args()
    spark = get_spark("profile")
    silver = spark.read.parquet(str(Path(a.lake) / "runs" / a.run_id / "silver")).drop("is_laundering")
    days = silver.groupBy("event_date").count().orderBy("event_date")
    days.show(100)
    dates = [r.event_date for r in days.collect()]
    if len(dates) <= 3:
        raise SystemExit("Need more than three event dates")
    history = silver.filter(F.col("event_date") < dates[-3])
    print(f"Profiling dates before {dates[-3]} (the last three are held out)")
    features = new_payees_24h(prior_24h(history))
    points = [0.5, 0.9, 0.99, 0.999]
    for name in ("prior_24h", "new_payees"):
        values = features.approxQuantile(name, points, 0.0005)
        print(name, dict(zip(points, values)))
    spark.stop()
