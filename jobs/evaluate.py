"""Evaluate frozen rules on the final three event dates. The only scoring-side use of labels."""
import argparse
import json
from pathlib import Path

from pyspark.sql import functions as F

from jobs.queue import rank, score
from jobs.session import get_spark

LIMITS = (20, 50)


def evaluate(spark, lake, run_id, rules, dates=None):
    run = Path(lake) / "runs" / run_id
    silver = spark.read.parquet(str(run / "silver"))
    dates = dates or sorted(r.event_date for r in silver.select("event_date").distinct().collect())[-3:]
    history = silver.filter(F.col("event_date") <= max(dates))
    scored = score(history, rules).filter(F.col("event_date").isin(dates)).cache()
    labels = history.select("transaction_id", "is_laundering")
    queue = rank(scored, {**rules, "queue_size": max(LIMITS)}).join(labels, "transaction_id").cache()

    results = []
    for day in sorted(dates):
        truth = history.filter(F.col("event_date") == day)
        total, positives = truth.count(), truth.filter("is_laundering = 1").count()
        for limit in LIMITS:
            picked = queue.filter((F.col("event_date") == day) & (F.col("rank") <= limit))
            n, tp = picked.count(), picked.filter("is_laundering = 1").count()
            results.append({"date": day, "limit": limit, "transactions": total, "laundering": positives,
                            "selected": n, "true_positives": tp, "false_positives": n - tp,
                            "precision": tp / n if n else None,
                            "recall": tp / positives if positives else None})

    columns = ["event_date", "transaction_id", "score", "prior_24h", "new_payees", "incoming_sum",
               "amount_paid", "payment_currency"]
    top_false = queue.filter("is_laundering = 0").orderBy("event_date", "rank").select(*columns).first()
    chosen = queue.filter(F.col("rank") <= max(LIMITS)).select("transaction_id")
    missed = (scored.join(labels, "transaction_id").filter("is_laundering = 1")
              .join(chosen, "transaction_id", "left_anti")
              .orderBy(F.desc("score"), "event_time", "transaction_id").select(*columns).first())
    report = {"rule_version": rules["rule_version"], "dates": sorted(dates), "results": results,
              "example_false_positive": top_false.asDict() if top_false else None,
              "example_missed": missed.asDict() if missed else None}
    (run / "evaluation.json").write_text(json.dumps(report, indent=2, default=str))
    return report


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--dates", nargs="*", help="default: final three event dates")
    p.add_argument("--lake", default="/opt/lake")
    p.add_argument("--rules", default="config/rules.json")
    a = p.parse_args()
    spark = get_spark("evaluate")
    print(json.dumps(evaluate(spark, a.lake, a.run_id, json.loads(Path(a.rules).read_text()), a.dates),
                     indent=2, default=str))
    spark.stop()
