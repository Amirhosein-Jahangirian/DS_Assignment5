"""Gold: score every payment and keep the top cases of each day, with evidence."""
import argparse
import json
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

from jobs.features import DAY, incoming_recent, new_payees_24h, prior_24h
from jobs.quality import require_passed
from jobs.session import get_spark


def score(silver, rules):
    v, n, p = rules["velocity"], rules["new_payees"], rules["pass_through"]
    payments = silver.drop("is_laundering")  # labels never reach the scoring code
    payments = incoming_recent(new_payees_24h(prior_24h(payments)), p["window_hours"])

    ratio = F.try_divide("amount_paid", "incoming_sum").cast("double")
    return (payments
            .withColumn("velocity_points", F.lit(v["weight"])
                        * F.least(F.col("prior_24h") / v["full_at"], F.lit(1.0)))
            .withColumn("new_payee_points", F.lit(n["weight"])
                        * F.least(F.col("new_payees") / n["full_at"], F.lit(1.0)))
            .withColumn("pass_through_points", F.when(
                ratio.between(p["min_ratio"], p["max_ratio"]), F.lit(float(p["weight"])))
                .otherwise(F.lit(0.0)))
            .withColumn("score", F.round(
                F.col("velocity_points") + F.col("new_payee_points")
                + F.col("pass_through_points"), 4)))


def rank(scored, rules):
    # transaction_id is unique and derived from the source row, so ties are stable.
    order = Window.partitionBy("event_date").orderBy(
        F.desc("score"), F.asc("event_time"), F.asc("transaction_id"))
    reason = F.concat_ws(
        "; ",
        F.when(F.col("velocity_points") > 0, F.format_string(
            "%d earlier payments in 24 h", "prior_24h")),
        F.when(F.col("new_payee_points") > 0, F.format_string(
            "%d new payees in 24 h", "new_payees")),
        F.when(F.col("pass_through_points") > 0, F.lit("pays out about what just came in")))
    return (scored.filter(F.col("score") > 0)
            .withColumn("rank", F.row_number().over(order))
            .filter(F.col("rank") <= rules["queue_size"])
            .withColumn("reason", reason)
            .withColumn("rule_version", F.lit(rules["rule_version"])))


def evidence(queue, silver, rules):
    """One row per (case, signal, supporting source row)."""
    hours = rules["pass_through"]["window_hours"]
    case = F.broadcast(queue.select(
        F.col("transaction_id").alias("case_id"), F.col("event_time").alias("t"),
        "from_bank", "from_account", "to_bank", "to_account", "payment_currency")).alias("c")
    row = silver.drop("is_laundering").alias("s")
    age = F.unix_timestamp("c.t") - F.unix_timestamp("s.event_time")

    def same(a, b):
        return F.col(a) == F.col(b)

    def within(limit):
        return (age > 0) & (age <= limit)

    def pick(joined, signal):
        return joined.select("c.case_id", F.lit(signal).alias("signal"),
                             "s.transaction_id", "s.file_sha256", "s.row_number")

    sender = same("s.from_bank", "c.from_bank") & same("s.from_account", "c.from_account")
    velocity = row.join(case, sender & same("s.payment_currency", "c.payment_currency") & within(DAY))

    pair = Window.partitionBy("from_bank", "from_account", "to_bank", "to_account").orderBy(
        "event_time", "transaction_id")
    firsts = (silver.drop("is_laundering").withColumn("n", F.row_number().over(pair))
              .filter((F.col("n") == 1) & ((F.col("from_bank") != F.col("to_bank"))
                                           | (F.col("from_account") != F.col("to_account"))))
              .alias("s"))
    payees = firsts.join(case, sender & within(DAY))

    receiver = (same("s.to_bank", "c.from_bank") & same("s.to_account", "c.from_account")
                & same("s.receiving_currency", "c.payment_currency"))
    other = (F.col("s.from_bank") != F.col("s.to_bank")) | (F.col("s.from_account") != F.col("s.to_account"))
    incoming = row.join(case, receiver & other & within(hours * 3600))

    return (pick(velocity, "velocity")
            .unionByName(pick(payees, "new_payees"))
            .unionByName(pick(incoming, "pass_through")))


def build(spark, lake, run_id, rules, date=None):
    run = Path(lake) / "runs" / run_id
    require_passed(run)
    silver = spark.read.parquet(str(run / "silver"))
    if date:  # history up to that day; later rows can never matter
        silver = silver.filter(F.col("event_date") <= date)
    scored = score(silver, rules)
    if date:
        scored = scored.filter(F.col("event_date") == date)
    queue_path = str(run / "gold" / "queue")
    writer = rank(scored, rules).write.mode("overwrite")
    if not date:
        writer = writer.partitionBy("event_date")
    writer.parquet(queue_path)
    queue = spark.read.parquet(queue_path)
    evidence(queue, silver, rules).write.mode("overwrite").parquet(str(run / "gold" / "evidence"))


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--lake", default="/opt/lake")
    p.add_argument("--rules", default="config/rules.json")
    p.add_argument("--date", help="only build this event date")
    a = p.parse_args()
    spark = get_spark("queue")
    build(spark, a.lake, a.run_id, json.loads(Path(a.rules).read_text()), a.date)
    spark.stop()
