"""Silver: type the Bronze rows that had arrived by --as-of; quarantine bad ones."""
import argparse
from pathlib import Path

from pyspark.sql import functions as F

from jobs.lake import lock_down
from jobs.session import get_spark
from tools.make_sample import HEADER

# The file has two columns called "Account", so fields are named by position.
FIELDS = ["ts", "from_bank", "from_account", "to_bank", "to_account", "amount_received",
          "receiving_currency", "amount_paid", "payment_currency", "payment_format", "is_laundering"]
AMOUNT = r"^\d{1,20}(\.\d{1,8})?$"  # anything else would be rounded or lost


def arrived(spark, lake, as_of):
    bronze = spark.read.parquet(str(Path(lake) / "bronze"))
    return bronze.filter(F.col("delivery_time") <= F.to_timestamp(F.lit(as_of)))


def split_fields(bronze):
    parts = F.split("raw_line", ",", -1)
    return bronze.select(
        "file_sha256", "row_number", "raw_line", "source_file", "delivery_time",
        F.size(parts).alias("n_fields"),
        *[F.get(parts, i).alias(name) for i, name in enumerate(FIELDS)])


def parse(bronze):
    rows = split_fields(bronze.filter(F.col("header") == HEADER))
    rows = (rows
            .withColumn("event_time", F.try_to_timestamp("ts", F.lit("yyyy/MM/dd HH:mm")))
            .withColumn("paid", F.expr("try_cast(amount_paid as decimal(28,8))"))
            .withColumn("received", F.expr("try_cast(amount_received as decimal(28,8))")))

    def check(bad, reason):
        return F.when(F.coalesce(bad, F.lit(True)), F.lit(reason))

    required = ["from_bank", "from_account", "to_bank", "to_account",
                "receiving_currency", "payment_currency", "payment_format"]
    reasons = F.concat_ws(
        ";",
        check(F.col("n_fields") != 11, "wrong_field_count"),
        check(F.col("event_time").isNull(), "bad_timestamp"),
        check(~F.col("amount_paid").rlike(AMOUNT), "bad_amount_paid"),
        check(~F.col("amount_received").rlike(AMOUNT), "bad_amount_received"),
        check(~F.col("is_laundering").isin("0", "1"), "bad_label"),
        *[check(F.length(c) == 0, f"missing_{c}") for c in required])
    rows = rows.withColumn("reasons", reasons)

    quarantine = rows.filter(F.col("reasons") != "").select(
        "file_sha256", "row_number", "source_file", "raw_line", "reasons")
    silver = rows.filter(F.col("reasons") == "").select(
        F.sha2(F.concat_ws(":", "file_sha256", F.col("row_number").cast("string")), 256)
        .alias("transaction_id"),
        "file_sha256", "row_number", "delivery_time", "event_time",
        F.date_format("event_time", "yyyy-MM-dd").alias("event_date"),
        "from_bank", "from_account", "to_bank", "to_account",
        F.col("paid").alias("amount_paid"), "payment_currency",
        F.col("received").alias("amount_received"), "receiving_currency", "payment_format",
        F.col("is_laundering").cast("int").alias("is_laundering"))
    return silver, quarantine


def build(spark, lake, run_id, as_of):
    run = Path(lake) / "runs" / run_id
    silver, quarantine = parse(arrived(spark, lake, as_of))
    silver.write.mode("overwrite").partitionBy("event_date").parquet(str(run / "silver"))
    quarantine.write.mode("overwrite").parquet(str(run / "quarantine"))
    lock_down(lake)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--as-of", required=True, help="e.g. 2022-09-02T08:00:00Z")
    p.add_argument("--lake", default="/opt/lake")
    a = p.parse_args()
    spark = get_spark("silver")
    build(spark, a.lake, a.run_id, a.as_of)
    spark.stop()
