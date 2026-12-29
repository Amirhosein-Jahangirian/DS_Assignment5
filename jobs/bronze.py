"""Bronze: keep every raw line, identified by (file checksum, row number).

A file whose bytes were already loaded adds no rows, whatever its name.
Every delivery, including a replay, is recorded in a small JSON log.
"""
import argparse
import csv
import hashlib
import json
from pathlib import Path

from pyspark.sql import functions as F

from jobs.lake import lock_down
from jobs.session import get_spark


def sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def ingest(spark, path, delivery_time, lake):
    path, lake = Path(path).resolve(), Path(lake).resolve()
    checksum = sha256(path)
    target = lake / "bronze" / f"file_sha256={checksum}"
    log_dir = lake / "bronze_deliveries"
    log_dir.mkdir(parents=True, exist_ok=True)
    delivery_id = hashlib.sha256(f"{path.name}|{delivery_time}|{checksum}".encode()).hexdigest()[:16]
    log_file = log_dir / f"{delivery_id}.json"
    if log_file.exists():  # retry of a delivery that already finished
        return json.loads(log_file.read_text())

    with open(path, encoding="utf-8", newline="") as f:
        header = f.readline().rstrip("\r\n")

    added = 0
    if not (target / "_SUCCESS").exists():  # new content, or an interrupted write
        lines = (
            spark.sparkContext.textFile(str(path))
            .zipWithIndex()
            .filter(lambda pair: pair[1] > 0)  # line 0 is the header
            .map(lambda pair: (pair[1], pair[0]))
        )
        (
            spark.createDataFrame(lines, "row_number long, raw_line string")
            .withColumn("header", F.lit(header))
            .withColumn("source_file", F.lit(path.name))
            .withColumn("delivery_time", F.to_timestamp(F.lit(delivery_time)))
            .write.mode("overwrite")
            .parquet(str(target))
        )
        added = spark.read.parquet(str(target)).count()

    record = {"delivery_id": delivery_id, "source_file": path.name, "file_sha256": checksum,
              "delivery_time": delivery_time, "rows_added": added}
    tmp = log_file.with_suffix(".tmp")
    tmp.write_text(json.dumps(record))
    tmp.replace(log_file)  # appears all at once
    lock_down(lake)
    return record


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("delivery_dir", help="folder written by simulate_delivery.py")
    p.add_argument("--lake", default="/opt/lake")
    p.add_argument("--as-of", help="only take deliveries that have arrived by then")
    a = p.parse_args()
    spark = get_spark("bronze")
    with open(Path(a.delivery_dir) / "schedule.csv", newline="") as f:
        for item in csv.DictReader(f):
            # Same ISO format everywhere, so text comparison is time comparison.
            if a.as_of and item["delivery_time"] > a.as_of:
                continue
            print(ingest(spark, Path(a.delivery_dir) / item["file"], item["delivery_time"], a.lake))
    spark.stop()
