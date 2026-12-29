import os
import time

from pyspark.sql import SparkSession


def get_spark(app_name):
    # collect() converts timestamps to the driver's local zone, so pin it to UTC.
    os.environ["TZ"] = "UTC"
    time.tzset()
    return (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER_URL", "local[2]"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.executor.cores", os.environ.get("EXECUTOR_CORES", "2"))
        .config("spark.executor.memory", os.environ.get("EXECUTOR_MEMORY", "2g"))
        .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "64"))
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .getOrCreate()
    )
