"""Signals for each payment at time t, using only rows strictly before t."""
from pyspark.sql import Window
from pyspark.sql import functions as F

ACCOUNT = ["from_bank", "from_account"]
DAY = 24 * 3600


def seconds():
    return F.unix_timestamp("event_time")


def before(window_seconds, *keys):
    """The range [t - window_seconds, t). Times are whole seconds."""
    return Window.partitionBy(*keys).orderBy("epoch").rangeBetween(-window_seconds, -1)


def prior_24h(payments):
    window = before(DAY, *ACCOUNT, "payment_currency")
    return (payments.withColumn("epoch", seconds())
            .withColumn("prior_24h", F.count(F.lit(1)).over(window))
            .drop("epoch"))
