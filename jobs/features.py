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
def new_payees_24h(payments):
    """How many payees this account paid for the first time in [t - 24 h, t)."""
    pair = Window.partitionBy(*ACCOUNT, "to_bank", "to_account").orderBy("event_time", "transaction_id")
    other = (F.col("from_bank") != F.col("to_bank")) | (F.col("from_account") != F.col("to_account"))
    return (payments.withColumn("epoch", seconds())
            .withColumn("is_first", (other & (F.row_number().over(pair) == 1)).cast("int"))
            .withColumn("new_payees", F.coalesce(F.sum("is_first").over(before(DAY, *ACCOUNT)), F.lit(0)))
            .drop("epoch"))


def incoming_recent(payments, hours):
    """Money received in this payment's currency during [t - hours, t), from other accounts."""
    out = payments.select("*", F.col("from_bank").alias("bank"), F.col("from_account").alias("account"),
                          F.col("payment_currency").alias("currency"),
                          F.lit(None).cast("decimal(28,8)").alias("incoming"))
    into = (payments
            .filter((F.col("from_bank") != F.col("to_bank")) | (F.col("from_account") != F.col("to_account")))
            .select("event_time", F.col("to_bank").alias("bank"), F.col("to_account").alias("account"),
                    F.col("receiving_currency").alias("currency"),
                    F.col("amount_received").alias("incoming")))
    window = before(hours * 3600, "bank", "account", "currency")
    return (out.unionByName(into, allowMissingColumns=True)
            .withColumn("epoch", seconds())
            .withColumn("incoming_sum", F.sum("incoming").over(window))
            .filter(F.col("transaction_id").isNotNull())
            .drop("bank", "account", "currency", "incoming", "epoch"))
