"""Show which hosts ran tasks. With two workers there should be two hosts."""
import socket
import time

from jobs.session import get_spark


def host(_):
    time.sleep(1)
    return socket.gethostname()


if __name__ == "__main__":
    spark = get_spark("smoke")
    hosts = spark.sparkContext.parallelize(range(16), 16).map(host).countByValue()
    print("tasks per host:", dict(hosts))
    spark.stop()
