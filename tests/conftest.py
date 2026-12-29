import os

# Tests use temporary local files, so they never run on the cluster.
os.environ["SPARK_MASTER_URL"] = "local[2]"
