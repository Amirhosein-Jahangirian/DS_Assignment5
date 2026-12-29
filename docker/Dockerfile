# One image for Airflow (the Spark driver), the master and the workers,
# so Python, Java and PySpark versions always match.
FROM apache/airflow:3.3.2-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless procps \
 && rm -rf /var/lib/apt/lists/* \
 && mkdir -p /opt/lake && chown airflow:0 /opt/lake && chmod 775 /opt/lake \
 && mkdir -p /opt/cases && chmod 1777 /opt/cases

USER airflow
COPY requirements.txt requirements-dev.txt /tmp/
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-dev.txt
ENV SPARK_HOME=/home/airflow/.local/lib/python3.12/site-packages/pyspark
ENV PYTHONPATH=/opt/app PYSPARK_PYTHON=python
