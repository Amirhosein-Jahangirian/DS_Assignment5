#!/bin/sh
# Usage: sh tools/benchmark.sh <run_id>. Three repeats of each of the three setups.
set -eu
RUN=$1
bench() {  # workers partitioning
    docker compose up -d --scale spark-worker="$1" spark-master spark-worker airflow
    sleep 20
    for _ in 1 2 3; do
        docker compose exec -T airflow python -m tools.benchmark --run-id "$RUN" \
            --label "$1workers-$2" --partitioning "$2"
    done
}
bench 1 default
bench 2 default
bench 2 account
mkdir -p results && docker compose cp airflow:/opt/lake/results/benchmarks results/
