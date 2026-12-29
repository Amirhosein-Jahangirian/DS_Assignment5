#!/bin/sh
# Real interrupted release: kill one worker while the queue job runs on the full data.
# Usage: sh tools/experiment6.sh 2022-09-02 <run_id that already passed quality> [seconds]
set -eu
DATE=$1; RUN=$2; WAIT=${3:-30}
out=results/experiment6; mkdir -p "$out"
ex() { docker compose exec -T airflow "$@"; }
pointer() { ex cat "/opt/lake/published/date=$DATE/current.json" || echo none; }

pointer > "$out/before.json"
ex python -m jobs.queue --run-id "$RUN" --date "$DATE" > "$out/queue.log" 2>&1 &
job=$!
sleep "$WAIT"
kill -0 $job || { echo "Job already finished; use fewer seconds"; exit 1; }
worker=$(docker compose ps -q spark-worker | head -n 1)
docker kill "$worker"
pointer > "$out/during.json"
wait $job
docker start "$worker"
ex python -m jobs.publish --run-id "$RUN" --date "$DATE"
pointer > "$out/after.json"
ex sh -c "tail -n +2 /opt/lake/published/date=$DATE/versions/$RUN/queue.csv | cut -d, -f2 | sort | uniq -d" > "$out/duplicates.txt"
cmp "$out/before.json" "$out/during.json" && [ ! -s "$out/duplicates.txt" ] \
  && echo "PASS: reader unchanged during the write, no duplicate cases"
grep -iE "lost executor|worker lost" "$out/queue.log" | head -n 5
