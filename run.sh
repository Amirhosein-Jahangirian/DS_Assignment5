#!/bin/sh
# One command: build, start, deliver, publish at 08:00, then publish again after the late file.
# Usage: ./run.sh [DATE] [LATE_BANK]    e.g. ./run.sh 2022-09-02 010
set -eu
DATE=${1:-2022-09-02}
BANK=${2:-010}
NEXT=$(python3 -c "import datetime as d;print(d.date.fromisoformat('$DATE')+d.timedelta(1))")
RAW=data/raw/HI-Small_Trans.csv
[ -f "$RAW" ] || { echo "Put HI-Small_Trans.csv in data/raw/"; exit 1; }
[ -f .env ] || python3 -c "import secrets;print('MASK_KEY='+secrets.token_hex(32))" > .env
export CODE_REVISION=$(git rev-parse HEAD 2>/dev/null || echo unknown)

docker compose build spark-master
docker compose up -d --scale spark-worker=2
ex() { docker compose exec -T airflow "$@"; }
until ex airflow db check >/dev/null 2>&1; do sleep 5; done
sleep 20
ex airflow dags reserialize

ex sh -c "test -f /opt/lake/deliveries/schedule.csv || python -m tools.simulate_delivery \
  /opt/data/raw/HI-Small_Trans.csv /opt/lake/deliveries --late-date $DATE --late-bank $BANK"

for as_of in "${NEXT}T08:00:00Z" "${NEXT}T09:30:00Z"; do
    ex airflow dags test aml_queue "$as_of" -c "{\"date\":\"$DATE\",\"as_of\":\"$as_of\"}"
    ex cat "/opt/lake/published/date=$DATE/current.json"; echo
done
