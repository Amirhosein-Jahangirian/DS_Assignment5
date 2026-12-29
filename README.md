# Morning AML review queue

PySpark Bronze/Silver/Gold pipeline, Airflow TaskFlow DAG and versioned publication.
Put `HI-Small_Trans.csv` in `data/raw/`. Raw data is never committed. Give Docker about 10 GB.

    ./run.sh 2022-09-02 010          # date, and the bank whose file arrives late

Airflow: http://localhost:8081 (password: `docker compose logs airflow | grep -i password`).
Spark: http://localhost:8080. To change the delivery split, start over with `docker compose down -v`.

| Task | Command |
|---|---|
| Tests | `docker compose exec airflow python -m pytest -q -p no:cacheprovider` |
| Experiments 1-8 | `docker compose exec airflow python -m tools.experiments` |
| Experiment 6, real worker loss | `sh tools/experiment6.sh <date> <run_id>` |
| Backfill | `docker compose exec airflow airflow backfill create --dag-id aml_queue --from-date 2022-09-03 --to-date 2022-09-06` |
| Evaluation | `docker compose exec airflow python -m jobs.evaluate --run-id <run_id>` |
| Audit CSV (small inputs only) | `docker compose exec airflow python -m tools.audit_csv --run-id <run_id>` |
| Denied raw read | `sh tools/check_access.sh` |
| Analyst records a started case | `docker compose run --rm analyst python tools/case_log.py --date <date> --rank 50` |
| Benchmarks | `sh tools/benchmark.sh <run_id>` |
| Analyst note | `docker compose exec airflow python -m tools.handover --date <date> --old-run <a> --new-run <b>` |

A backfill run with logical date D+1 08:00 covers day D with what had arrived by then. To include
later files, add `--reprocess-behavior completed --dag-run-conf '{"as_of":"..."}'`.
Scheduled runs need the DAG unpaused. Rules: `docs/rules.md`. Data: `docs/data_dictionary.md`.
