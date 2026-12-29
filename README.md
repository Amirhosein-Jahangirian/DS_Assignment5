# Morning AML review queue

Put `HI-Small_Trans.csv` in `data/raw/`. Raw data is never committed.
## Run

    docker compose up -d --build --scale spark-worker=2
    docker compose exec airflow python -m jobs.smoke
