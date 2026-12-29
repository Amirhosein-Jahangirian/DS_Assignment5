"""Draft the note to the analyst: the case at a given rank in the old version, traced in the new one."""
import argparse
import csv
import json
from pathlib import Path

from pyspark.sql import functions as F

from jobs.queue import rank, score
from jobs.session import get_spark


def read(version, name):
    with open(version / name, newline="") as f:
        return list(csv.DictReader(f))


def draft(spark, lake, date, old_run, new_run, position, cases=None):
    lake = Path(lake)
    versions = lake / "published" / f"date={date}" / "versions"
    old = next(r for r in read(versions / old_run, "queue.csv") if int(r["rank"]) == position)
    ref = old["case_ref"]
    manifest = json.loads((versions / new_run / "manifest.json").read_text())
    rules = manifest["rules"]

    silver = spark.read.parquet(str(lake / "runs" / new_run / "silver")).filter(F.col("event_date") <= date)
    scored = score(silver, rules).filter(F.col("event_date") == date)
    everyone = rank(scored, {**rules, "queue_size": 10 ** 9})
    new = everyone.filter(F.substring("transaction_id", 1, 16) == ref).first()
    listed = new is not None and new.rank <= rules["queue_size"]
    new_score = new.score if new else 0.0

    if listed:
        advice = "Continue the review: the case is still in the queue."
    elif new_score >= float(old["score"]):
        advice = ("Finish the review you started. The case left the queue because other cases now rank "
                  "higher; its own score did not fall.")
    else:
        advice = "Re-check the evidence before continuing: the case's own score fell."

    lines = [f"# Note on case {ref} ({date})", "",
             f"| | Version you saw ({old_run}) | Current ({new_run}) |", "|---|---|---|",
             f"| Rank | {old['rank']} | {new.rank if new else 'not ranked'} |",
             f"| Score | {float(old['score'])} | {new_score} |",
             f"| In queue of {rules['queue_size']} | yes | {'yes' if listed else 'no'} |",
             f"| Reason | {old['reason']} | {new.reason if new else '-'} |", "",
             f"**Recommendation:** {advice}", "", "## Evidence"]
    for run_id in (old_run, new_run):
        found = [e for e in read(versions / run_id, "evidence.csv") if e["case_ref"] == ref]
        lines.append(f"- {run_id}: {len(found)} supporting rows in evidence.csv"
                     + (", for example " + ", ".join(e["row_ref"][:12] + "...:" + e["row_ref"].split(":")[1]
                                                     for e in found[:3]) if found else ""))
    log = Path(cases) / "case_log.jsonl" if cases else None
    if log and log.exists():
        lines += ["", "## Work already recorded"] + [
            f"- {line}" for line in log.read_text().splitlines() if ref in line]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--date", required=True)
    p.add_argument("--old-run", required=True)
    p.add_argument("--new-run", required=True)
    p.add_argument("--rank", type=int, default=50)
    p.add_argument("--lake", default="/opt/lake")
    p.add_argument("--cases", default="/opt/cases")
    a = p.parse_args()
    spark = get_spark("handover")
    note = draft(spark, a.lake, a.date, a.old_run, a.new_run, a.rank, a.cases)
    out = Path(a.lake) / "results"
    out.mkdir(exist_ok=True)
    (out / "analyst_note.md").write_text(note)
    print(note)
    spark.stop()
