"""Split the source CSV into delivery files with simulated delivery times.

Day D arrives at D+1 07:00 UTC. Optionally one bank's rows for one day are
held back and arrive at D+1 09:15. Lines are copied byte for byte.
"""
import argparse
import csv
from datetime import datetime, timedelta
from pathlib import Path


def event_date(line):
    try:
        return datetime.strptime(line.split(b",", 1)[0].decode(), "%Y/%m/%d %H:%M").date()
    except ValueError:
        return None  # still delivered; Silver will quarantine it


def simulate(source, out_dir, late_date=None, late_bank=None):
    out = Path(out_dir)
    out.mkdir(parents=True, exist_ok=True)
    files, times = {}, {}
    with open(source, "rb") as src:
        header = src.readline()
        for line in src:
            day = event_date(line)
            fields = line.split(b",", 2)
            late = (day is not None and str(day) == late_date
                    and len(fields) > 1 and fields[1].decode() == late_bank)
            if day is None:
                name, when = "undated.csv", None
            else:
                name = f"{day}_{'late' if late else 'main'}.csv"
                when = datetime.combine(day + timedelta(days=1), datetime.min.time())
                when += timedelta(hours=9, minutes=15) if late else timedelta(hours=7)
            if name not in files:
                files[name] = open(out / name, "wb")
                files[name].write(header)
                times[name] = when
            files[name].write(line)
    for handle in files.values():
        handle.close()
    out.chmod(0o750)  # delivery files are raw data

    # Undated rows have no event day, so they travel with the first delivery.
    first = min((t for t in times.values() if t), default=datetime(1970, 1, 1))
    schedule = sorted((t or first, name) for name, t in times.items())
    with open(out / "schedule.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["delivery_time", "file"])
        writer.writerows((t.strftime("%Y-%m-%dT%H:%M:%SZ"), n) for t, n in schedule)


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("source")
    p.add_argument("out_dir")
    p.add_argument("--late-date", help="YYYY-MM-DD")
    p.add_argument("--late-bank", help="exactly as written in the file, e.g. 010")
    a = p.parse_args()
    if bool(a.late_date) != bool(a.late_bank):
        p.error("--late-date and --late-bank go together")
    simulate(a.source, a.out_dir, a.late_date, a.late_bank)
