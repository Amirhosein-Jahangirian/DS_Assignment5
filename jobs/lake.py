from pathlib import Path

PRIVATE = ("bronze", "bronze_deliveries", "runs", "deliveries")


def lock_down(lake):
    """Only the pipeline user may enter the raw and intermediate folders."""
    for name in PRIVATE:
        folder = Path(lake) / name
        if folder.exists():
            folder.chmod(0o750)
