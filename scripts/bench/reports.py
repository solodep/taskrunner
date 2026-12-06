"""Пути сохранения отчетов локальных замеров."""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def report_path(stem):
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, help="output json file (default: reports/runs)")
    output = parser.parse_args().output
    if output is None:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        output = ROOT / "reports" / "runs" / f"{stem}-{stamp}.json"
    output = output.resolve()
    if output.exists():
        parser.error(f"report already exists: {output}")
    output.parent.mkdir(parents=True, exist_ok=True)
    return output


def save_report(output, report):
    with output.open("x", encoding="utf-8") as target:
        json.dump(report, target, indent=2)
        target.write("\n")
    print(f"Report: {output}")
