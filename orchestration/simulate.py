"""The simulated archiver: puts generated days into the lake, as the streaming archive would.

Not part of the DAG. In production, streaming/lake_archive.py appends every Kafka message
to raw_pings continuously; here each day is generated (analytics/generate_sample.py,
multi-day mode) and appended in one go, so runs and scenarios are repeatable.

  python -m orchestration.simulate day 2026-01-02 [--hold-back vehicle-00007] [--break unknown-vehicle]
  python -m orchestration.simulate late 2026-01-02      # the held-back part arrives
  python -m orchestration.simulate register vehicle-99999 --depot north --vehicle-type van \
      --changed-at 2025-12-01T00:00:00+00:00            # the fix for an unknown vehicle

Each part is appended once: landing it again does nothing.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path

from orchestration import lake, settings

REPO = Path(__file__).resolve().parent.parent


def generate(day: date, hold_back: str | None, broken: str | None) -> None:
    folder = settings.landing() / day.isoformat()
    if folder.exists():
        shutil.rmtree(folder)
    command = [sys.executable, str(REPO / "analytics" / "generate_sample.py"), "--day", day.isoformat(),
               "--out", str(folder)]
    if hold_back:
        command += ["--hold-back", hold_back]
    if broken:
        command += ["--break", broken]
    subprocess.run(command, check=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("day", help="generate a day and append its main part")
    p.add_argument("day", type=date.fromisoformat)
    p.add_argument("--hold-back", metavar="VEHICLE")
    p.add_argument("--break", dest="broken", choices=["unknown-vehicle"])
    p = sub.add_parser("late", help="append a day's held-back part")
    p.add_argument("day", type=date.fromisoformat)
    p = sub.add_parser("register", help="add a vehicle to the registry")
    p.add_argument("vehicle")
    p.add_argument("--depot", required=True)
    p.add_argument("--vehicle-type", required=True)
    p.add_argument("--changed-at", type=datetime.fromisoformat, required=True)
    args = parser.parse_args(argv)

    if args.command == "day":
        generate(args.day, args.hold_back, args.broken)
    spark = lake.spark_session()
    try:
        if args.command == "register":
            changed_at = args.changed_at.astimezone(UTC)  # aware: see lake._now
            result = lake.register(spark, args.vehicle, args.depot, args.vehicle_type, changed_at)
        else:
            result = lake.land(spark, args.day, "main" if args.command == "day" else "held_back")
    finally:
        spark.stop()
    print(json.dumps(result, default=str), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
