"""Turn the saved scenario output (infra/airflow/local/scenarios.sh) into tables for the docs.

Prints the values the scenarios recorded, without changing them: Airflow's records are
copied as they are, and the checksum lines become per-day tables. "same" means the two
values are equal as recorded.

  python -m orchestration.report DIR daily       # scenario 1 (three daily runs, late upload)
  python -m orchestration.report DIR transient   # scenario 2
  python -m orchestration.report DIR bad-day     # scenario 3
  python -m orchestration.report DIR no-data     # scenario 5
  python -m orchestration.report DIR deadline    # scenario 6
  python -m orchestration.report DIR backfill    # scenario 7
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

FILES = {"daily": "1-daily-runs.txt", "transient": "2-transient-failure.txt", "bad-day": "3-bad-day.txt",
         "no-data": "5-no-data.txt", "deadline": "6-deadline.txt", "backfill": "7-backfill.txt"}


def sections(text: str) -> list[tuple[str, list[str]]]:
    """The file split at its "# ..." comment lines: [(heading, lines)]."""
    result: list[tuple[str, list[str]]] = [("", [])]
    for line in text.splitlines():
        if line.startswith("# "):
            result.append((line[2:], []))
        else:
            result[-1][1].append(line)
    return result


def checksums(lines: list[str]) -> dict:
    """The lake and analytics checksum lines of a section, as {"lake": {...}, "analytics": {...}}."""
    found = {}
    for line in lines:
        kind, sep, rest = line.partition(": ")
        if sep and kind in ("lake", "analytics") and rest.startswith("{"):
            found[kind] = json.loads(rest)
    return found


def records(lines: list[str]) -> list[str]:
    """Airflow's records in a section (from records.py), as they were printed."""
    out, inside = [], False
    for line in lines:
        if line.startswith("run "):
            inside = True
        if inside:
            out.append(line)
            if not line.strip():
                inside = False
    return out


def notices(lines: list[str]) -> list[str]:
    out = []
    for line in lines:
        if line.startswith('{"at"'):
            n = json.loads(line)
            where = f"{n.get('task_id') or ''}{'[' + str(n['map_index']) + ']' if n.get('map_index', -1) >= 0 else ''}"
            detail = n.get("error") or (f"deadline {n.get('deadline_time')}, run {n.get('state')}"
                                        if n["alert"] == "deadline_missed" else "")
            try_text = f" try {n['try_number']}" if n.get("try_number") is not None else ""
            out.append(f"  {n['at']}  {n['alert']:<15} {where}{try_text}  {detail}")
    return out


def day_rows(sums: dict) -> dict[str, dict[str, int]]:
    """Rows per day: lake pings_clean, published fact_pings, fact_trips, rejected rows."""
    days: dict[str, dict[str, int]] = {}
    for day, (rows, _) in sums["lake"]["pings_clean"].items():
        days.setdefault(day, {})["lake pings_clean"] = rows
    for table in ("fact_pings", "fact_trips", "stg_pings_rejected"):
        for day, (rows, _) in sums["analytics"][table].items():
            days.setdefault(day, {})[table] = rows
    return days


def rows_table(title: str, sums: dict) -> list[str]:
    columns = ["lake pings_clean", "fact_pings", "fact_trips", "stg_pings_rejected"]
    lines = [title, f"  {'day':<12}" + "".join(f"{c:>20}" for c in columns)]
    for day, row in sorted(day_rows(sums).items()):
        lines.append(f"  {day:<12}" + "".join(f"{row.get(c, '-'):>20}" for c in columns))
    dup = sums["analytics"]["duplicates"]
    lines.append(f"  duplicates: lake pings {sums['lake']['duplicate_pings']}, "
                 f"fact_pings keys {dup['ping_key']}, fact_trips ids {dup['trip_id']}")
    return lines


def compare(label_a: str, a: dict, label_b: str, b: dict) -> list[str]:
    """Per table and day: equal or not (rows and checksum), as recorded."""
    lines = [f"{label_a} -> {label_b}"]
    pairs = [("lake", "pings_clean")] + [("analytics", t) for t in a["analytics"] if t not in ("duplicates",)]
    for kind, table in pairs:
        left, right = a[kind][table], b[kind][table]
        if isinstance(left, dict):
            for day in sorted(set(left) | set(right)):
                same = "same" if left.get(day) == right.get(day) else "DIFFERENT"
                rows = left.get(day, ["-"])[0], right.get(day, ["-"])[0]
                lines.append(f"  {table:<22} {day}  rows {rows[0]!s:>7} -> {rows[1]!s:<7}  rows and checksum: {same}")
        else:
            same = "same" if left == right else "DIFFERENT"
            lines.append(f"  {table:<22} {'(all)':<10}  rows {left[0]!s:>7} -> {right[0]!s:<7}  rows and checksum: {same}")
    if "main_snapshot" in a["lake"] and "main_snapshot" in b["lake"]:
        same = "same" if a["lake"]["main_snapshot"] == b["lake"]["main_snapshot"] else "moved"
        lines.append(f"  pings_clean main snapshot: {same}")
    return lines


def by_heading(parts: list[tuple[str, list[str]]], start: str) -> list[str]:
    for heading, lines in parts:
        if heading.startswith(start):
            return lines
    raise SystemExit(f"no section starting with {start!r}")


def report(folder: Path, name: str) -> list[str]:
    text = (folder / FILES[name]).read_text(encoding="utf-8")
    parts = sections(text)
    out: list[str] = []
    if name == "daily":
        before = checksums(by_heading(parts, "published before"))
        after = checksums(by_heading(parts, "published after"))
        out += [line for _, lines in parts for line in records(lines)]
        held = next(json.loads(line)["rows"] for _, lines in parts for line in lines
                    if line.startswith("{") and '"held_back"' in line)
        out += [f"late upload: {held} messages of 2026-01-02 landed with day 3", ""]
        out += rows_table("published after the day 2 run (before the late upload):", before) + [""]
        out += rows_table("published after the day 3 run:", after)
    elif name in ("transient", "no-data"):
        out += [line for _, lines in parts for line in records(lines)]
        found = notices([line for _, lines in parts for line in lines])
        if found:
            out += ["notices (alerts.log):"] + found
    elif name == "bad-day":
        out += ["the run:"] + records(by_heading(parts, "before"))
        out += ["notices (alerts.log):"] + notices(by_heading(parts, "notices")) + [""]
        out += compare("before the bad day", checksums(by_heading(parts, "before")),
                       "after the blocked run", checksums(by_heading(parts, "after the blocked"))) + [""]
        out += ["after registering vehicle-99999 and clearing the run (earlier tries first):"]
        out += records(by_heading(parts, "the fix"))
        out += rows_table("published after the rerun:", checksums(by_heading(parts, "after the rerun")))
    elif name == "deadline":
        out += [line for _, lines in parts for line in records(lines)]
        out += ["notices (alerts.log):"] + notices([line for _, lines in parts for line in lines])
    elif name == "backfill":
        for heading, lines in parts:
            if heading.startswith("backfill"):
                out += [heading] + [line for line in lines if line.startswith("  ")]
        out.append("")
        sums = {h: checksums(lines) for h, lines in parts if h in ("before",) or h.startswith("backfill")}
        labels = list(sums)
        out += compare("before", sums[labels[0]], "after backfill 1", sums[labels[1]]) + [""]
        out += compare("after backfill 1", sums[labels[1]], "after backfill 2", sums[labels[2]])
        verdict = [line for _, lines in parts for line in lines if line.startswith(("IDENTICAL", "DIFFERENT"))]
        out += [""] + verdict
    return out


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("folder", type=Path)
    parser.add_argument("scenario", choices=sorted(FILES))
    args = parser.parse_args(argv)
    print("\n".join(report(args.folder, args.scenario)).rstrip())
    return 0


if __name__ == "__main__":
    sys.exit(main())
