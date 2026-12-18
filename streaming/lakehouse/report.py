"""Print a lakehouse run's results as plain-text tables.

`main.py` prints every result as one JSON line (a "record") between Spark's own log
lines. This script reads a saved log, keeps only those records and prints one section
as a table, without changing any value (bytes are shown in MB or GB, times as logged).

    python -m streaming.lakehouse.report all.log steps
    python -m streaming.lakehouse.report all.log queries --engine athena
    python -m streaming.lakehouse.report all.log features
    python -m streaming.lakehouse.report all.log wap

It needs only the standard library, so it runs anywhere the log is.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable
import json
from pathlib import Path

QUERY_ORDER = ["vehicle_window", "cell_hour", "vehicle_trips", "cell_day", "daily_totals"]


def read_records(lines: Iterable[str]) -> list[dict]:
    """Return the result records: JSON lines with a "kind" key, in log order."""
    records = []
    for line in lines:
        line = line.strip()
        if not line.startswith('{"kind"'):
            continue
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return records


def _mb(value: float) -> str:
    return f"{value / 1_000_000:.1f}"


def _gb(value: float) -> str:
    return f"{value / 1_000_000_000:.2f}"


def _table(header: list[str], rows: list[list[str]]) -> list[str]:
    widths = [max(len(str(cell)) for cell in column) for column in zip(header, *rows, strict=True)]

    def line(cells: list[str]) -> str:
        return "  ".join(str(cell).ljust(width) for cell, width in zip(cells, widths, strict=True)).rstrip()

    return [line(header), "  ".join("-" * width for width in widths), *(line(row) for row in rows)]


def steps_report(records: list[dict]) -> list[str]:
    rows = []
    for record in records:
        if record["kind"] != "step":
            continue
        table = record["table"]
        rows.append(
            [
                record["step"],
                record["change"],
                f"{record['seconds']}",
                f"{table['files']:,}",
                _gb(table["bytes"]),
                f"{table['rows']:,}",
            ]
        )
    return _table(["step", "change", "seconds", "files", "GB", "rows"], rows)


def _amount(query: dict, engine: str) -> str:
    if engine == "spark":
        total = query["files_read"] + query["files_skipped"]
        return f"{query['files_read']:,}/{total:,}"
    return _mb(query["bytes_scanned"])


def queries_report(records: list[dict], engine: str) -> list[str]:
    """Two tables with one row per step and one column per query.

    The first shows what each query read (Spark: files read/all files; Athena: MB
    scanned), the second its time (Spark: the median of the runs). The last line says
    whether every answer matched the baseline.
    """
    selected = [r for r in records if r["kind"] == "queries" and r["engine"] == engine]
    names = []
    for record in selected:
        names += [q for q in record["queries"] if q not in names]
    names = [q for q in QUERY_ORDER if q in names] + [q for q in names if q not in QUERY_ORDER]
    amounts, times = [], []
    mismatches = []
    runs = set()
    for record in selected:
        amount_row, time_row = [record["step"]], [record["step"]]
        for name in names:
            query = record["queries"].get(name)
            if query is None:
                amount_row.append("-")
                time_row.append("-")
                continue
            amount_row.append(_amount(query, engine))
            time_row.append(f"{query['seconds']}")
            runs.add(len(query["all_seconds"]))
            if not query.get("same_answer_as_baseline", True):
                mismatches.append(f"{record['step']}/{name}")
        amounts.append(amount_row)
        times.append(time_row)
    if engine == "spark":
        titles = ["files read / all files", "seconds (median of the runs)"]
    else:
        titles = ["MB scanned", "seconds"]
    lines = [titles[0] + ":", *_table(["step", *names], amounts), ""]
    lines += [titles[1] + ":", *_table(["step", *names], times), ""]
    lines.append(f"runs per query: {', '.join(str(n) for n in sorted(runs))}")
    lines.append("same answer as the baseline: " + ("yes, every query" if not mismatches else "NO: " + ", ".join(mismatches)))
    return lines


def features_report(records: list[dict]) -> list[str]:
    lines = []
    for record in records:
        if record["kind"] != "features":
            continue
        for proof in record["proofs"]:
            lines.append(f"{proof['proof']}: {'passed' if proof['passed'] else 'FAILED'}")
            lines += [f"  [{'ok' if check['ok'] else 'FAIL'}] {check['check']}" for check in proof["checks"]]
    return lines


def _publish_lines(title: str, publish: dict) -> list[str]:
    bug = publish["bug"] or "none"
    lines = [f"{title}: day {publish['day']}, branch {publish['branch']}, injected bug: {bug}"]
    lines += [f"  [{'ok' if c['ok'] else 'FAIL'}] {c['check']}: {c['value']}" for c in publish["checks"]]
    lines.append(f"  published: {'yes' if publish['published'] else 'no'}")
    lines.append(f"  main rows before / after: {publish['main_rows_before']:,} / {publish['main_rows_after']:,}")
    lines.append(f"  main unchanged: {'yes' if publish['main_unchanged'] else 'no'}")
    return lines


def wap_report(records: list[dict]) -> list[str]:
    lines = []
    for record in records:
        if record["kind"] != "wap":
            continue
        lines += _publish_lines("good publish", record["good_publish"])
        lines.append("")
        lines += _publish_lines("blocked publish", record["blocked_publish"])
        lines.append("")
        lines.append("backfill, run twice over the same days:")
        for day, (rows, checksum) in record["checksums_first"].items():
            second_rows, second_checksum = record["checksums_second"][day]
            same = "yes" if (rows, checksum) == (second_rows, second_checksum) else "NO"
            lines.append(f"  {day}: {rows:,} rows, then {second_rows:,} rows; same checksum: {same}")
        lines.append(f"  identical: {'yes' if record['backfill_identical'] else 'no'}")
        lines.append(f"  day outside the range untouched: {'yes' if record['day_outside_range_untouched'] else 'no'}")
    return lines


def report(records: list[dict], section: str, engine: str = "spark") -> list[str]:
    if section == "steps":
        return steps_report(records)
    if section == "queries":
        return queries_report(records, engine)
    if section == "features":
        return features_report(records)
    if section == "wap":
        return wap_report(records)
    raise ValueError(f"unknown section: {section}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("log", type=Path, help="a saved run log (all.log)")
    parser.add_argument("section", choices=["steps", "queries", "features", "wap"])
    parser.add_argument("--engine", choices=["spark", "athena"], default="spark", help="for the queries section")
    args = parser.parse_args()
    records = read_records(args.log.read_text(encoding="utf-8").splitlines())
    print("\n".join(report(records, args.section, args.engine)))


if __name__ == "__main__":
    main()
