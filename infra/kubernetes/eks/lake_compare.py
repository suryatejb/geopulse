"""Checks for the data lake (Stage 6). Used by lake-tests.ps1 and by the offline proof.

Every input is a file the PowerShell script wrote from data read inside the cluster:
Citus through psql in the coordinator pod, Redis through redis-cli in its pod, the lake
through streaming/lake_query.py in the lake-query pod. Nothing private is printed.

Commands:

  archive   (test a) Is every ping that Citus stored also in the lake, once?
            --citus: vehicle_id, sequence_number per line (every ping in Citus)
            --lake:  vehicle_id, sequence_number, Kafka partition, Kafka offset (every
                     archived message from the pings topic)
            Lost = in Citus, not in the lake. Extra = in the lake, not in Citus.
            Duplicate = the same Kafka message (partition, offset) stored twice: what
            exactly-once archiving must prevent. A ping that reached Kafka twice (two
            offsets; Citus keeps one row because (vehicle, sequence) is its key) is
            reported separately, as it is not an archiver error.

  cells     (test c) For every H3 cell and UTC minute: the live statistics (Redis), the
            batch (cell_minute_stats in the lake) and the same rule recomputed from
            Citus. Expected:
              batch (every ping)      == Citus recomputed, everywhere;
              batch (on-time pings)   == live, everywhere;
              so every difference between live and batch is explained by late pings.
            --citus: vehicle, sequence, latitude, longitude, speed, recorded_at (us)
            --redis: minute, cell, vehicle_count, speed_sum (lake-tests.ps1's Lua dump)
            --lake:  lake_query.py cell-minutes output
            --minutes: the UTC minutes (epoch seconds) to compare

  late-targets  Picks the busiest cells of one minute from a Redis dump, for the late
            pings of test c (prints cell, latitude, longitude per line).

  send-late Sends pings through the API (ALB) for new vehicles: late ones, recorded in
            an earlier minute, into busy cells, and one on time. Prints what was sent.
"""

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from app.geo import location_cell  # noqa: E402  (the API's, Spark's and the batch's cell function)

AVERAGE_TOLERANCE = 0.001  # km/h: Redis keeps a running sum, so allow rounding only


def minute_label(minute_start: int) -> str:
    return datetime.fromtimestamp(minute_start, timezone.utc).strftime("%H:%M")


def lines(path: str) -> list[list[str]]:
    return [line.split("\t") for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


# ------------------------------------------------------------------------- archive

def archive(args) -> int:
    citus = Counter((v, int(s)) for v, s, *_ in lines(args.citus))
    lake_rows = [(v, int(s), int(p), int(o)) for v, s, p, o in lines(args.lake)]
    offsets = Counter((p, o) for _, _, p, o in lake_rows)
    lake_pings = Counter((v, s) for v, s, _, _ in lake_rows)

    lost = sorted(set(citus) - set(lake_pings))
    extra = sorted(set(lake_pings) - set(citus))
    duplicate_messages = sum(n - 1 for n in offsets.values() if n > 1)
    sent_twice = sum(1 for key, n in lake_pings.items() if n > 1)

    print(f"{'Pings in Citus':<44} {sum(citus.values()):>8}")
    print(f"{'Messages in the lake (topic pings)':<44} {len(lake_rows):>8}")
    print(f"{'Lost (in Citus, not in the lake)':<44} {len(lost):>8}")
    print(f"{'Extra (in the lake, not in Citus)':<44} {len(extra):>8}")
    print(f"{'Duplicates (same Kafka message twice)':<44} {duplicate_messages:>8}")
    print(f"{'Pings Kafka received twice (not an error)':<44} {sent_twice:>8}")
    for label, keys in (("lost", lost), ("extra", extra)):
        for vehicle, sequence in keys[:5]:
            print(f"  {label}: {vehicle} #{sequence}")
    ok = not lost and not extra and duplicate_messages == 0
    print(f"RESULT: {'PASS' if ok else 'FAIL'} lost={len(lost)} extra={len(extra)} "
          f"duplicates={duplicate_messages} citus={sum(citus.values())} lake={len(lake_rows)}")
    return 0 if ok else 1


# --------------------------------------------------------------------------- cells

def citus_stats(path: str, minutes: set[int]) -> dict[tuple[str, int], tuple[int, float, int]]:
    """The live rule over every stored ping: (vehicles, average, pings) per cell and minute."""
    latest: dict[tuple[str, int, str], tuple[int, int, float]] = {}
    pings: Counter = Counter()
    for vehicle, sequence, latitude, longitude, speed, recorded_us in lines(path):
        recorded_us = int(recorded_us)
        minute = recorded_us // 60_000_000 * 60
        if minute not in minutes:
            continue
        key = (location_cell(float(latitude), float(longitude)), minute, vehicle)
        pings[key[:2]] += 1
        candidate = (recorded_us, int(sequence), float(speed))
        if key not in latest or candidate > latest[key]:
            latest[key] = candidate
    speeds: dict[tuple[str, int], list[float]] = defaultdict(list)
    for (cell, minute, _vehicle), (_t, _s, speed) in latest.items():
        speeds[(cell, minute)].append(speed)
    return {k: (len(v), sum(v) / len(v), pings[k]) for k, v in speeds.items()}


def redis_stats(path: str, minutes: set[int]) -> dict[tuple[str, int], tuple[int, float]]:
    out = {}
    for minute, cell, count, speed_sum in lines(path):
        if int(minute) in minutes and int(count) > 0:
            out[(cell, int(minute))] = (int(count), float(speed_sum) / int(count))
    return out


def lake_stats(path: str, minutes: set[int]):
    out = {}
    for row in lines(path):
        minute, cell, count, average, pings, late, borderline, on_count = row[:8]
        on_average = row[8] if len(row) > 8 else ""
        if int(minute) not in minutes:
            continue
        out[(cell, int(minute))] = {
            "count": int(count), "average": float(average), "pings": int(pings),
            "late": int(late), "borderline": int(borderline), "on_count": int(on_count),
            "on_average": float(on_average) if on_average else None,
        }
    return out


def same(a, b) -> bool:
    """(count, average) pairs; None means no statistics (no vehicles)."""
    if a is None or b is None:
        return a is None and b is None
    return a[0] == b[0] and abs(a[1] - b[1]) <= AVERAGE_TOLERANCE


def cells(args) -> int:
    minutes = sorted(int(m) for m in args.minutes.split(","))
    wanted = set(minutes)
    citus = citus_stats(args.citus, wanted)
    live = redis_stats(args.redis, wanted)
    lake = lake_stats(args.lake, wanted)
    keys = sorted(set(citus) | set(live) | set(lake), key=lambda k: (k[1], k[0]))

    batch_vs_citus = live_vs_on_time = differences = explained = borderline = 0
    late_total = 0
    rows = []
    for key in keys:
        c = citus.get(key)
        b = lake.get(key)
        batch = (b["count"], b["average"]) if b else None
        on_time = (b["on_count"], b["on_average"]) if b and b["on_count"] > 0 else None
        live_value = live.get(key)
        if not same(batch, c[:2] if c else None):
            batch_vs_citus += 1
        if not same(live_value, on_time):
            live_vs_on_time += 1
        late = b["late"] if b else 0
        late_total += late
        borderline += b["borderline"] if b else 0
        if not same(live_value, batch):
            differences += 1
            if late > 0 and same(live_value, on_time):
                explained += 1
            rows.append((key, c, live_value, batch, on_time, late))

    print(f"{'MINUTE':<7} {'CELLS':>6} {'PINGS':>7} {'BATCH=CITUS':>11} {'LIVE=BATCH':>10} {'LATE PINGS':>10}")
    for minute in minutes:
        in_minute = [k for k in keys if k[1] == minute]
        pings = sum(citus[k][2] for k in in_minute if k in citus)
        same_bc = sum(1 for k in in_minute if same((lake[k]["count"], lake[k]["average"]) if k in lake else None,
                                                    citus[k][:2] if k in citus else None))
        same_lb = sum(1 for k in in_minute if same(live.get(k), (lake[k]["count"], lake[k]["average"]) if k in lake else None))
        late = sum(lake[k]["late"] for k in in_minute if k in lake)
        print(f"{minute_label(minute):<7} {len(in_minute):>6} {pings:>7} {same_bc:>11} {same_lb:>10} {late:>10}")

    print()
    print("Cells where the live statistics and the batch differ:")
    if not rows:
        print("  none")
    else:
        print(f"  {'MINUTE':<7} {'H3 CELL':<16} {'CITUS':>12} {'LIVE':>12} {'BATCH':>12} {'BATCH ON-TIME':>13} {'LATE':>5}  WHY")
        fmt = lambda v: "-" if v is None else f"{v[0]} / {v[1]:.1f}"  # noqa: E731
        for (cell, minute), c, live_value, batch, on_time, late in rows[: args.sample]:
            why = (f"{late} late ping{'s' if late != 1 else ''}: the batch counts them, the live job dropped them"
                   if late and same(live_value, on_time) else "NOT EXPLAINED")
            print(f"  {minute_label(minute):<7} {cell:<16} {fmt(c[:2] if c else None):>12} {fmt(live_value):>12} "
                  f"{fmt(batch):>12} {fmt(on_time):>13} {late:>5}  {why}")
        if len(rows) > args.sample:
            print(f"  ... and {len(rows) - args.sample} more")
    print("  (vehicles / average km/h per cell and minute)")
    print()
    ok = batch_vs_citus == 0 and live_vs_on_time == 0 and borderline == 0 and explained == differences
    print(f"Batch vs Citus (every ping):        {batch_vs_citus} cell-minutes differ")
    print(f"Live vs batch (on-time pings only): {live_vs_on_time} cell-minutes differ")
    print(f"Live vs batch (every ping):         {differences} differ, {explained} explained by late pings")
    print(f"Pings too close to the watermark to classify: {borderline}")
    print(f"RESULT: {'PASS' if ok else 'FAIL'} cells={len(keys)} batch_vs_citus={batch_vs_citus} "
          f"live_vs_batch={differences} explained={explained} late_pings={late_total} borderline={borderline}")
    return 0 if ok else 1


# ---------------------------------------------------------------------- late pings

def late_targets(args) -> int:
    counts = [(int(count), cell) for minute, cell, count, _ in lines(args.redis) if int(minute) == args.minute]
    import h3

    for count, cell in sorted(counts, reverse=True)[: args.cells]:
        latitude, longitude = h3.cell_to_latlng(cell)
        print(f"{cell}\t{latitude:.6f}\t{longitude:.6f}\t{count}")
    return 0


def send_late(args) -> int:
    import httpx

    targets = lines(args.targets)
    now = datetime.now(timezone.utc)
    recorded = datetime.fromtimestamp(args.minute + 30, timezone.utc)
    sent = []
    with httpx.Client(timeout=10) as client:
        for index, (cell, latitude, longitude, _count) in enumerate(targets):
            for n in range(args.per_cell):
                body = {
                    "vehicle_id": f"{args.prefix}-late-{index}-{n}",
                    "sequence_number": 1,
                    "latitude": float(latitude),
                    "longitude": float(longitude),
                    "speed_kmh": 99.0,
                    "recorded_at": recorded.isoformat().replace("+00:00", "Z"),
                }
                status = client.post(f"http://{args.alb}/api/v1/pings", json=body).status_code
                sent.append(("late", cell, recorded, status))
        cell, latitude, longitude, _count = targets[0]
        body = {
            "vehicle_id": f"{args.prefix}-on-time",
            "sequence_number": 1,
            "latitude": float(latitude),
            "longitude": float(longitude),
            "speed_kmh": 11.0,
            "recorded_at": (now - timedelta(seconds=5)).isoformat().replace("+00:00", "Z"),
        }
        status = client.post(f"http://{args.alb}/api/v1/pings", json=body).status_code
        sent.append(("on time", cell, now - timedelta(seconds=5), status))
    for kind, cell, when, status in sent:
        age = (now - when).total_seconds()
        print(f"Sent {kind:<8} ping into {cell}, recorded {when:%H:%M:%S} ({age:.0f} s before sending): HTTP {status}")
    return 0 if all(s[3] == 202 for s in sent) else 1


def main() -> int:
    parser = argparse.ArgumentParser(description="Data lake checks (Stage 6).")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("archive")
    p.add_argument("--citus", required=True)
    p.add_argument("--lake", required=True)
    p = sub.add_parser("cells")
    p.add_argument("--citus", required=True)
    p.add_argument("--redis", required=True)
    p.add_argument("--lake", required=True)
    p.add_argument("--minutes", required=True)
    p.add_argument("--sample", type=int, default=12)
    p = sub.add_parser("late-targets")
    p.add_argument("--redis", required=True)
    p.add_argument("--minute", type=int, required=True)
    p.add_argument("--cells", type=int, default=3)
    p = sub.add_parser("send-late")
    p.add_argument("--alb", required=True)
    p.add_argument("--targets", required=True)
    p.add_argument("--minute", type=int, required=True)
    p.add_argument("--per-cell", type=int, default=2)
    p.add_argument("--prefix", required=True)
    args = parser.parse_args()
    return {"archive": archive, "cells": cells, "late-targets": late_targets, "send-late": send_late}[
        args.command
    ](args)


if __name__ == "__main__":
    sys.exit(main())
