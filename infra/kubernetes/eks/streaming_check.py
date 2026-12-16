"""Checks the Spark live statistics against Citus. Used by streaming-tests.ps1.

Spark and the Kafka writer read the same Kafka topic: Spark turns the pings into live
statistics in Redis, the writer stores every ping in Citus. So the statistics can be
recomputed from Citus with Spark's own rule and compared:

    for each H3 cell (resolution 8) and UTC minute, take each vehicle's latest ping
    in that cell and minute (latest by recorded_at, then sequence number, then speed);
    vehicles = how many vehicles; average speed = mean of those latest speeds.

Spark's side is read through the ALB, from /api/v1/stats/area, the endpoint the
dashboard uses (one request per cell, at the cell's centre).

Commands:
  compare     Recompute from Citus rows (a file written by the PowerShell script) and
              compare with the API for the given minutes. Counts HTTP statuses (502s).
  send-late   Send two pings for one test vehicle through the ALB: one 20 seconds old
              (inside the 1-minute watermark) and one 3 minutes old (behind it).
  check-late  Show what Citus and the API hold for those two pings.

Only the project virtual environment is needed (h3, httpx). Nothing private is printed:
no ALB address, no keys.
"""

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import h3
import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[3]))
from app.geo import location_cell  # noqa: E402  (the API's and Spark's own cell function)

AVERAGE_TOLERANCE = 0.001  # km/h; Redis keeps a running sum, so allow rounding only

# Outside the simulator's area (latitude 40.700-40.800, longitude -74.020 to -73.900),
# so no simulated vehicle shares the late-data test's cell.
LATE_LATITUDE = 40.6500
LATE_LONGITUDE = -73.9500


def minute_label(minute_start: int) -> str:
    return datetime.fromtimestamp(minute_start, timezone.utc).strftime("%H:%M")


def read_rows(path: Path) -> list[tuple[str, int, float, float, float, int]]:
    """Citus rows: vehicle_id, sequence_number, latitude, longitude, speed_kmh, recorded_at (us)."""
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        vehicle, sequence, latitude, longitude, speed, recorded_us = line.split("\t")
        rows.append((vehicle, int(sequence), float(latitude), float(longitude), float(speed), int(recorded_us)))
    return rows


def expected_stats(rows, minutes: set[int]) -> dict[tuple[str, int], tuple[int, float]]:
    latest: dict[tuple[str, int, str], tuple[int, int, float]] = {}
    for vehicle, sequence, latitude, longitude, speed, recorded_us in rows:
        minute = recorded_us // 60_000_000 * 60
        if minute not in minutes:
            continue
        key = (location_cell(latitude, longitude), minute, vehicle)
        candidate = (recorded_us, sequence, speed)
        if key not in latest or candidate > latest[key]:
            latest[key] = candidate
    speeds: dict[tuple[str, int], list[float]] = defaultdict(list)
    for (cell, minute, _vehicle), (_t, _s, speed) in latest.items():
        speeds[(cell, minute)].append(speed)
    return {key: (len(values), sum(values) / len(values)) for key, values in speeds.items()}


def api_stats(client: httpx.Client, alb: str, cell: str, minute: int, statuses: Counter):
    """(vehicles, average) from the API, or None if it has no statistics (404)."""
    latitude, longitude = h3.cell_to_latlng(cell)
    try:
        response = client.get(
            f"http://{alb}/api/v1/stats/area",
            params={"latitude": latitude, "longitude": longitude, "minute_start": minute},
        )
    except httpx.HTTPError as error:
        statuses[type(error).__name__] += 1
        return "error"
    statuses[response.status_code] += 1
    if response.status_code == 404:
        return None
    if response.status_code != 200:
        return "error"
    body = response.json()
    if body["h3_cell"] != cell:
        raise RuntimeError(f"The API mapped the centre of {cell} to {body['h3_cell']}")
    return body["vehicle_count"], body["average_speed_kmh"]


def compare(args) -> int:
    minutes = sorted(int(m) for m in args.minutes.split(","))
    rows = read_rows(Path(args.rows))
    expected = expected_stats(rows, set(minutes))
    redis_keys = {}
    if args.redis_keys:
        for line in Path(args.redis_keys).read_text(encoding="utf-8").splitlines():
            if line.strip():
                minute, count = line.split("\t")
                redis_keys[int(minute)] = int(count)

    statuses: Counter = Counter()
    results = []
    with httpx.Client(timeout=10) as client:
        for (cell, minute), (count, average) in sorted(expected.items(), key=lambda i: (i[0][1], i[0][0])):
            results.append((cell, minute, count, average, api_stats(client, args.alb, cell, minute, statuses)))

    differences = 0
    print(f"{'MINUTE':<7} {'PINGS':>6} {'CELLS':>6} {'REDIS KEYS':>10} {'SAME COUNT':>10} "
          f"{'SAME AVG':>8} {'MISSING':>7} {'MAX AVG DIFF':>12}")
    for minute in minutes:
        in_minute = [r for r in results if r[1] == minute]
        pings = sum(1 for r in rows if r[5] // 60_000_000 * 60 == minute)
        same_count = sum(1 for r in in_minute if isinstance(r[4], tuple) and r[4][0] == r[2])
        same_average = sum(1 for r in in_minute
                           if isinstance(r[4], tuple) and abs(r[4][1] - r[3]) <= AVERAGE_TOLERANCE)
        missing = sum(1 for r in in_minute if not isinstance(r[4], tuple))
        diffs = [abs(r[4][1] - r[3]) for r in in_minute if isinstance(r[4], tuple)]
        keys = redis_keys.get(minute)
        key_text = "-" if keys is None else str(keys)
        # A cell differs if Spark has no statistics for it, or a different vehicle count
        # or average. Redis keys beyond the cells Citus has would be cells Spark counted
        # that Citus never stored.
        bad = sum(1 for r in in_minute
                  if not isinstance(r[4], tuple) or r[4][0] != r[2] or abs(r[4][1] - r[3]) > AVERAGE_TOLERANCE)
        if keys is not None and keys != len(in_minute):
            bad += abs(keys - len(in_minute))
        differences += bad
        print(f"{minute_label(minute):<7} {pings:>6} {len(in_minute):>6} {key_text:>10} {same_count:>10} "
              f"{same_average:>8} {missing:>7} {max(diffs, default=0):>12.6f}")

    print()
    print("Busiest cells (Citus recomputed vs Spark via the API):")
    print(f"{'MINUTE':<7} {'H3 CELL':<16} {'VEHICLES C/S':>12} {'AVG KM/H C/S':>17}")
    busiest = sorted(results, key=lambda r: (-r[2], r[1], r[0]))[: args.sample]
    for cell, minute, count, average, got in sorted(busiest, key=lambda r: (r[1], r[0])):
        spark = got if isinstance(got, tuple) else ("-", float("nan"))
        print(f"{minute_label(minute):<7} {cell:<16} {count:>5} / {spark[0]!s:<5} {average:>7.2f} / {spark[1]:<7.2f}")

    print()
    status_text = ", ".join(f"{code}: {n}" for code, n in sorted(statuses.items(), key=lambda i: str(i[0])))
    print(f"API requests: {sum(statuses.values())} ({status_text})")
    print(f"RESULT: {'PASS' if differences == 0 else 'FAIL'} differences={differences} "
          f"http_502={statuses.get(502, 0)} cells={len(results)}")
    return 0 if differences == 0 else 1


def send_late(args) -> int:
    now = datetime.now(timezone.utc)
    pings = [
        ("on time (20 s old)", now - timedelta(seconds=20), 1, 42.0),
        ("late (3 min old)", now - timedelta(minutes=3), 2, 77.0),
    ]
    out = []
    with httpx.Client(timeout=10) as client:
        for label, recorded_at, sequence, speed in pings:
            body = {
                "vehicle_id": args.vehicle,
                "sequence_number": sequence,
                "latitude": LATE_LATITUDE,
                "longitude": LATE_LONGITUDE,
                "speed_kmh": speed,
                "recorded_at": recorded_at.isoformat().replace("+00:00", "Z"),
            }
            response = client.post(f"http://{args.alb}/api/v1/pings", json=body)
            minute = int(recorded_at.timestamp()) // 60 * 60
            out.append({"label": label, "sent_at": now.strftime("%H:%M:%S"),
                        "recorded_at": recorded_at.strftime("%H:%M:%S"), "minute": minute,
                        "cell": location_cell(LATE_LATITUDE, LATE_LONGITUDE), "speed": speed,
                        "sequence": sequence, "status": response.status_code})
    Path(args.out).write_text(json.dumps(out), encoding="utf-8")
    for p in out:
        print(f"Sent {p['label']:<20} recorded_at {p['recorded_at']} (minute {minute_label(p['minute'])}) "
              f"speed {p['speed']:.0f} at {p['sent_at']}: HTTP {p['status']}")
    return 0 if all(p["status"] == 202 for p in out) else 1


def check_late(args) -> int:
    pings = json.loads(Path(args.pings).read_text(encoding="utf-8"))
    rows = read_rows(Path(args.rows))
    statuses: Counter = Counter()
    ok = True
    print(f"{'PING':<20} {'MINUTE':<7} {'IN CITUS':<8} {'SPARK (API)':<24} EXPECTED")
    with httpx.Client(timeout=10) as client:
        for p in pings:
            in_citus = any(r[1] == p["sequence"] for r in rows)
            got = api_stats(client, args.alb, p["cell"], p["minute"], statuses)
            late = p["sequence"] == 2
            if got is None:
                spark = "no statistics (404)"
            elif isinstance(got, tuple):
                spark = f"{got[0]} vehicle, {got[1]:.1f} km/h"
            else:
                spark = "error"
            expected = "dropped by Spark" if late else "counted by Spark"
            passed = in_citus and ((got is None) if late else (got == (1, p["speed"])))
            ok = ok and passed
            print(f"{p['label']:<20} {minute_label(p['minute']):<7} {'yes' if in_citus else 'NO':<8} "
                  f"{spark:<24} {expected}{'' if passed else '  <- DIFFERENT'}")
    print(f"RESULT: {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)
    c = sub.add_parser("compare")
    c.add_argument("--rows", required=True)
    c.add_argument("--alb", required=True)
    c.add_argument("--minutes", required=True, help="Comma-separated UTC minute starts (epoch seconds)")
    c.add_argument("--redis-keys", help="File with 'minute<TAB>number of Redis keys' lines")
    c.add_argument("--sample", type=int, default=6)
    s = sub.add_parser("send-late")
    s.add_argument("--alb", required=True)
    s.add_argument("--vehicle", required=True)
    s.add_argument("--out", required=True)
    k = sub.add_parser("check-late")
    k.add_argument("--alb", required=True)
    k.add_argument("--pings", required=True)
    k.add_argument("--rows", required=True)
    args = parser.parse_args()
    return {"compare": compare, "send-late": send_late, "check-late": check_late}[args.command](args)


if __name__ == "__main__":
    sys.exit(main())
