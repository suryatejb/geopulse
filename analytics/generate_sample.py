"""Generate a deterministic sample of archived pings for the dbt project.

The output has the same columns as the lake's raw_pings table (streaming/lake_archive.py)
and is built the way the real pipeline builds it: each payload is the API's Kafka
message (PingCreate as JSON plus the h3_cell the API adds), keyed by vehicle ID.

Planted on purpose, and counted in data/manifest.json so tests can check them:
  - late pings (more than 90 s between recording and reaching Kafka) and borderline
    ones (45 to 90 s), the batch job's thresholds;
  - duplicate deliveries: the same (vehicle, sequence) sent again, as an API retry would;
  - invalid rows of five kinds, as the archiver would keep them;
  - one vehicle whose depot and type change halfway through the day (history test).

The seed is fixed, so the content is the same on every run. Only the time origin moves:
by default the driving day starts 17 hours before now, so the newest pings are a few
hours old and source freshness passes; pass --anchor with a fixed time to get
identical timestamps too (an old one makes the data stale). The origin is a whole
minute, so every per-minute statistic is the same whatever the anchor.

  python analytics/generate_sample.py                      # data/ for dbt
  python analytics/generate_sample.py --break unknown-vehicle
  python analytics/generate_sample.py --anchor 2026-01-01T00:00:00Z   # stale data

Multi-day mode, for the daily pipeline (upgrade 3; without --day the output above is
unchanged): --day gives one UTC day of a continuing fleet. Each day drives differently,
sequence numbers and Kafka offsets keep rising from day to day, and a different vehicle
changes its details each day, halfway between its first and last ping, with the
registry keeping every earlier change.
--hold-back writes one vehicle's valid messages to held_back/, reaching Kafka at 02:00
the next day, with its own manifest. The two manifests add up to the whole day.

  python analytics/generate_sample.py --day 2026-01-02 --out DIR
  python analytics/generate_sample.py --day 2026-01-02 --hold-back vehicle-00007 --out DIR
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import sys
import zlib
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from app.geo import location_cell  # noqa: E402  (the API's and the batch job's cell function)
from app.models import PingCreate  # noqa: E402

SEED = 20261217
VEHICLES = 250
PARTITIONS = 6  # the pings topic
TOPIC = "pings"
# The simulator's area (simulator/vehicle_simulator.py).
LAT_MIN, LAT_MAX = 40.700, 40.800
LON_MIN, LON_MAX = -74.020, -73.900
DAY_HOURS = 16  # vehicles drive between 0 h and 16 h after the day's start
CHANGED_VEHICLE = "vehicle-00042"
UNKNOWN_VEHICLE = "vehicle-99999"
LATE_SHARE, BORDERLINE_SHARE, DUPLICATE_SHARE = 0.003, 0.001, 0.002
INVALID = {  # reason: rows planted
    "unparseable_payload": 30,
    "missing_vehicle_id": 12,
    "missing_sequence_number": 8,
    "latitude_out_of_range": 12,
    "speed_out_of_range": 8,
}
DEPOTS = ["north", "south", "east", "west"]
# Multi-day mode (--day): day 0 is EPOCH. Each day changes a different vehicle, so there
# are at most VEHICLES - 1 days before a vehicle would change twice.
EPOCH = date(2026, 1, 1)
MAX_DAYS = VEHICLES - 1
DAY_START_HOUR = 5  # the driving day runs 05:00 to 21:00 UTC
SEQUENCE_STRIDE = 100_000  # per vehicle and day; a day has about 6,000 pings per vehicle at most
OFFSET_STRIDE = 10_000_000  # per Kafka partition and day; a day has about 40,000 per partition
HELD_BACK_OFFSET = OFFSET_STRIDE // 2  # held-back uploads sit between two days' offsets
UPLOAD_HOUR = 2  # held-back pings reach Kafka at 02:00 UTC the next day
TYPES = ["van", "car", "truck"]


def iso(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def day_rng(day_index: int, vehicle_id: str) -> random.Random:
    """Multi-day mode: each vehicle drives each day from its own random stream, so one
    vehicle's day can be replayed without generating the others."""
    return random.Random(f"{SEED}-{day_index}-{vehicle_id}")


def day_change_at(day_index: int) -> datetime:
    """Multi-day mode: when that day's changed vehicle changes depot and type, halfway
    between its first and last ping, so it has pings under both versions."""
    vehicle = changed_vehicle(day_index)
    day_start = datetime.combine(EPOCH + timedelta(days=day_index), time(DAY_START_HOUR), UTC)
    times = [p["recorded_at"] for p in drive(day_rng(day_index, vehicle), vehicle, day_start)[0]]
    return (min(times) + (max(times) - min(times)) / 2).replace(microsecond=0)


def parse_anchor(value: str) -> datetime:
    if value == "now":
        anchor = datetime.now(UTC)
    else:
        anchor = datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)
    return anchor.replace(second=0, microsecond=0)


def drive(rng: random.Random, vehicle_id: str, day_start: datetime) -> tuple[list[dict], int]:
    """One vehicle's day: 3 to 5 trips, a ping every 8 to 12 s, parked 10 to 120 min.

    Returns the pings and the number of trips driven.
    """
    pings = []
    trips = 0
    t = day_start + timedelta(seconds=rng.uniform(0, 2 * 3600))
    day_end = day_start + timedelta(hours=DAY_HOURS)
    lat, lon = rng.uniform(LAT_MIN, LAT_MAX), rng.uniform(LON_MIN, LON_MAX)
    sequence = 0
    for _ in range(rng.randint(3, 5)):
        if t >= day_end:
            break
        trips += 1
        trip_end = min(t + timedelta(seconds=rng.uniform(15 * 60, 60 * 60)), day_end)
        heading = rng.uniform(0, 2 * math.pi)
        speed = rng.uniform(15, 50)
        while t < trip_end:
            sequence += 1
            pings.append({
                "vehicle_id": vehicle_id,
                "sequence_number": sequence,
                "latitude": round(lat, 6),
                "longitude": round(lon, 6),
                "speed_kmh": round(speed, 1),
                "recorded_at": t.replace(microsecond=t.microsecond // 1000 * 1000),
            })
            step = rng.uniform(8, 12)
            km = speed * step / 3600
            lat += km * math.cos(heading) / 111.0
            lon += km * math.sin(heading) / (111.0 * math.cos(math.radians(lat)))
            if not LAT_MIN <= lat <= LAT_MAX:
                lat = min(max(lat, LAT_MIN), LAT_MAX)
                heading = math.pi - heading
            if not LON_MIN <= lon <= LON_MAX:
                lon = min(max(lon, LON_MIN), LON_MAX)
                heading = -heading
            heading += rng.gauss(0, 0.25)
            speed = min(max(speed + rng.gauss(0, 4), 0.0), 80.0)
            t += timedelta(seconds=step)
        t += timedelta(seconds=rng.uniform(10 * 60, 120 * 60))
    return pings, trips


def wire_payload(ping: dict) -> bytes:
    """The API's Kafka message for this ping (app/main.py)."""
    message = PingCreate(**ping).model_dump(mode="json")
    message["h3_cell"] = location_cell(ping["latitude"], ping["longitude"])
    return json.dumps(message, separators=(",", ":")).encode("utf-8")


def arrival_delay(rng: random.Random) -> tuple[float, str]:
    r = rng.random()
    if r < LATE_SHARE:
        return rng.uniform(95, 600), "late"
    if r < LATE_SHARE + BORDERLINE_SHARE:
        return rng.uniform(50, 85), "borderline"
    return rng.uniform(0.05, 1.5), "on_time"


def corrupt(rng: random.Random, ping: dict, reason: str) -> tuple[dict, bytes]:
    """An invalid message, as the archiver would store it (parsed fields may be null)."""
    bad = dict(ping)
    if reason == "unparseable_payload":
        return {k: None for k in bad}, b'{"vehicle_id":"' + bad["vehicle_id"].encode()[:9]
    if reason == "missing_vehicle_id":
        bad["vehicle_id"] = ""
    elif reason == "missing_sequence_number":
        bad["sequence_number"] = None
    elif reason == "latitude_out_of_range":
        bad["latitude"] = round(rng.uniform(91, 150), 6)
    elif reason == "speed_out_of_range":
        bad["speed_kmh"] = rng.choice([-4.0, 412.5])
    message = {k: (iso(v) if isinstance(v, datetime) else v) for k, v in bad.items()}
    if bad["sequence_number"] is None:
        del message["sequence_number"]
    return bad, json.dumps(message, separators=(",", ":")).encode("utf-8")


def changed_vehicle(day_index: int) -> str:
    """Multi-day mode: the vehicle whose details change on day `day_index` (day 0: vehicle 42)."""
    return f"vehicle-{(41 + day_index) % VEHICLES + 1:05d}"


def write_raw(rows: list[tuple], out: Path, offset_base: int) -> None:
    """raw_pings.parquet: Kafka partition by key, offsets in arrival order within each partition."""
    rows.sort(key=lambda r: (zlib.crc32(r[3].encode()) % PARTITIONS, r[2], r[1]))
    out.mkdir(parents=True, exist_ok=True)
    csv_path = out / "raw_pings.csv"
    next_offset = [offset_base] * PARTITIONS
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["source_partition", "source_offset", "kafka_timestamp", "message_key",
                         "raw_payload", "vehicle_id", "sequence_number", "latitude",
                         "longitude", "speed_kmh", "recorded_at"])
        for ping, payload, sent, key in rows:
            partition = zlib.crc32(key.encode()) % PARTITIONS
            offset = next_offset[partition]
            next_offset[partition] += 1
            recorded = ping["recorded_at"]
            writer.writerow([partition, offset, iso(sent), key, payload.decode(),
                             ping["vehicle_id"], ping["sequence_number"], ping["latitude"],
                             ping["longitude"], ping["speed_kmh"], iso(recorded) if recorded else None])

    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"""
        COPY (
            SELECT
                '{TOPIC}' AS source_topic,
                source_partition::INTEGER AS source_partition,
                source_offset::BIGINT AS source_offset,
                kafka_timestamp::TIMESTAMPTZ AS kafka_timestamp,
                encode(message_key) AS message_key,
                encode(raw_payload) AS raw_payload,
                vehicle_id,
                sequence_number::BIGINT AS sequence_number,
                latitude::DOUBLE AS latitude,
                longitude::DOUBLE AS longitude,
                speed_kmh::DOUBLE AS speed_kmh,
                recorded_at::TIMESTAMPTZ AS recorded_at,
                coalesce(recorded_at::TIMESTAMPTZ::DATE, kafka_timestamp::TIMESTAMPTZ::DATE) AS event_day
            FROM read_csv(?, header = true, all_varchar = true)
            ORDER BY source_partition, source_offset
        ) TO '{(out / "raw_pings.parquet").as_posix()}' (FORMAT parquet)
    """, [csv_path.as_posix()])
    con.close()
    csv_path.unlink()


def write_registry(registry: list[tuple], out: Path) -> None:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("CREATE TABLE changes (vehicle_id VARCHAR, depot VARCHAR, vehicle_type VARCHAR, changed_at TIMESTAMPTZ)")
    con.executemany("INSERT INTO changes VALUES (?, ?, ?, ?)", registry)
    con.execute(f"COPY (SELECT * FROM changes ORDER BY vehicle_id, changed_at) "
                f"TO '{(out / 'vehicle_changes.parquet').as_posix()}' (FORMAT parquet)")
    con.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--anchor", default="now", help="'now' or a UTC time; the driving day starts 17 h before it")
    parser.add_argument("--break", dest="broken", choices=["unknown-vehicle"],
                        help="add a deliberately broken input (pings from a vehicle not in the registry)")
    parser.add_argument("--day", type=date.fromisoformat,
                        help="multi-day mode: the UTC day to generate (driving 05:00 to 21:00), "
                             f"from {EPOCH} for up to {MAX_DAYS} days")
    parser.add_argument("--hold-back", metavar="VEHICLE",
                        help="multi-day mode: write this vehicle's messages to held_back/, "
                             "reaching Kafka at 02:00 the next day (a device that uploads late)")
    parser.add_argument("--out", type=Path, default=Path(__file__).parent / "data")
    args = parser.parse_args()

    day_index = None
    if args.day is not None:
        if args.anchor != "now":
            parser.error("--day and --anchor cannot be combined")
        day_index = (args.day - EPOCH).days
        if not 0 <= day_index < MAX_DAYS:
            parser.error(f"--day must be from {EPOCH} to {EPOCH + timedelta(days=MAX_DAYS - 1)}")
    if args.hold_back is not None:
        if day_index is None:
            parser.error("--hold-back needs --day")
        if args.hold_back == changed_vehicle(day_index) or args.hold_back not in {
                f"vehicle-{n:05d}" for n in range(1, VEHICLES + 1)}:
            parser.error("--hold-back must be a registered vehicle other than the day's changed vehicle")

    rng = random.Random(SEED)
    if day_index is None:
        anchor = parse_anchor(args.anchor)
        day_start = anchor - timedelta(hours=DAY_HOURS + 1)
        registered_from = day_start
    else:
        day_start = datetime.combine(args.day, time(DAY_START_HOUR), UTC)
        registered_from = datetime.combine(EPOCH, time(DAY_START_HOUR), UTC)
    change_at = day_start + timedelta(hours=DAY_HOURS / 2)

    vehicles = [f"vehicle-{n:05d}" for n in range(1, VEHICLES + 1)]
    registry = []
    for vehicle in vehicles:
        registry.append((vehicle, rng.choice(DEPOTS), rng.choice(TYPES),
                         registered_from - timedelta(days=30, minutes=rng.randint(0, 600))))
    if day_index is None:
        changes = [(CHANGED_VEHICLE, change_at)]
    else:
        # One vehicle changes on each day, so the registry grows like a real change log
        # and every day's changed vehicle has exactly two versions.
        changes = [(changed_vehicle(k), day_change_at(k)) for k in range(day_index + 1)]
        change_at = changes[-1][1]
        rng = random.Random(f"{SEED}-{day_index}")  # each day's arrivals differ
    for vehicle, changed_at in changes:
        old = next(r for r in reversed(registry) if r[0] == vehicle)
        registry.append((vehicle, next(d for d in DEPOTS if d != old[1]),
                         next(t for t in TYPES if t != old[2]), changed_at))

    pings, trips = [], 0
    trips_by_vehicle: dict[str, int] = {}
    for vehicle in vehicles:
        vehicle_rng = rng if day_index is None else day_rng(day_index, vehicle)
        vehicle_pings, vehicle_trips = drive(vehicle_rng, vehicle, day_start)
        pings += vehicle_pings
        trips += vehicle_trips
        trips_by_vehicle[vehicle] = vehicle_trips
    if args.broken == "unknown-vehicle":
        pings += drive(random.Random(SEED + 1), UNKNOWN_VEHICLE, day_start)[0][:60]
        trips += 1  # the first 60 pings (about 10 minutes) are one trip
        trips_by_vehicle[UNKNOWN_VEHICLE] = 1
    if day_index is not None:
        # Sequence numbers keep rising from day to day, as a vehicle's counter would.
        for ping in pings:
            ping["sequence_number"] += day_index * SEQUENCE_STRIDE

    rows = []  # (ping fields, payload, kafka_timestamp, key)
    counts = {"late": 0, "borderline": 0, "duplicates": 0}
    held = {"pings": 0, "late": 0, "borderline": 0, "duplicates": 0}
    for ping in pings:
        delay, kind = arrival_delay(rng)
        counts[kind] = counts.get(kind, 0) + 1
        is_held = ping["vehicle_id"] == args.hold_back
        if is_held:
            held["pings"] += 1
            held[kind] = held.get(kind, 0) + 1
        sent = ping["recorded_at"] + timedelta(seconds=delay)
        payload = wire_payload(ping)
        rows.append((ping, payload, sent, ping["vehicle_id"]))
        if rng.random() < DUPLICATE_SHARE:  # an API retry: same message, sent again
            counts["duplicates"] += 1
            held["duplicates"] += is_held
            rows.append((ping, payload, sent + timedelta(seconds=rng.uniform(1, 30)), ping["vehicle_id"]))
    # A held-back vehicle's valid messages are uploaded late; its invalid ones are not.
    # An unparseable message has no recorded time, so its day comes from when it reached
    # Kafka: uploaded the next day, it would be counted under the wrong day.
    held_rows = [r for r in rows if r[3] == args.hold_back]
    rows = [r for r in rows if r[3] != args.hold_back]
    for reason, n in INVALID.items():
        for ping in rng.sample(pings, n):
            bad, payload = corrupt(rng, ping, reason)
            sent = ping["recorded_at"] + timedelta(seconds=rng.uniform(0.05, 1.5))
            rows.append((bad, payload, sent, ping["vehicle_id"]))
    offset_base = 0 if day_index is None else day_index * OFFSET_STRIDE
    write_raw(rows, args.out, offset_base)
    write_registry(registry, args.out)

    manifest = {
        "seed": SEED,
        "day_start": iso(day_start),
        "vehicles": VEHICLES,
        "messages": len(rows),
        "valid_unique_pings": len(pings) - held["pings"],
        "trips_driven": trips - trips_by_vehicle.get(args.hold_back, 0),
        "duplicates_planted": counts["duplicates"] - held["duplicates"],
        "late_planted": counts["late"] - held["late"],
        "borderline_planted": counts["borderline"] - held["borderline"],
        "invalid_planted": INVALID,
        "changed_vehicle": CHANGED_VEHICLE if day_index is None else changed_vehicle(day_index),
        "vehicle_changed_at": iso(change_at),
        "broken": args.broken,
    }
    if day_index is not None:
        manifest |= {"day": args.day.isoformat(), "part": "main", "held_back_vehicle": args.hold_back}
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in manifest.items() if k != "invalid_planted"}))

    if held_rows:
        # The device uploads everything at 02:00 the next day, in the order it was
        # recorded: every one of its pings now reaches Kafka hours late.
        upload = datetime.combine(args.day + timedelta(days=1), time(UPLOAD_HOUR), UTC)
        held_rows.sort(key=lambda r: (r[2], r[1]))
        held_rows = [(p, b, upload + timedelta(milliseconds=50 * i), k) for i, (p, b, _, k) in enumerate(held_rows)]
        write_raw(held_rows, args.out / "held_back", offset_base + HELD_BACK_OFFSET)
        held_manifest = {
            "messages": len(held_rows),
            "valid_unique_pings": held["pings"],
            "trips_driven": trips_by_vehicle[args.hold_back],
            "duplicates_planted": held["duplicates"],
            "late_planted": held["pings"],  # every first copy now arrives hours late
            "borderline_planted": 0,
            "invalid_planted": dict.fromkeys(INVALID, 0),
            "day": args.day.isoformat(),
            "part": "held_back",
            "held_back_vehicle": args.hold_back,
        }
        (args.out / "held_back" / "manifest.json").write_text(
            json.dumps(held_manifest, indent=2) + "\n", encoding="utf-8")
        print(json.dumps({k: v for k, v in held_manifest.items() if k != "invalid_planted"}))
    return 0

if __name__ == "__main__":
    sys.exit(main())
