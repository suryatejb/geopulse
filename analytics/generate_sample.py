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
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
import sys
import zlib
from datetime import UTC, datetime, timedelta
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
TYPES = ["van", "car", "truck"]


def iso(ts: datetime) -> str:
    return ts.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--anchor", default="now", help="'now' or a UTC time; the driving day starts 17 h before it")
    parser.add_argument("--break", dest="broken", choices=["unknown-vehicle"],
                        help="add a deliberately broken input (pings from a vehicle not in the registry)")
    parser.add_argument("--out", type=Path, default=Path(__file__).parent / "data")
    args = parser.parse_args()

    rng = random.Random(SEED)
    anchor = parse_anchor(args.anchor)
    day_start = anchor - timedelta(hours=DAY_HOURS + 1)
    change_at = day_start + timedelta(hours=DAY_HOURS / 2)

    vehicles = [f"vehicle-{n:05d}" for n in range(1, VEHICLES + 1)]
    registry = []
    for vehicle in vehicles:
        registry.append((vehicle, rng.choice(DEPOTS), rng.choice(TYPES),
                         day_start - timedelta(days=30, minutes=rng.randint(0, 600))))
    old = next(r for r in registry if r[0] == CHANGED_VEHICLE)
    registry.append((CHANGED_VEHICLE, next(d for d in DEPOTS if d != old[1]),
                     next(t for t in TYPES if t != old[2]), change_at))

    pings, trips = [], 0
    for vehicle in vehicles:
        vehicle_pings, vehicle_trips = drive(rng, vehicle, day_start)
        pings += vehicle_pings
        trips += vehicle_trips
    if args.broken == "unknown-vehicle":
        pings += drive(random.Random(SEED + 1), UNKNOWN_VEHICLE, day_start)[0][:60]
        trips += 1  # the first 60 pings (about 10 minutes) are one trip

    rows = []  # (ping fields, payload, kafka_timestamp, key)
    counts = {"late": 0, "borderline": 0, "duplicates": 0}
    for ping in pings:
        delay, kind = arrival_delay(rng)
        counts[kind] = counts.get(kind, 0) + 1
        sent = ping["recorded_at"] + timedelta(seconds=delay)
        payload = wire_payload(ping)
        rows.append((ping, payload, sent, ping["vehicle_id"]))
        if rng.random() < DUPLICATE_SHARE:  # an API retry: same message, sent again
            counts["duplicates"] += 1
            rows.append((ping, payload, sent + timedelta(seconds=rng.uniform(1, 30)), ping["vehicle_id"]))
    for reason, n in INVALID.items():
        for ping in rng.sample(pings, n):
            bad, payload = corrupt(rng, ping, reason)
            sent = ping["recorded_at"] + timedelta(seconds=rng.uniform(0.05, 1.5))
            rows.append((bad, payload, sent, ping["vehicle_id"]))

    # Kafka: partition by key, offsets in arrival order within each partition.
    rows.sort(key=lambda r: (zlib.crc32(r[3].encode()) % PARTITIONS, r[2], r[1]))
    args.out.mkdir(parents=True, exist_ok=True)
    csv_path = args.out / "raw_pings.csv"
    next_offset = [0] * PARTITIONS
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(["source_partition", "source_offset", "kafka_timestamp", "message_key",
                      "raw_payload", "vehicle_id", "sequence_number", "latitude",
                      "longitude", "speed_kmh", "recorded_at"])
        for ping, payload, sent, key in rows:
            partition = zlib.crc32(key.encode()) % PARTITIONS
            offset = next_offset[partition]
            next_offset[partition] += 1
            recorded = ping["recorded_at"]
            out.writerow([partition, offset, iso(sent), key, payload.decode(),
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
        ) TO '{(args.out / "raw_pings.parquet").as_posix()}' (FORMAT parquet)
    """, [csv_path.as_posix()])
    con.execute("CREATE TABLE changes (vehicle_id VARCHAR, depot VARCHAR, vehicle_type VARCHAR, changed_at TIMESTAMPTZ)")
    con.executemany("INSERT INTO changes VALUES (?, ?, ?, ?)", registry)
    con.execute(f"COPY (SELECT * FROM changes ORDER BY vehicle_id, changed_at) "
                f"TO '{(args.out / 'vehicle_changes.parquet').as_posix()}' (FORMAT parquet)")
    con.close()
    csv_path.unlink()

    manifest = {
        "seed": SEED,
        "day_start": iso(day_start),
        "vehicles": VEHICLES,
        "messages": len(rows),
        "valid_unique_pings": len(pings),
        "trips_driven": trips,
        "duplicates_planted": counts["duplicates"],
        "late_planted": counts["late"],
        "borderline_planted": counts["borderline"],
        "invalid_planted": INVALID,
        "changed_vehicle": CHANGED_VEHICLE,
        "vehicle_changed_at": iso(change_at),
        "broken": args.broken,
    }
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({k: v for k, v in manifest.items() if k != "invalid_planted"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
