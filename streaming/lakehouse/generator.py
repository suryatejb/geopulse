"""Deterministic synthetic pings at scale, shaped like the lake's raw_pings table.

Vehicles drive trips between points in the simulator's area around Manhattan: 3 to 5
trips a day, each 20 to 60 minutes, one ping every `ping_interval_seconds` while
driving. Every value is derived from a hash of the seed and the row's identity (vehicle,
day, trip, step), never from a random stream, so the same settings give the same rows
whatever the number of machines, cores or Spark partitions.

The rows have raw_pings' 13 columns plus h3_cell, the H3 cell (resolution 8) that the
API already puts in every Kafka message (app.geo.location_cell): queries by area need
it as a column, and Athena has no H3 functions. Like the real archive they include:

  late pings      reached Kafka 95 to 600 s after recording (share `late_share`);
  borderline      50 to 85 s (share `borderline_share`);
  duplicates      an API retry: the same message again, 1 to 30 s later
                  (share `duplicate_share`);
  invalid rows    a speed the API would reject (share `invalid_share`), kept as the
                  archiver keeps them.

Kafka offsets are contiguous per partition in arrival order, as on a real topic.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timezone

from pyspark.sql import Column, DataFrame, SparkSession, Window, functions as F
from pyspark.sql.types import StringType

from app.geo import location_cell

# The simulator's area (simulator/vehicle_simulator.py).
LAT_MIN, LAT_MAX = 40.700, 40.800
LON_MIN, LON_MAX = -74.020, -73.900
MAX_TRIPS_PER_DAY = 5
MAX_TRIP_SECONDS = 60 * 60
TOPIC = "pings"
KAFKA_PARTITIONS = 6

RAW_PINGS_COLUMNS = (
    "source_topic",
    "source_partition",
    "source_offset",
    "kafka_timestamp",
    "message_key",
    "raw_payload",
    "vehicle_id",
    "sequence_number",
    "latitude",
    "longitude",
    "speed_kmh",
    "recorded_at",
    "event_day",
)
COLUMNS = RAW_PINGS_COLUMNS + ("h3_cell",)

_UNIT = 2**53  # hash -> [0, 1) with 53 bits, a double's precision


@dataclass(frozen=True)
class ScaleSpec:
    vehicles: int
    days: int
    start_date: date
    ping_interval_seconds: int = 5
    seed: int = 20261217
    late_share: float = 0.003
    borderline_share: float = 0.001
    duplicate_share: float = 0.002
    invalid_share: float = 0.0001

    def __post_init__(self) -> None:
        if not 1 <= self.vehicles <= 99_999:
            raise ValueError("vehicles must be 1 to 99,999 (IDs are vehicle-00001 to vehicle-99999)")
        if not 1 <= self.days <= 366:
            raise ValueError("days must be 1 to 366")
        if not 1 <= self.ping_interval_seconds <= 60:
            raise ValueError("ping_interval_seconds must be 1 to 60")
        shares = (self.late_share, self.borderline_share, self.duplicate_share, self.invalid_share)
        if not all(0 <= s < 0.5 for s in shares) or self.late_share + self.borderline_share >= 1:
            raise ValueError("shares must be between 0 and 0.5")

    @property
    def max_pings_per_trip(self) -> int:
        return MAX_TRIP_SECONDS // self.ping_interval_seconds + 1

    def expected_rows(self) -> int:
        """Rough row count: 4 trips a day of 40 minutes on average, plus duplicates."""
        per_trip = 40 * 60 // self.ping_interval_seconds
        return int(self.vehicles * self.days * 4 * per_trip * (1 + self.duplicate_share))


def _uniform(seed: int, *parts: Column | str | int) -> Column:
    """A number in [0, 1) fixed by the seed and the given parts."""
    columns = [F.lit(p) if isinstance(p, int) else (F.col(p) if isinstance(p, str) else p) for p in parts]
    return F.pmod(F.xxhash64(F.lit(seed), *columns), F.lit(_UNIT)) / F.lit(float(_UNIT))


def _between(u: Column, low: float, high: float) -> Column:
    return F.lit(low) + u * F.lit(high - low)


def trips(spark: SparkSession, spec: ScaleSpec) -> DataFrame:
    """One row per trip: vehicle, day, start time, start and end points, speed."""
    s = spec.seed
    slots = spec.vehicles * spec.days * MAX_TRIPS_PER_DAY
    day0 = int(datetime.combine(spec.start_date, time.min, tzinfo=timezone.utc).timestamp())
    vehicle = F.floor(F.col("id") / (spec.days * MAX_TRIPS_PER_DAY)).cast("int") + 1
    day = (F.floor(F.col("id") / MAX_TRIPS_PER_DAY) % spec.days).cast("int")
    trip = (F.col("id") % MAX_TRIPS_PER_DAY).cast("int")

    def point(name: str, k: Column) -> list[Column]:
        """A waypoint: the vehicle's depot for k = 0, then hashed points in the area."""
        depot = F.when(k == 0, F.lit(-1)).otherwise(F.col("day"))
        return [
            _between(_uniform(s, "vehicle", depot, k, F.lit(1)), LAT_MIN, LAT_MAX).alias(f"{name}_lat"),
            _between(_uniform(s, "vehicle", depot, k, F.lit(2)), LON_MIN, LON_MAX).alias(f"{name}_lon"),
        ]

    trips_today = (F.lit(3) + F.floor(_uniform(s, "vehicle", "day", F.lit(0)) * 3)).cast("int")
    # The driving day runs 06:00 to 20:00 UTC, split into one slot per trip; each trip
    # starts somewhere in the first part of its slot, so trips never overlap.
    slot_seconds = F.lit(14 * 3600) / F.col("trips_today")
    duration = _between(_uniform(s, "vehicle", "day", "trip", F.lit(3)), 20 * 60, MAX_TRIP_SECONDS)
    start_offset = _uniform(s, "vehicle", "day", "trip", F.lit(4)) * (slot_seconds - duration)
    return (
        spark.range(slots)
        .select(vehicle.alias("vehicle"), day.alias("day"), trip.alias("trip"))
        .withColumn("trips_today", trips_today)
        .where(F.col("trip") < F.col("trips_today"))
        .withColumn("duration_s", F.floor(duration).cast("int"))
        .withColumn(
            "start_epoch",
            F.lit(day0) + F.col("day") * 86400 + F.lit(6 * 3600)
            + F.col("trip") * slot_seconds + F.greatest(start_offset, F.lit(0.0)),
        )
        .withColumn("cruise_kmh", _between(_uniform(s, "vehicle", "day", "trip", F.lit(5)), 15, 55))
        .select("*", *point("from", F.col("trip")), *point("to", F.col("trip") + 1))
    )


def pings(spark: SparkSession, spec: ScaleSpec) -> DataFrame:
    """The ping rows (before Kafka): one per vehicle, day, trip and step."""
    s = spec.seed
    n = (F.floor(F.col("duration_s") / spec.ping_interval_seconds) + 1).cast("int")
    t = trips(spark, spec).withColumn("step", F.explode(F.sequence(F.lit(0), n - 1)))
    fraction = F.col("step") / F.greatest(n - 1, F.lit(1))
    jitter = _uniform(s, "vehicle", "day", "trip", "step", F.lit(6))
    recorded = (
        F.col("start_epoch") + F.col("step") * spec.ping_interval_seconds
        + jitter * min(spec.ping_interval_seconds, 1) * 0.999
    )
    wobble = (_uniform(s, "vehicle", "day", "trip", "step", F.lit(7)) - 0.5) * 0.0004
    speed = F.col("cruise_kmh") * _between(_uniform(s, "vehicle", "day", "trip", "step", F.lit(8)), 0.6, 1.4)
    sequence = (
        (F.col("day") * MAX_TRIPS_PER_DAY + F.col("trip")) * spec.max_pings_per_trip + F.col("step") + 1
    ).cast("long")
    invalid = _uniform(s, "vehicle", "day", "trip", "step", F.lit(9)) < spec.invalid_share
    return t.select(
        F.format_string("vehicle-%05d", F.col("vehicle")).alias("vehicle_id"),
        sequence.alias("sequence_number"),
        F.round(F.col("from_lat") + (F.col("to_lat") - F.col("from_lat")) * fraction + wobble, 6).alias("latitude"),
        F.round(F.col("from_lon") + (F.col("to_lon") - F.col("from_lon")) * fraction - wobble, 6).alias("longitude"),
        F.when(invalid, F.lit(412.5)).otherwise(F.round(speed, 1)).alias("speed_kmh"),
        F.timestamp_micros((recorded * 1000).cast("long") * 1000).alias("recorded_at"),
        "vehicle", "day", "trip", "step",
    )


def raw_pings(spark: SparkSession, spec: ScaleSpec) -> DataFrame:
    """The archived messages: pings as they reached Kafka, with retries, offsets and payloads."""
    s = spec.seed
    key = ("vehicle", "day", "trip", "step")
    p = pings(spark, spec)
    r = _uniform(s, *key, F.lit(10))
    delay = (
        F.when(r < spec.late_share, _between(_uniform(s, *key, F.lit(11)), 95, 600))
        .when(r < spec.late_share + spec.borderline_share, _between(_uniform(s, *key, F.lit(11)), 50, 85))
        .otherwise(_between(_uniform(s, *key, F.lit(11)), 0.05, 1.5))
    )
    retried = _uniform(s, *key, F.lit(12)) < spec.duplicate_share
    retry_after = _between(_uniform(s, *key, F.lit(13)), 1, 30)
    copies = F.when(retried, F.array(F.lit(0), F.lit(1))).otherwise(F.array(F.lit(0)))
    arrival = F.col("recorded_at").cast("double") + delay + F.col("copy") * retry_after
    cell = F.udf(location_cell, StringType())

    messages = (
        p.withColumn("copy", F.explode(copies))
        .withColumn("kafka_timestamp", F.timestamp_millis(F.floor(arrival * 1000).cast("long")))
        .withColumn("h3_cell", cell("latitude", "longitude"))
        .withColumn("source_partition", F.pmod(F.xxhash64("vehicle_id"), F.lit(KAFKA_PARTITIONS)).cast("int"))
    )
    # Offsets: contiguous per partition in arrival order. Counted per (partition,
    # arrival minute) first, so the numbering runs in parallel instead of in one sorted
    # stream per partition.
    minute = F.floor(F.unix_seconds("kafka_timestamp") / 60).cast("long")
    messages = messages.withColumn("arrival_minute", minute)
    counts = messages.groupBy("source_partition", "arrival_minute").agg(F.count("*").alias("n"))
    earlier = Window.partitionBy("source_partition").orderBy("arrival_minute").rowsBetween(
        Window.unboundedPreceding, -1)
    bases = counts.select(
        "source_partition", "arrival_minute",
        F.coalesce(F.sum("n").over(earlier), F.lit(0)).cast("long").alias("base"),
    )
    within = Window.partitionBy("source_partition", "arrival_minute").orderBy(
        "kafka_timestamp", "vehicle_id", "sequence_number", "copy")
    payload = F.to_json(F.struct(
        "vehicle_id", "sequence_number", "latitude", "longitude", "speed_kmh",
        F.date_format("recorded_at", "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("recorded_at"),
        "h3_cell",
    ))
    return (
        messages.join(F.broadcast(bases), ["source_partition", "arrival_minute"])
        .withColumn("source_offset", F.col("base") + F.row_number().over(within) - 1)
        .select(
            F.lit(TOPIC).alias("source_topic"),
            "source_partition",
            "source_offset",
            "kafka_timestamp",
            F.encode("vehicle_id", "UTF-8").alias("message_key"),
            F.encode(payload, "UTF-8").alias("raw_payload"),
            "vehicle_id",
            "sequence_number",
            "latitude",
            "longitude",
            "speed_kmh",
            "recorded_at",
            F.to_date("recorded_at").alias("event_day"),
            "h3_cell",
        )
    )
