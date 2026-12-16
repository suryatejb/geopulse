import asyncio
import base64
import json
import logging
import os
import signal
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import CommitFailedError, IllegalStateError, KafkaError
from aiokafka.structs import ConsumerRecord, TopicPartition
from dotenv import load_dotenv
from opentelemetry.trace import SpanKind, Status, StatusCode
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import ValidationError

from app.database import initialize_database
from app.models import PingCreate
from app.observability import extract_kafka_trace_context, flush_tracing, get_tracer
from app.ping_parser import parse_ping

load_dotenv()

logger = logging.getLogger(__name__)
tracer = get_tracer("geopulse.kafka_writer")


def save_ping(pool: ConnectionPool, ping: PingCreate) -> bool:
    if ping.sequence_number is None:
        raise ValueError("A Kafka ping must include sequence_number")
    with pool.connection() as connection:
        row = connection.execute(
            """
            INSERT INTO pings (
                vehicle_id, sequence_number, latitude, longitude,
                speed_kmh, recorded_at
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (vehicle_id, sequence_number)
            WHERE sequence_number IS NOT NULL
            DO NOTHING
            RETURNING id
            """,
            (
                ping.vehicle_id,
                ping.sequence_number,
                ping.latitude,
                ping.longitude,
                ping.speed_kmh,
                ping.recorded_at,
            ),
        ).fetchone()
    return row is not None


def dlq_payload(record: ConsumerRecord[bytes, bytes], reason: str) -> bytes:
    value = record.value
    return json.dumps(
        {
            "reason": reason,
            "original": (value or b"").decode("utf-8", errors="replace"),
            "original_base64": (
                base64.b64encode(value).decode("ascii") if value is not None else None
            ),
            "source": {
                "topic": record.topic,
                "partition": record.partition,
                "offset": record.offset,
            },
        },
        separators=(",", ":"),
    ).encode("utf-8")


async def retry_database_insert(
    pool: ConnectionPool,
    ping: PingCreate,
    record: Any,
    stopping: asyncio.Event,
) -> bool:
    while not stopping.is_set():
        try:
            duplicate = not await asyncio.to_thread(save_ping, pool, ping)
            if duplicate:
                logger.info(
                    "Ignored duplicate vehicle=%s sequence=%s",
                    ping.vehicle_id,
                    ping.sequence_number,
                )
            return True
        except Exception:
            logger.exception(
                "Database insert failed; retrying exact "
                "topic=%s partition=%s offset=%s",
                record.topic,
                record.partition,
                record.offset,
            )
            await asyncio.sleep(1)
    return False


async def retry_dlq_publish(
    producer: AIOKafkaProducer,
    record: Any,
    payload: bytes,
    stopping: asyncio.Event,
) -> bool:
    while not stopping.is_set():
        try:
            await producer.send_and_wait(
                "pings-dlq",
                key=record.key,
                value=payload,
            )
            return True
        except (KafkaError, asyncio.TimeoutError):
            logger.exception(
                "Could not publish malformed record to pings-dlq; "
                "retrying exact topic=%s partition=%s offset=%s",
                record.topic,
                record.partition,
                record.offset,
            )
            await asyncio.sleep(1)
    return False


# Batch mode (Stage 7 follow-up). WRITER_BATCH_SIZE=1, the default, keeps the
# one-at-a-time loop in run_writer unchanged: one INSERT and one offset commit per ping.
# With a larger size the writer takes up to that many pings from Kafka at once, stores
# the valid ones in one INSERT (one transaction), and commits the Kafka offsets once,
# after the rows are stored. A crash before the commit replays the batch; the unique
# index on (vehicle_id, sequence_number) keeps one row per ping, as before.
DEFAULT_BATCH_WAIT_MS = 100
MAX_BATCH_SIZE = 1000


def writer_batch_settings() -> tuple[int, int]:
    size = int(os.getenv("WRITER_BATCH_SIZE", "1"))
    wait_ms = int(os.getenv("WRITER_BATCH_WAIT_MS", str(DEFAULT_BATCH_WAIT_MS)))
    if not 1 <= size <= MAX_BATCH_SIZE:
        raise ValueError(f"WRITER_BATCH_SIZE must be between 1 and {MAX_BATCH_SIZE}")
    if not 1 <= wait_ms <= 10_000:
        raise ValueError("WRITER_BATCH_WAIT_MS must be between 1 and 10000")
    return size, wait_ms


def save_pings(pool: ConnectionPool, pings: list[PingCreate]) -> int:
    """Stores pings in one INSERT; returns how many rows were new."""
    unique: dict[tuple[str, int], PingCreate] = {}
    for ping in pings:
        if ping.sequence_number is None:
            raise ValueError("A Kafka ping must include sequence_number")
        unique.setdefault((ping.vehicle_id, ping.sequence_number), ping)
    if not unique:
        return 0
    rows = list(unique.values())
    values = ", ".join(["(%s, %s, %s, %s, %s, %s)"] * len(rows))
    parameters: list[Any] = []
    for ping in rows:
        parameters.extend(
            (
                ping.vehicle_id,
                ping.sequence_number,
                ping.latitude,
                ping.longitude,
                ping.speed_kmh,
                ping.recorded_at,
            )
        )
    with pool.connection() as connection:
        inserted = connection.execute(
            f"""
            INSERT INTO pings (
                vehicle_id, sequence_number, latitude, longitude,
                speed_kmh, recorded_at
            )
            VALUES {values}
            ON CONFLICT (vehicle_id, sequence_number)
            WHERE sequence_number IS NOT NULL
            DO NOTHING
            RETURNING id
            """,
            parameters,
        ).fetchall()
    return len(inserted)


async def retry_batch_insert(
    pool: ConnectionPool,
    pings: list[PingCreate],
    stopping: asyncio.Event,
) -> int | None:
    while not stopping.is_set():
        try:
            return await asyncio.to_thread(save_pings, pool, pings)
        except Exception:
            logger.exception(
                "Database batch insert failed; retrying the same %s pings", len(pings)
            )
            await asyncio.sleep(1)
    return None


def batch_offsets(
    records: list[ConsumerRecord[bytes, bytes]],
) -> dict[TopicPartition, int]:
    offsets: dict[TopicPartition, int] = {}
    for record in records:
        partition = TopicPartition(record.topic, record.partition)
        offsets[partition] = max(offsets.get(partition, 0), record.offset + 1)
    return offsets


async def commit_batch(
    consumer: AIOKafkaConsumer,
    offsets: dict[TopicPartition, int],
) -> None:
    try:
        await consumer.commit(offsets)
    except CommitFailedError:
        logger.warning(
            "Offset commit failed during consumer-group rebalance; "
            "the batch may be replayed partitions=%s",
            sorted(f"{p.topic}-{p.partition}" for p in offsets),
        )
    except IllegalStateError as error:
        error_message = str(error).lower()
        if (
            "no partitions assigned" not in error_message
            and "not assigned" not in error_message
        ):
            raise
        logger.warning(
            "Offset commit skipped after partition reassignment; "
            "the batch may be replayed"
        )


async def process_batch(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    pool: ConnectionPool,
    records: list[ConsumerRecord[bytes, bytes]],
    stopping: asyncio.Event,
) -> bool:
    """Handles one batch; False means it stopped first and committed nothing."""
    valid: list[PingCreate] = []
    for record in records:
        try:
            valid.append(parse_ping(record.value))
        except (
            json.JSONDecodeError,
            UnicodeDecodeError,
            ValidationError,
            ValueError,
        ) as error:
            payload = dlq_payload(record, str(error))
            if not await retry_dlq_publish(producer, record, payload, stopping):
                return False
            logger.warning("Sent invalid ping to pings-dlq: %s", error)
    if valid:
        stored = await retry_batch_insert(pool, valid, stopping)
        if stored is None:
            return False
        if stored < len(valid):
            logger.info(
                "Ignored %s duplicate pings in a batch of %s",
                len(valid) - stored,
                len(valid),
            )
    await commit_batch(consumer, batch_offsets(records))
    return True


async def run_batches(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    pool: ConnectionPool,
    stopping: asyncio.Event,
    batch_size: int,
    wait_ms: int,
) -> None:
    while not stopping.is_set():
        fetched = await consumer.getmany(timeout_ms=wait_ms, max_records=batch_size)
        records = [record for part in fetched.values() for record in part]
        if not records:
            continue
        with tracer.start_as_current_span(
            "kafka.process_batch", kind=SpanKind.CONSUMER
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.batch.message_count", len(records))
            if not await process_batch(consumer, producer, pool, records, stopping):
                break


async def run_writer() -> None:
    batch_size, batch_wait_ms = writer_batch_settings()
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL is required for the Kafka writer.")

    bootstrap_servers = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "geopulse-kafka-bootstrap.kafka.svc:9092",
    )
    consumer = AIOKafkaConsumer(
        os.getenv("KAFKA_TOPIC", "pings"),
        bootstrap_servers=bootstrap_servers,
        group_id=os.getenv("KAFKA_GROUP_ID", "geopulse-ping-writer"),
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    producer = AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        enable_idempotence=True,
    )
    pool = ConnectionPool(
        conninfo=database_url,
        min_size=1,
        max_size=4,
        kwargs={"row_factory": dict_row},
        open=False,
    )
    pool.open(wait=True)
    stopping = asyncio.Event()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            asyncio.get_running_loop().add_signal_handler(sig, stopping.set)
        except NotImplementedError:
            pass

    try:
        await asyncio.to_thread(initialize_database, pool)
        await producer.start()
        await consumer.start()
        logger.info(
            "Kafka ping writer started batch_size=%s batch_wait_ms=%s",
            batch_size,
            batch_wait_ms,
        )

        if batch_size > 1:
            await run_batches(
                consumer, producer, pool, stopping, batch_size, batch_wait_ms
            )
            return

        async for record in consumer:
            if stopping.is_set():
                break
            with tracer.start_as_current_span(
                "kafka.process_ping",
                context=extract_kafka_trace_context(record.headers),
                kind=SpanKind.CONSUMER,
            ) as span:
                span.set_attribute("messaging.system", "kafka")
                span.set_attribute("messaging.destination.name", record.topic)
                span.set_attribute("messaging.kafka.partition", record.partition)
                span.set_attribute("messaging.kafka.offset", record.offset)
                try:
                    ping = await asyncio.to_thread(parse_ping, record.value)
                except (
                    json.JSONDecodeError,
                    UnicodeDecodeError,
                    ValidationError,
                    ValueError,
                ) as error:
                    payload = dlq_payload(record, str(error))
                    published = await retry_dlq_publish(
                        producer,
                        record,
                        payload,
                        stopping,
                    )
                    if published:
                        logger.warning("Sent invalid ping to pings-dlq: %s", error)
                    if stopping.is_set():
                        break
                else:
                    stored = await retry_database_insert(
                        pool,
                        ping,
                        record,
                        stopping,
                    )
                    if not stored:
                        break
                    if stopping.is_set():
                        break

                try:
                    await consumer.commit(
                        {
                            TopicPartition(record.topic, record.partition):
                                record.offset + 1
                        }
                    )
                except CommitFailedError:
                    logger.warning(
                        "Offset commit failed during consumer-group rebalance; "
                        "record may be replayed topic=%s partition=%s offset=%s",
                        record.topic,
                        record.partition,
                        record.offset,
                    )
                except IllegalStateError as error:
                    error_message = str(error).lower()
                    if (
                        "no partitions assigned" not in error_message
                        and "not assigned" not in error_message
                    ):
                        span.set_status(Status(StatusCode.ERROR))
                        raise
                    logger.warning(
                        "Offset commit skipped after partition reassignment; "
                        "record may be replayed topic=%s partition=%s offset=%s",
                        record.topic,
                        record.partition,
                        record.offset,
                    )
    finally:
        await consumer.stop()
        await producer.stop()
        pool.close()
        await asyncio.to_thread(flush_tracing)


if __name__ == "__main__":
    try:
        asyncio.run(run_writer())
    except KeyboardInterrupt:
        pass
