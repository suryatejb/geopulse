import asyncio
import base64
import json
from unittest.mock import AsyncMock, MagicMock

import pytest
from aiokafka.errors import (
    CommitFailedError,
    IllegalStateError,
    MessageSizeTooLargeError,
)
from aiokafka.structs import ConsumerRecord, TopicPartition
from opentelemetry import trace
from pydantic import ValidationError

from app.observability import extract_kafka_trace_context
from app.kafka_writer import (
    dlq_payload,
    parse_ping,
    retry_database_insert,
    retry_dlq_publish,
    run_writer,
    save_ping,
)
def test_parse_ping_accepts_valid_kafka_message() -> None:
    ping = parse_ping(
        json.dumps(
            {
                "vehicle_id": "vehicle-00001",
                "sequence_number": 7,
                "latitude": 40.7128,
                "longitude": -74.006,
                "speed_kmh": 32.5,
            }
        ).encode()
    )
    assert ping.vehicle_id == "vehicle-00001"
    assert ping.sequence_number == 7


def test_parse_ping_accepts_message_with_h3_cell() -> None:
    ping = parse_ping(
        json.dumps(
            {
                "vehicle_id": "vehicle-00001",
                "sequence_number": 7,
                "latitude": 40.7128,
                "longitude": -74.006,
                "speed_kmh": 32.5,
                "h3_cell": "882a107289fffff",
            }
        ).encode()
    )
    assert ping.vehicle_id == "vehicle-00001"
    assert ping.sequence_number == 7


@pytest.mark.parametrize(
    "value",
    [
        b"not-json",
        b'{"vehicle_id":"vehicle-00001","latitude":40}',
    ],
)
def test_parse_ping_rejects_malformed_or_unprocessable_message(value: bytes) -> None:
    with pytest.raises((json.JSONDecodeError, ValidationError)):
        parse_ping(value)


@pytest.mark.parametrize("sequence", [{}, {"sequence_number": None}])
def test_parse_ping_rejects_missing_or_null_sequence(sequence: dict) -> None:
    payload = {
        "vehicle_id": "vehicle-00001",
        "latitude": 40.7128,
        "longitude": -74.006,
        "speed_kmh": 32.5,
        **sequence,
    }
    with pytest.raises(ValueError, match="sequence_number"):
        parse_ping(json.dumps(payload).encode())


@pytest.mark.parametrize("value", [
    None,
    json.dumps({
        "vehicle_id": "vehicle-00001",
        "sequence_number": 2**63,
        "latitude": 40.7128,
        "longitude": -74.006,
        "speed_kmh": 32.5,
    }).encode(),
])
def test_parse_ping_rejects_tombstone_and_out_of_range_sequence(value: bytes | None) -> None:
    with pytest.raises(ValueError):
        parse_ping(value)


def make_record(value: bytes | None) -> ConsumerRecord[bytes, bytes]:
    return ConsumerRecord(
        topic="pings",
        partition=2,
        offset=17,
        timestamp=0,
        timestamp_type=0,
        key=b"vehicle",
        value=value,
        checksum=None,
        serialized_key_size=7,
        serialized_value_size=len(value) if value is not None else -1,
        headers=[],
    )


def test_kafka_trace_context_is_extracted_from_message_headers() -> None:
    record = make_record(b"{}")
    record.headers = [
        ("traceparent", b"00-0123456789abcdef0123456789abcdef-0123456789abcdef-01")
    ]

    parent = trace.get_current_span(
        extract_kafka_trace_context(record.headers)
    ).get_span_context()

    assert parent.is_remote
    assert parent.trace_id == 0x0123456789ABCDEF0123456789ABCDEF
    assert parent.span_id == 0x0123456789ABCDEF


def test_dlq_payload_keeps_original_and_reason() -> None:
    payload = json.loads(dlq_payload(make_record(b'{"bad":'), "invalid JSON").decode())
    assert payload["reason"] == "invalid JSON"
    assert payload["original"] == '{"bad":'
    assert payload["source"] == {"topic": "pings", "partition": 2, "offset": 17}
    assert base64.b64decode(payload["original_base64"]) == b'{"bad":'


@pytest.mark.parametrize("value", [b"\xff\x00\x80", b"", None])
def test_dlq_preserves_original_binary_and_null(value: bytes | None) -> None:
    payload = json.loads(dlq_payload(make_record(value), "invalid").decode())
    encoded = payload["original_base64"]
    assert (base64.b64decode(encoded) if encoded is not None else None) == value


@pytest.mark.parametrize("value", [b"\xff\x00", b"", None])
def test_writer_publishes_original_record_before_committing(
    monkeypatch: pytest.MonkeyPatch, value: bytes | None
) -> None:
    record = make_record(value)
    producer = MagicMock()
    producer.start = AsyncMock()
    producer.stop = AsyncMock()
    producer.send_and_wait = AsyncMock()
    consumer = MagicMock()
    consumer.start = AsyncMock()
    consumer.stop = AsyncMock()
    consumer.commit = AsyncMock()

    async def records():
        yield record

    consumer.__aiter__.side_effect = records
    pool = MagicMock()
    monkeypatch.setenv("DATABASE_URL", "postgresql://test")
    monkeypatch.setattr("app.kafka_writer.AIOKafkaProducer", lambda **kwargs: producer)
    monkeypatch.setattr(
        "app.kafka_writer.AIOKafkaConsumer", lambda *args, **kwargs: consumer
    )
    monkeypatch.setattr("app.kafka_writer.ConnectionPool", lambda **kwargs: pool)
    monkeypatch.setattr("app.kafka_writer.initialize_database", lambda pool: None)

    async def commit_after_publish(offsets: dict) -> None:
        assert producer.send_and_wait.await_count == 1

    consumer.commit.side_effect = commit_after_publish
    asyncio.run(run_writer())

    call = producer.send_and_wait.await_args
    assert call.args == ("pings-dlq",)
    assert call.kwargs["key"] == record.key
    payload = json.loads(call.kwargs["value"])
    encoded = payload["original_base64"]
    assert (base64.b64decode(encoded) if encoded is not None else None) == value
    assert payload["source"] == {"topic": "pings", "partition": 2, "offset": 17}
    consumer.commit.assert_awaited_once_with({TopicPartition("pings", 2): 18})


@pytest.mark.parametrize(
    ("commit_error", "should_survive"),
    [
        pytest.param(
            CommitFailedError("group rebalanced"),
            True,
            id="commit-failed",
        ),
        pytest.param(
            IllegalStateError("No partitions assigned"),
            True,
            id="no-partitions-assigned",
        ),
        pytest.param(
            IllegalStateError(
                "Partition TopicPartition(topic='pings', partition=2) is not assigned"
            ),
            True,
            id="partition-reassigned",
        ),
        pytest.param(
            IllegalStateError("Not subscribed to any topics"),
            False,
            id="unexpected-illegal-state",
        ),
    ],
)
def test_writer_handles_expected_commit_errors_during_rebalance(
    monkeypatch: pytest.MonkeyPatch,
    commit_error: Exception,
    should_survive: bool,
) -> None:
    record = make_record(
        json.dumps(
            {
                "vehicle_id": "vehicle-00001",
                "sequence_number": 1,
                "latitude": 40.7128,
                "longitude": -74.006,
                "speed_kmh": 32.5,
            }
        ).encode()
    )
    producer = MagicMock()
    producer.start = AsyncMock()
    producer.stop = AsyncMock()
    consumer = MagicMock()
    consumer.start = AsyncMock()
    consumer.stop = AsyncMock()
    consumer.commit = AsyncMock(side_effect=[commit_error, None])

    async def records():
        yield record
        yield record

    consumer.__aiter__.side_effect = records
    pool = MagicMock()
    database_insert = AsyncMock(return_value=True)
    monkeypatch.setenv("DATABASE_URL", "postgresql://test")
    monkeypatch.setattr(
        "app.kafka_writer.AIOKafkaProducer", MagicMock(return_value=producer)
    )
    monkeypatch.setattr(
        "app.kafka_writer.AIOKafkaConsumer", MagicMock(return_value=consumer)
    )
    monkeypatch.setattr(
        "app.kafka_writer.ConnectionPool", MagicMock(return_value=pool)
    )
    monkeypatch.setattr("app.kafka_writer.initialize_database", MagicMock())
    monkeypatch.setattr("app.kafka_writer.retry_database_insert", database_insert)

    if should_survive:
        asyncio.run(run_writer())
        assert consumer.commit.await_count == 2
        assert database_insert.await_count == 2
    else:
        with pytest.raises(IllegalStateError, match="Not subscribed"):
            asyncio.run(run_writer())
        assert consumer.commit.await_count == 1
        assert database_insert.await_count == 1

    consumer.stop.assert_awaited_once()
    producer.stop.assert_awaited_once()


@pytest.mark.parametrize("topic", ["pings", "pings-isolated-test"])
def test_writer_subscribes_to_configured_topic(
    monkeypatch: pytest.MonkeyPatch, topic: str
) -> None:
    consumer = MagicMock()
    consumer.start = AsyncMock()
    consumer.stop = AsyncMock()

    consumer.__aiter__.return_value = []
    producer = MagicMock()
    producer.start = AsyncMock()
    producer.stop = AsyncMock()
    consumer_factory = MagicMock(return_value=consumer)
    monkeypatch.setenv("DATABASE_URL", "postgresql://test")
    if topic == "pings":
        monkeypatch.delenv("KAFKA_TOPIC", raising=False)
    else:
        monkeypatch.setenv("KAFKA_TOPIC", topic)
    monkeypatch.setattr("app.kafka_writer.AIOKafkaConsumer", consumer_factory)
    monkeypatch.setattr("app.kafka_writer.AIOKafkaProducer", lambda **kwargs: producer)
    monkeypatch.setattr("app.kafka_writer.ConnectionPool", lambda **kwargs: MagicMock())
    monkeypatch.setattr("app.kafka_writer.initialize_database", lambda pool: None)

    asyncio.run(run_writer())

    assert consumer_factory.call_args.args == (topic,)


def test_save_ping_rejects_missing_sequence_number() -> None:
    ping = parse_ping(
        json.dumps(
            {
                "vehicle_id": "vehicle-00001",
                "sequence_number": 1,
                "latitude": 40.7128,
                "longitude": -74.006,
                "speed_kmh": 32.5,
            }
        ).encode()
    )
    ping.sequence_number = None
    with pytest.raises(ValueError, match="sequence_number"):
        save_ping(object(), ping)


def test_retry_database_insert_retries_same_record_until_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = 0
    ping = parse_ping(
        json.dumps(
            {
                "vehicle_id": "vehicle-00001",
                "sequence_number": 1,
                "latitude": 40.7128,
                "longitude": -74.006,
                "speed_kmh": 32.5,
            }
        ).encode()
    )
    record = type(
        "Record",
        (),
        {"topic": "pings", "partition": 2, "offset": 17},
    )()
    stopping = asyncio.Event()

    def flaky_save(pool: object, value: object) -> bool:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("database unavailable")
        return True

    original_sleep = asyncio.sleep
    monkeypatch.setattr("app.kafka_writer.save_ping", flaky_save)
    monkeypatch.setattr(
        "app.kafka_writer.asyncio.sleep",
        lambda _: original_sleep(0),
    )

    async def exercise() -> bool:
        return await retry_database_insert(object(), ping, record, stopping)

    assert asyncio.run(exercise())
    assert attempts == 2


def test_retry_dlq_publish_retries_same_record_until_success() -> None:
    attempts = 0

    class FlakyProducer:
        async def send_and_wait(
            self,
            topic: str,
            *,
            key: bytes,
            value: bytes,
        ) -> None:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise TimeoutError()

    record = type(
        "Record",
        (),
        {"topic": "pings", "partition": 3, "offset": 21, "key": b"vehicle-1"},
    )()

    async def exercise() -> bool:
        return await retry_dlq_publish(
            FlakyProducer(),
            record,
            b"bad-ping",
            asyncio.Event(),
        )

    assert asyncio.run(exercise())
    assert attempts == 2


def test_retry_dlq_publish_does_not_succeed_when_message_is_too_large(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stopping = asyncio.Event()
    producer = MagicMock()

    async def reject_message(*args: object, **kwargs: object) -> None:
        stopping.set()
        raise MessageSizeTooLargeError("DLQ message is too large")

    producer.send_and_wait = AsyncMock(side_effect=reject_message)
    original_sleep = asyncio.sleep
    monkeypatch.setattr("app.kafka_writer.asyncio.sleep", lambda _: original_sleep(0))

    result = asyncio.run(
        retry_dlq_publish(producer, make_record(b"bad"), b"payload", stopping)
    )
    assert not result
    producer.send_and_wait.assert_awaited_once()


# ---------------------------------------------------------------- batch mode (Stage 7)

from app.kafka_writer import (  # noqa: E402
    batch_offsets,
    retry_batch_insert,
    run_batches,
    save_pings,
    writer_batch_settings,
)


def ping_bytes(vehicle: str, sequence: int) -> bytes:
    return json.dumps(
        {
            "vehicle_id": vehicle,
            "sequence_number": sequence,
            "latitude": 40.7128,
            "longitude": -74.006,
            "speed_kmh": 32.5,
        }
    ).encode()


def batch_record(value: bytes | None, partition: int, offset: int):
    return ConsumerRecord(
        topic="pings",
        partition=partition,
        offset=offset,
        timestamp=0,
        timestamp_type=0,
        key=b"vehicle",
        value=value,
        checksum=None,
        serialized_key_size=7,
        serialized_value_size=len(value) if value is not None else -1,
        headers=[],
    )


def test_batch_settings_default_to_one_at_a_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("WRITER_BATCH_SIZE", raising=False)
    monkeypatch.delenv("WRITER_BATCH_WAIT_MS", raising=False)
    assert writer_batch_settings() == (1, 100)
    monkeypatch.setenv("WRITER_BATCH_SIZE", "500")
    monkeypatch.setenv("WRITER_BATCH_WAIT_MS", "50")
    assert writer_batch_settings() == (500, 50)


@pytest.mark.parametrize(
    ("size", "wait"), [("0", "100"), ("1001", "100"), ("10", "0"), ("10", "10001")]
)
def test_batch_settings_reject_out_of_range(
    monkeypatch: pytest.MonkeyPatch, size: str, wait: str
) -> None:
    monkeypatch.setenv("WRITER_BATCH_SIZE", size)
    monkeypatch.setenv("WRITER_BATCH_WAIT_MS", wait)
    with pytest.raises(ValueError):
        writer_batch_settings()


class FakeConnection:
    def __init__(self, returned_rows: int) -> None:
        self.calls: list[tuple[str, list]] = []
        self.returned_rows = returned_rows

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        return None

    def execute(self, sql: str, parameters: list):
        self.calls.append((sql, parameters))
        result = MagicMock()
        result.fetchall.return_value = [{"id": n} for n in range(self.returned_rows)]
        return result


def test_save_pings_uses_one_insert_and_drops_repeats_in_the_batch() -> None:
    connection = FakeConnection(returned_rows=2)
    pool = MagicMock()
    pool.connection.return_value = connection
    pings = [
        parse_ping(ping_bytes("v-1", 1)),
        parse_ping(ping_bytes("v-1", 1)),
        parse_ping(ping_bytes("v-2", 7)),
    ]

    assert save_pings(pool, pings) == 2
    assert len(connection.calls) == 1
    sql, parameters = connection.calls[0]
    assert sql.count("(%s, %s, %s, %s, %s, %s)") == 2
    assert "ON CONFLICT (vehicle_id, sequence_number)" in sql
    assert "DO NOTHING" in sql
    assert parameters[0:2] == ["v-1", 1]
    assert parameters[6:8] == ["v-2", 7]


def test_save_pings_rejects_missing_sequence_number() -> None:
    ping = parse_ping(ping_bytes("v-1", 1))
    ping.sequence_number = None
    with pytest.raises(ValueError, match="sequence_number"):
        save_pings(MagicMock(), [ping])


def test_batch_offsets_are_next_offset_per_partition() -> None:
    records = [
        batch_record(b"x", 0, 5),
        batch_record(b"x", 0, 6),
        batch_record(b"x", 3, 9),
    ]
    assert batch_offsets(records) == {
        TopicPartition("pings", 0): 7,
        TopicPartition("pings", 3): 10,
    }


def test_batch_stores_then_commits_and_sends_invalid_to_dlq_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stopping = asyncio.Event()
    # Invalid pings sit between valid ones in the same partition: one is not JSON, one
    # is JSON without the required fields. Both go to the DLQ; the valid ones around
    # them are still stored, and the whole batch is committed.
    batch = {
        TopicPartition("pings", 0): [
            batch_record(ping_bytes("v-1", 1), 0, 5),
            batch_record(b"not json", 0, 6),
            batch_record(ping_bytes("v-2", 1), 0, 7),
            batch_record(b'{"vehicle_id": "v-3"}', 0, 8),
            batch_record(ping_bytes("v-4", 1), 0, 9),
        ],
        TopicPartition("pings", 1): [batch_record(ping_bytes("v-5", 1), 1, 9)],
    }
    stored: list[str] = []
    calls = {"getmany": 0}
    events: list[str] = []

    async def getmany(timeout_ms: int, max_records: int):
        calls["getmany"] += 1
        assert max_records == 500
        if calls["getmany"] == 1:
            return batch
        stopping.set()
        return {}

    def fake_save(pool: object, pings: list) -> int:
        events.append(f"insert {len(pings)}")
        stored.extend(ping.vehicle_id for ping in pings)
        return len(pings)

    async def publish(*args, **kwargs) -> None:
        events.append("dlq")

    async def commit(offsets: dict) -> None:
        events.append("commit")
        assert offsets == {
            TopicPartition("pings", 0): 10,
            TopicPartition("pings", 1): 10,
        }

    consumer = MagicMock()
    consumer.getmany = AsyncMock(side_effect=getmany)
    consumer.commit = AsyncMock(side_effect=commit)
    producer = MagicMock()
    producer.send_and_wait = AsyncMock(side_effect=publish)
    monkeypatch.setattr("app.kafka_writer.save_pings", fake_save)

    asyncio.run(run_batches(consumer, producer, object(), stopping, 500, 100))

    assert events == ["dlq", "dlq", "insert 4", "commit"]
    assert sorted(stored) == ["v-1", "v-2", "v-4", "v-5"]
    assert all(call.args == ("pings-dlq",) for call in producer.send_and_wait.await_args_list)


def test_batch_is_not_committed_when_stopping_during_insert_retries(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stopping = asyncio.Event()
    batch = {TopicPartition("pings", 0): [batch_record(ping_bytes("v-1", 1), 0, 5)]}

    async def getmany(timeout_ms: int, max_records: int):
        return batch

    def failing_save(pool: object, pings: list) -> int:
        stopping.set()
        raise RuntimeError("database unavailable")

    original_sleep = asyncio.sleep
    consumer = MagicMock()
    consumer.getmany = AsyncMock(side_effect=getmany)
    consumer.commit = AsyncMock()
    monkeypatch.setattr("app.kafka_writer.save_pings", failing_save)
    monkeypatch.setattr("app.kafka_writer.asyncio.sleep", lambda _: original_sleep(0))

    asyncio.run(run_batches(consumer, MagicMock(), object(), stopping, 10, 100))

    consumer.commit.assert_not_awaited()


def test_retry_batch_insert_retries_the_same_pings_until_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = []
    pings = [parse_ping(ping_bytes("v-1", 1)), parse_ping(ping_bytes("v-1", 2))]

    def flaky_save(pool: object, value: list) -> int:
        attempts.append(list(value))
        if len(attempts) == 1:
            raise RuntimeError("database unavailable")
        return len(value)

    original_sleep = asyncio.sleep
    monkeypatch.setattr("app.kafka_writer.save_pings", flaky_save)
    monkeypatch.setattr("app.kafka_writer.asyncio.sleep", lambda _: original_sleep(0))

    assert asyncio.run(retry_batch_insert(object(), pings, asyncio.Event())) == 2
    assert attempts[0] == attempts[1] == pings


def test_run_writer_uses_batch_mode_only_when_asked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    used = []

    async def fake_batches(consumer, producer, pool, stopping, size, wait_ms) -> None:
        used.append((size, wait_ms))

    consumer = MagicMock()
    consumer.start = AsyncMock()
    consumer.stop = AsyncMock()
    producer = MagicMock()
    producer.start = AsyncMock()
    producer.stop = AsyncMock()
    monkeypatch.setenv("DATABASE_URL", "postgresql://test")
    monkeypatch.setenv("WRITER_BATCH_SIZE", "250")
    monkeypatch.setattr("app.kafka_writer.AIOKafkaProducer", lambda **kwargs: producer)
    monkeypatch.setattr(
        "app.kafka_writer.AIOKafkaConsumer", lambda *args, **kwargs: consumer
    )
    monkeypatch.setattr("app.kafka_writer.ConnectionPool", lambda **kwargs: MagicMock())
    monkeypatch.setattr("app.kafka_writer.initialize_database", lambda pool: None)
    monkeypatch.setattr("app.kafka_writer.run_batches", fake_batches)

    asyncio.run(run_writer())

    assert used == [(250, 100)]
    consumer.__aiter__.assert_not_called()
