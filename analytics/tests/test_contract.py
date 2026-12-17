"""The pings contract: it matches the API's model, the API's real messages satisfy it,
it agrees with the quality rules on the sample, and the compatibility check works."""

from __future__ import annotations

import asyncio
import copy
import json
from pathlib import Path

import duckdb
import httpx
import pytest
from jsonschema import Draft202012Validator

from app.geo import H3_RESOLUTION, location_cell
from app.main import create_app
from app.models import PingCreate
from app.ping_parser import parse_ping
from compatibility import breaking_changes
from compatibility import main as compatibility_cli

CONTRACTS = Path(__file__).resolve().parents[1] / "contracts"
CONTRACT = json.loads((CONTRACTS / "pings.v1.schema.json").read_text(encoding="utf-8"))
VALIDATOR = Draft202012Validator(CONTRACT)
JSON_TYPES = {"string": "string", "integer": "integer", "number": "number"}


def _non_null(spec: dict) -> dict:
    """Pydantic writes `int | None` as anyOf [integer, null]; keep the non-null branch."""
    if "anyOf" in spec:
        branches = [b for b in spec["anyOf"] if b.get("type") != "null"]
        assert len(branches) == 1
        return {**{k: v for k, v in spec.items() if k != "anyOf"}, **branches[0]}
    return spec


def test_contract_is_a_valid_json_schema() -> None:
    Draft202012Validator.check_schema(CONTRACT)


def test_contract_matches_the_api_model() -> None:
    """Drift test: a field added, removed, retyped or re-bounded in PingCreate fails here."""
    model = PingCreate.model_json_schema()
    contract = CONTRACT["properties"]
    api_fields = set(model["properties"])
    # The API adds h3_cell to every Kafka message; everything else comes from PingCreate.
    assert set(contract) == api_fields | {"h3_cell"}
    # model_dump writes every field, and Kafka mode rejects a missing sequence number,
    # so every field is always present.
    assert set(CONTRACT["required"]) == set(contract)

    for name in api_fields:
        api, ours = _non_null(model["properties"][name]), contract[name]
        assert ours["type"] == JSON_TYPES[api["type"]], name
        for keyword in ("minimum", "maximum", "minLength", "maxLength", "format"):
            assert api.get(keyword) == ours.get(keyword), f"{name}.{keyword}"


def test_h3_cell_pattern_matches_the_api_resolution() -> None:
    assert H3_RESOLUTION == 8, "the h3_cell pattern assumes resolution 8"
    cell = location_cell(40.7128, -74.006)
    assert VALIDATOR.is_valid({**_valid_message(), "h3_cell": cell})
    assert not VALIDATOR.is_valid({**_valid_message(), "h3_cell": cell[:-1] + "0"})


class _Producer:
    def __init__(self) -> None:
        self.values: list[bytes] = []

    async def send_and_wait(self, topic: str, *, key: bytes, value: bytes, headers) -> None:
        self.values.append(value)


def _valid_message() -> dict:
    return {
        "vehicle_id": "vehicle-00042",
        "sequence_number": 7,
        "latitude": 40.7128,
        "longitude": -74.006,
        "speed_kmh": 32.5,
        "recorded_at": "2026-12-16T10:00:00Z",
        "h3_cell": "882a107289fffff",
    }


@pytest.mark.parametrize("recorded_at", [None, "2026-12-16T10:00:00.123+05:30"])
def test_api_kafka_messages_satisfy_the_contract(monkeypatch, recorded_at: str | None) -> None:
    """Posts pings to the real API in Kafka mode and validates what it would publish."""
    monkeypatch.setenv("PING_INGESTION_MODE", "kafka")
    app = create_app()
    app.state.kafka_producer = _Producer()
    body = {"vehicle_id": "vehicle-00042", "sequence_number": 7, "latitude": 40.7128,
            "longitude": -74.006, "speed_kmh": 32.5}
    if recorded_at:  # without it, the API fills in the current time
        body["recorded_at"] = recorded_at

    async def post() -> int:
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            return (await client.post("/api/v1/pings", json=body)).status_code

    assert asyncio.run(post()) == 202
    [value] = app.state.kafka_producer.values
    message = json.loads(value)
    assert sorted(e.message for e in VALIDATOR.iter_errors(message)) == []


def test_the_writer_ignores_an_added_optional_field() -> None:
    """Why adding an optional field is compatible: today's consumer reads the new message."""
    ping = parse_ping(json.dumps({**_valid_message(), "heading_degrees": 90}).encode())
    assert ping.sequence_number == 7


def test_contract_and_quality_rules_agree_on_the_sample(build_db: Path, monkeypatch) -> None:
    """Every message dbt accepts satisfies the contract; every message it rejects breaks it."""
    monkeypatch.chdir(build_db.parents[1])  # the staging view reads data/ relative to analytics/
    con = duckdb.connect(str(build_db), read_only=True)
    rows = con.execute(
        "SELECT raw_payload, reject_reason FROM build.stg_raw_pings_checked"
    ).fetchall()
    con.close()
    disagreements, accepted = [], 0
    for payload, reject_reason in rows:
        try:
            satisfies = VALIDATOR.is_valid(json.loads(payload))
        except json.JSONDecodeError:
            satisfies = False
        accepted += reject_reason is None
        if satisfies != (reject_reason is None):
            disagreements.append((payload[:80], reject_reason))
    assert accepted > 200_000 and len(rows) > accepted
    assert disagreements == []


def _changed(edit) -> dict:
    schema = copy.deepcopy(CONTRACT)
    edit(schema)
    return schema


COMPATIBLE = {
    "add an optional field": lambda s: s["properties"].update(heading_degrees={"type": "number"}),
    "edit a description": lambda s: s["properties"]["latitude"].update(description="Degrees north."),
    "no change": lambda s: None,
}
BREAKING = {
    "remove a field": lambda s: (s["properties"].pop("speed_kmh"), s["required"].remove("speed_kmh")),
    "retype a field": lambda s: s["properties"]["sequence_number"].update(type="string"),
    "tighten a bound": lambda s: s["properties"]["speed_kmh"].update(maximum=200),
    "loosen a bound": lambda s: s["properties"]["speed_kmh"].update(maximum=400),
    "add a required field": lambda s: (s["properties"].update(fleet={"type": "string"}),
                                       s["required"].append("fleet")),
    "make a field optional": lambda s: s["required"].remove("h3_cell"),
    "forbid extra fields": lambda s: s.update(additionalProperties=False),
}


@pytest.mark.parametrize("name", COMPATIBLE)
def test_compatible_changes_pass(name: str) -> None:
    assert breaking_changes(CONTRACT, _changed(COMPATIBLE[name])) == []


@pytest.mark.parametrize("name", BREAKING)
def test_breaking_changes_fail(name: str) -> None:
    assert breaking_changes(CONTRACT, _changed(BREAKING[name])) != []


@pytest.mark.parametrize(("example", "exit_code"), [
    ("compatible-add-optional-field", 0),
    ("breaking-remove-field", 1),
    ("breaking-retype-field", 1),
])
def test_example_files(example: str, exit_code: int) -> None:
    old = str(CONTRACTS / "pings.v1.schema.json")
    new = str(CONTRACTS / "examples" / f"{example}.schema.json")
    assert compatibility_cli([old, new]) == exit_code
