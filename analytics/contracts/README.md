# Data contract: the `pings` topic

[pings.v1.schema.json](pings.v1.schema.json) defines the message the API publishes to Kafka for each accepted ping. The message is `PingCreate` as JSON plus the `h3_cell` the API adds ([app/main.py](../../app/main.py)), keyed by vehicle ID. The writer ([app/kafka_writer.py](../../app/kafka_writer.py)), the live statistics job and the lake archive all read it.

## Why JSON Schema, not Avro

The message on the wire is already JSON, and the API's and writer's formats must not change. JSON Schema describes those bytes exactly as they are. Avro (or Protobuf) would only pay off with a binary encoding: smaller messages and schema IDs in each message. Adopting either would change what the API sends and what the writer and Spark parse. JSON Schema also expresses the API's rules directly (string lengths, numeric bounds, the time-zone requirement, the H3 cell pattern). Avro types can't express those, so they would need a second validation layer anyway.

If the topic ever moves to a binary format for size or speed, the contract would move to Avro alongside it. The compatibility rules below carry over.

## What is checked, and where

| Check | Where | Catches |
|---|---|---|
| Drift: the contract matches `PingCreate` (names, types, bounds, required fields) | [test_contract.py](../tests/test_contract.py) | Someone changes the API model and forgets the contract, or the reverse |
| The API's real Kafka-mode message satisfies the contract | test_contract.py, through the real API with a fake producer | The API adds, renames or reformats a field |
| The contract and the dbt quality rules agree on every sample message | test_contract.py | The contract and the warehouse disagree about what a valid ping is |
| Compatibility of a new contract version | [compatibility.py](compatibility.py), CI `analytics` job | A breaking change merged without a new topic or version |

### Compatibility rules

Producers and consumers are upgraded one at a time, so both directions must keep working. Consumers already ignore fields they don't know; the writer validates with `PingCreate`, which ignores extra fields, and a test checks that.

- **Compatible:** adding an optional property; editing descriptions or titles.
- **Breaking:**
  - removing a property, or changing its type, format, bounds, length, pattern or allowed values;
  - adding a required property, or making a property required or optional;
  - forbidding extra properties.

Loosening a bound counts as breaking too, because old consumers would reject the newly allowed values.

```
python analytics/contracts/compatibility.py analytics/contracts/pings.v1.schema.json analytics/contracts/examples/compatible-add-optional-field.schema.json
COMPATIBLE: ... (adds optional: heading_degrees)

python analytics/contracts/compatibility.py analytics/contracts/pings.v1.schema.json analytics/contracts/examples/breaking-retype-field.schema.json
BREAKING: ...
  - speed_kmh: type changed: 'number' -> 'string'
```

A breaking change needs a new contract version on a new topic (for example `pings.v2`), with both topics running until every consumer has moved.

## Proposal: enforcing the contract at runtime (not implemented)

Today the contract is enforced at build time (CI) and, in effect, at runtime by the Pydantic model:

- the API validates every request with `PingCreate` before publishing;
- the writer validates every message with the same model and sends invalid ones to `pings-dlq`.

What's missing at runtime is a check that the messages match *this* file, and a way to block an incompatible producer before it publishes. There are two options.

### Option A: a schema registry on EKS

Run Confluent Schema Registry or Apicurio Registry next to Strimzi. Producers register the schema, and the registry refuses incompatible versions, with compatibility mode `FULL_TRANSITIVE` matching the rules above.

- **For:**
  - enforcement happens where the data is produced, for every producer (including future ones);
  - one place to discover topics' schemas.
- **Against:**
  - Confluent's serializers prefix each message with 5 bytes (a magic byte and a schema ID). That's a wire-format change: the writer, the Spark jobs and the archive would all need to change. Apicurio can carry the ID in a Kafka header instead, which avoids this but is less widely supported.
  - It's another stateful, highly available service to run, secure and monitor (it stores schemas in a Kafka topic). It's also another failure point on the ingest path, unless clients cache schemas.
  - It only checks what producers declare. A producer can still send bytes that don't match, so consumers need validation anyway.

### Option B: validate against the contract file in the API and the writer

Load `pings.v1.schema.json` in both services:

- the API checks each outgoing message before `send_and_wait`, returning 500 and incrementing a metric if its own message breaks the contract (a bug, never a client error);
- the writer checks each incoming message, sending failures to `pings-dlq` with the reason, as it already does for `PingCreate` failures;
- both could stamp a `contract: pings.v1` Kafka header, so mixed versions are visible during a migration. A header isn't part of the message value.

- **For:**
  - no new infrastructure, and no wire-format change;
  - reuses the dead-letter path that already exists;
  - the CI drift and compatibility checks keep the file, the model and the consumers in step.
- **Against:**
  - each service has to ship the file and the check, so a new producer could skip it;
  - JSON Schema validation costs CPU on the hot path. That needs measuring at the 1,000 pings/s the API handled on EKS with 4 pods, and sampling is possible if it shows up;
  - there's no central refusal of an incompatible producer. CI is the gate.

### Recommendation

Do **B now**: keep the CI gate (already in place) and add contract validation in the API and writer. It's small, it changes no formats, and it closes the runtime gap for the producers this repository owns.

Adopt **A** when there's more than one team producing to the cluster, or when the topic moves to a binary format. At that point a registry's central refusal and discovery are worth the extra service. Choose a registry that keeps the schema ID out of the message value, or plan the consumer changes with it.
