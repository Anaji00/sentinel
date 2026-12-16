---
trigger: glob
globs: "shared/models/**, shared/kafka/**"
description: "Atomic Kafka producer/consumer Pydantic pairing, static model-reference checks, and contract test requirements."
---

# Kafka & Schema Contract Rules

1. **Atomic producer/consumer updates.** Any change to a Pydantic model in `shared/models/`, a service-local topic payload, an enum member, or a `Topics` constant in `shared/kafka/` must update every producer *and* every consumer in the same change.
   - Locate both sides first:
     `Get-ChildItem services,shared -Recurse -Filter *.py | Select-String "Topics\.<NAME>"`
2. **Persist before publish.** Never publish a Kafka message referencing a database row (`correlation_id`, `scenario_id`, order/alert ID) until that row is committed. Consumers must verify the row exists before running expensive inference or downstream writes.
3. **Static model-reference sweep.** After any edit under `shared/models/` or `shared/kafka/`, run:
   `$env:PYTHONPATH = "."; python scripts/check_model_refs.py`
   This catches dangling enum members and aliased payload fields (e.g. `sec = e.security_data; sec.severity`) that only fail on specific runtime paths.
4. **Contract test suites.** Run the relevant contract suites whenever schemas, topics, or Kafka serialization change (also enforced by the Stop gate):
   - `tests/test_kafka_topics_are_used.py`
   - `tests/test_telemetry_topic_shapes.py`
   - `tests/test_agent_data_contracts.py`
   - `tests/test_correlation_payload_sanity.py`
   - `tests/test_correlation_topic_routing.py`
   - `tests/test_payload_field_semantics.py`
   - `tests/test_event_type_producers.py`
   - `tests/test_contracts_and_interlocks.py`
5. **Backward-safe defaults & strict boundaries.** Use explicit Pydantic models at Kafka boundaries with typed defaults for optional new fields so in-flight messages do not poison consumers or silently drop into `dead.letter`. Count any rejected/dropped payload with `dropped(...)` from `shared/utils/quiet_failures.py`.
