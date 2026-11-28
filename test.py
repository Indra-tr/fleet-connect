"""Tests for the fleet telemetry normalization transform (Stage 1).

Run with::

    pytest test.py -v

The normalization tests have no third-party dependencies. The Kafka-facing
tests are skipped automatically when ``aiokafka`` is not installed.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest

from normalizer import (
    CARRY_THROUGH_FIELDS,
    DROPPED_FIELDS,
    OUTPUT_FIELDS,
    normalize_event,
)

try:  # aiokafka is only required by the Kafka-facing tests
    import transform as transform_module
except ImportError:  # pragma: no cover - exercised only without aiokafka
    transform_module = None

requires_aiokafka = pytest.mark.skipif(
    transform_module is None, reason="aiokafka is not installed"
)

if transform_module is not None:  # pragma: no branch
    from aiokafka.errors import KafkaError


# --------------------------------------------------------------------------- #
# Fixtures / samples
# --------------------------------------------------------------------------- #

RAW_SAMPLE = {
    "schema_version": "1.0",
    "event_type": "fleet_telemetry",
    "asset_id": "TRUCK_004",
    "asset_type": "heavy_vehicle",
    "device_id": "TCU_004",
    "make_model": "Tata Signa 4825",
    "timestamp": "2026-11-28T06:50:34.804Z",
    "speed_kmh": 77.61,
    "heading_deg": 145.7,
    "altitude_m": 912.4,
    "engine_rpm": 1910,
    "engine_temp_c": 93.44,
    "coolant_temp_c": 88.21,
    "throttle_position_pct": 44.87,
    "fuel_level_pct": 42,
    "fuel_consumption_lph": 8.88,
    "odometer_km": 100758.07,
    "trip_distance_km": 124.568,
    "ignition_on": True,
    "battery_voltage": 13.85,
    "ambient_temp_c": 31.5,
    "tyre_pressure_front_psi": 98.3,
    "tyre_pressure_rear_psi": 102.44,
    "gps": {"latitude": 18.530119, "longitude": 73.855202, "accuracy_m": 4.85},
}

EXPECTED_SAMPLE = {
    "vehicle_id": "TRUCK_004",
    "event_ts": "2026-11-28T06:50:34.804Z",
    "latitude": 18.530119,
    "longitude": 73.855202,
    "speed_kph": 77.61,
    "heading_deg": 145.7,
    "accuracy_m": 4.85,
    "fuel_level_pct": 42,
    "ignition_on": True,
    "engine_temp_c": 93.44,
    "odometer_km": 100758.07,
    "device_id": "TCU_004",
    "make_model": "Tata Signa 4825",
    "asset_type": "heavy_vehicle",
    "event_type": "fleet_telemetry",
    "schema_version": "1.0",
}

BASE_ENV = {
    "KAFKA_BROKER_URL": "localhost:9092",
    "KAFKA_SASL_USERNAME": "svc-fleet",
    "KAFKA_SASL_PASSWORD": "s3cret",
    "INPUT_TOPIC": "nova_fleet.raw",
    "OUTPUT_TOPIC": "nova_fleet.assessed",
    "CONSUMER_GROUP_ID": "fleet-telemetry-normalizer",
}


def make_settings(**overrides):
    """Build Settings from BASE_ENV plus overrides."""
    return transform_module.load_settings({**BASE_ENV, **overrides})


def make_message(payload, topic="nova_fleet.raw", partition=0, offset=1):
    value = payload if isinstance(payload, (bytes, bytearray)) else json.dumps(payload).encode()
    return SimpleNamespace(topic=topic, partition=partition, offset=offset, value=value)


# --------------------------------------------------------------------------- #
# normalize_event - happy path
# --------------------------------------------------------------------------- #


def test_normalize_event_matches_plan_example():
    """The plan's worked example maps exactly onto the expected output."""
    assert normalize_event(RAW_SAMPLE) == EXPECTED_SAMPLE


def test_normalize_event_preserves_output_key_order():
    """The normalized contract keeps a stable key order."""
    assert list(normalize_event(RAW_SAMPLE)) == list(OUTPUT_FIELDS)


def test_normalize_event_maps_asset_id_to_vehicle_id():
    assert normalize_event(RAW_SAMPLE)["vehicle_id"] == "TRUCK_004"


def test_normalize_event_preserves_timestamp_exactly():
    """ISO-8601 value is copied verbatim, milliseconds and Z suffix included."""
    assert normalize_event(RAW_SAMPLE)["event_ts"] == "2026-11-28T06:50:34.804Z"


def test_normalize_event_flattens_gps_object():
    result = normalize_event(RAW_SAMPLE)
    assert result["latitude"] == 18.530119
    assert result["longitude"] == 73.855202
    assert result["accuracy_m"] == 4.85
    assert "gps" not in result


def test_normalize_event_renames_speed_without_unit_conversion():
    """speed_kmh -> speed_kph is a pure rename; the value is untouched."""
    assert normalize_event(RAW_SAMPLE)["speed_kph"] == RAW_SAMPLE["speed_kmh"] == 77.61


def test_normalize_event_carries_through_unchanged_fields():
    result = normalize_event(RAW_SAMPLE)
    for field in CARRY_THROUGH_FIELDS:
        assert result[field] == RAW_SAMPLE[field], field


def test_normalize_event_drops_unmapped_fields():
    result = normalize_event(RAW_SAMPLE)
    for field in DROPPED_FIELDS:
        assert field not in result, field


def test_normalize_event_preserves_coordinate_precision():
    raw = {**RAW_SAMPLE, "gps": {"latitude": 18.530119123456789, "longitude": -73.855202987654321}}
    result = normalize_event(raw)
    assert result["latitude"] == 18.530119123456789
    assert result["longitude"] == -73.855202987654321


def test_normalize_event_accepts_integer_coordinates():
    raw = {**RAW_SAMPLE, "gps": {"latitude": 18, "longitude": 73}}
    result = normalize_event(raw)
    assert result["latitude"] == 18
    assert result["longitude"] == 73


def test_normalize_event_accepts_zero_coordinates():
    """0.0 is a valid coordinate and must not be treated as missing."""
    raw = {**RAW_SAMPLE, "gps": {"latitude": 0.0, "longitude": 0.0}}
    result = normalize_event(raw)
    assert result is not None
    assert result["latitude"] == 0.0
    assert result["longitude"] == 0.0


def test_normalize_event_omits_absent_optional_fields_as_none():
    raw = {"asset_id": "TRUCK_009", "gps": {"latitude": 1.0, "longitude": 2.0}}
    result = normalize_event(raw)
    assert result is not None
    assert result["event_ts"] is None
    assert result["speed_kph"] is None
    assert result["accuracy_m"] is None
    assert result["device_id"] is None


def test_normalize_event_coerces_numeric_asset_id():
    raw = {**RAW_SAMPLE, "asset_id": 4004}
    assert normalize_event(raw)["vehicle_id"] == "4004"


# --------------------------------------------------------------------------- #
# normalize_event - rejection cases
# --------------------------------------------------------------------------- #


@pytest.mark.parametrize("payload", [None, [], "not-an-object", 42, 3.5, True])
def test_normalize_event_rejects_non_object_payloads(payload):
    assert normalize_event(payload) is None


@pytest.mark.parametrize("asset_id", [None, "", "   ", [], {}, True, False])
def test_normalize_event_rejects_missing_or_empty_asset_id(asset_id):
    raw = {**RAW_SAMPLE, "asset_id": asset_id}
    assert normalize_event(raw) is None


def test_normalize_event_rejects_missing_asset_id_key():
    raw = {k: v for k, v in RAW_SAMPLE.items() if k != "asset_id"}
    assert normalize_event(raw) is None


@pytest.mark.parametrize("gps", [None, "18.5,73.8", [], 42])
def test_normalize_event_rejects_non_object_gps(gps):
    assert normalize_event({**RAW_SAMPLE, "gps": gps}) is None


def test_normalize_event_rejects_missing_gps_key():
    raw = {k: v for k, v in RAW_SAMPLE.items() if k != "gps"}
    assert normalize_event(raw) is None


@pytest.mark.parametrize("latitude", [None, "18.53", "", [], {}, True, False])
def test_normalize_event_rejects_non_numeric_latitude(latitude):
    raw = {**RAW_SAMPLE, "gps": {"latitude": latitude, "longitude": 73.855202}}
    assert normalize_event(raw) is None


@pytest.mark.parametrize("longitude", [None, "73.85", "", [], {}, True, False])
def test_normalize_event_rejects_non_numeric_longitude(longitude):
    raw = {**RAW_SAMPLE, "gps": {"latitude": 18.530119, "longitude": longitude}}
    assert normalize_event(raw) is None


def test_normalize_event_rejects_missing_latitude():
    raw = {**RAW_SAMPLE, "gps": {"longitude": 73.855202}}
    assert normalize_event(raw) is None


def test_normalize_event_rejects_missing_longitude():
    raw = {**RAW_SAMPLE, "gps": {"latitude": 18.530119}}
    assert normalize_event(raw) is None


def test_normalize_event_does_not_mutate_input():
    raw = json.loads(json.dumps(RAW_SAMPLE))
    snapshot = json.loads(json.dumps(raw))
    normalize_event(raw)
    assert raw == snapshot


# --------------------------------------------------------------------------- #
# Settings
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_load_settings_uses_defaults():
    settings = make_settings()
    assert settings.input_topic == "nova_fleet.raw"
    assert settings.output_topic == "nova_fleet.assessed"
    assert settings.security_protocol == "SASL_PLAINTEXT"
    assert settings.sasl_mechanism == "SCRAM-SHA-512"
    assert settings.enable_auto_commit is False
    assert settings.commit_batch_size == 100
    assert settings.health_check_port == 8080
    assert settings.log_level == "INFO"


@requires_aiokafka
@pytest.mark.parametrize(
    "missing",
    ["KAFKA_BROKER_URL", "INPUT_TOPIC", "OUTPUT_TOPIC", "CONSUMER_GROUP_ID"],
)
def test_load_settings_fails_fast_on_missing_required(missing):
    env = {k: v for k, v in BASE_ENV.items() if k != missing}
    with pytest.raises(transform_module.ConfigError, match=missing):
        transform_module.load_settings(env)


@requires_aiokafka
@pytest.mark.parametrize("missing", ["KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD"])
def test_load_settings_requires_sasl_credentials_for_sasl_protocol(missing):
    env = {k: v for k, v in BASE_ENV.items() if k != missing}
    with pytest.raises(transform_module.ConfigError, match=missing):
        transform_module.load_settings(env)


@requires_aiokafka
def test_load_settings_allows_plaintext_without_sasl_credentials():
    env = {
        "KAFKA_BROKER_URL": "localhost:9092",
        "KAFKA_SECURITY_PROTOCOL": "PLAINTEXT",
        "INPUT_TOPIC": "nova_fleet.raw",
        "OUTPUT_TOPIC": "nova_fleet.assessed",
        "CONSUMER_GROUP_ID": "g",
    }
    settings = transform_module.load_settings(env)
    assert settings.sasl_username == ""
    assert settings.sasl_password == ""


@requires_aiokafka
@pytest.mark.parametrize("raw,expected", [("true", True), ("1", True), ("YES", True), ("off", False), ("0", False)])
def test_load_settings_parses_booleans(raw, expected):
    assert make_settings(ENABLE_AUTO_COMMIT=raw).enable_auto_commit is expected


@requires_aiokafka
def test_load_settings_rejects_invalid_boolean():
    with pytest.raises(transform_module.ConfigError, match="ENABLE_AUTO_COMMIT"):
        make_settings(ENABLE_AUTO_COMMIT="maybe")


@requires_aiokafka
def test_load_settings_rejects_invalid_integer():
    with pytest.raises(transform_module.ConfigError, match="COMMIT_BATCH_SIZE"):
        make_settings(COMMIT_BATCH_SIZE="many")


@requires_aiokafka
def test_load_settings_rejects_invalid_float():
    with pytest.raises(transform_module.ConfigError, match="RETRY_BACKOFF_SECONDS"):
        make_settings(RETRY_BACKOFF_SECONDS="fast")


@requires_aiokafka
@pytest.mark.parametrize("port", ["0", "70000", "-1"])
def test_load_settings_rejects_out_of_range_port(port):
    with pytest.raises(transform_module.ConfigError, match="HEALTH_CHECK_PORT"):
        make_settings(HEALTH_CHECK_PORT=port)


@requires_aiokafka
def test_load_settings_rejects_zero_retries():
    with pytest.raises(transform_module.ConfigError, match="PRODUCER_RETRIES"):
        make_settings(PRODUCER_RETRIES="0")


# --------------------------------------------------------------------------- #
# Kafka client wiring
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_consumer_kwargs_include_sasl_when_configured():
    kwargs = transform_module.FleetTelemetryTransform(make_settings())._consumer_kwargs()
    assert kwargs["bootstrap_servers"] == "localhost:9092"
    assert kwargs["group_id"] == "fleet-telemetry-normalizer"
    assert kwargs["enable_auto_commit"] is False
    assert kwargs["sasl_mechanism"] == "SCRAM-SHA-512"
    assert kwargs["sasl_plain_username"] == "svc-fleet"
    assert kwargs["sasl_plain_password"] == "s3cret"


@requires_aiokafka
def test_consumer_kwargs_omit_sasl_for_plaintext():
    settings = make_settings(KAFKA_SECURITY_PROTOCOL="PLAINTEXT")
    kwargs = transform_module.FleetTelemetryTransform(settings)._consumer_kwargs()
    assert "sasl_mechanism" not in kwargs
    assert "sasl_plain_username" not in kwargs


@requires_aiokafka
def test_producer_kwargs_never_include_group_id():
    kwargs = transform_module.FleetTelemetryTransform(make_settings())._producer_kwargs()
    assert "group_id" not in kwargs
    assert kwargs["security_protocol"] == "SASL_PLAINTEXT"


# --------------------------------------------------------------------------- #
# Message decoding
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_decode_parses_json_bytes():
    message = make_message(RAW_SAMPLE)
    assert transform_module.FleetTelemetryTransform._decode(message) == RAW_SAMPLE


@requires_aiokafka
def test_decode_parses_json_string():
    message = SimpleNamespace(value=json.dumps(RAW_SAMPLE))
    assert transform_module.FleetTelemetryTransform._decode(message) == RAW_SAMPLE


@requires_aiokafka
@pytest.mark.parametrize("value", [None, b"", b"{not json", b"\xff\xfe", 12345])
def test_decode_returns_none_for_unusable_values(value):
    assert transform_module.FleetTelemetryTransform._decode(SimpleNamespace(value=value)) is None


# --------------------------------------------------------------------------- #
# Message handling
# --------------------------------------------------------------------------- #


class FakeProducer:
    def __init__(self, failures=0):
        self.sent = []
        self.failures = failures
        self.started = False
        self.stopped = False

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    async def send_and_wait(self, topic, key=None, value=None):
        if self.failures > 0:
            self.failures -= 1
            raise KafkaError("simulated broker failure")
        self.sent.append((topic, key, value))


class FakeConsumer:
    def __init__(self, batches=None, on_empty=None):
        self.batches = batches or {}
        self.on_empty = on_empty
        self.calls = 0
        self.commits = 0
        self.started = False
        self.stopped = False

    async def start(self):
        self.started = True

    async def stop(self):
        self.stopped = True

    async def commit(self):
        self.commits += 1

    async def getmany(self, timeout_ms=0, max_records=0):
        self.calls += 1
        if self.calls == 1:
            return self.batches
        if self.on_empty is not None:
            self.on_empty()
        return {}


def build_transform(consumer, producer, **overrides):
    transform = transform_module.FleetTelemetryTransform(make_settings(**overrides))
    transform._consumer = consumer
    transform._producer = producer
    transform._ready = True
    return transform


@requires_aiokafka
def test_handle_message_publishes_normalized_event():
    producer = FakeProducer()
    transform = build_transform(FakeConsumer(), producer)

    asyncio.run(transform._handle_message(make_message(RAW_SAMPLE)))

    assert len(producer.sent) == 1
    topic, key, value = producer.sent[0]
    assert topic == "nova_fleet.assessed"
    assert key == b"TRUCK_004"
    assert json.loads(value) == EXPECTED_SAMPLE
    assert transform.stats == {"processed": 1, "skipped": 0, "failed": 0}


@requires_aiokafka
def test_handle_message_skips_invalid_event_without_publishing():
    producer = FakeProducer()
    transform = build_transform(FakeConsumer(), producer)
    invalid = {k: v for k, v in RAW_SAMPLE.items() if k != "asset_id"}

    asyncio.run(transform._handle_message(make_message(invalid)))

    assert producer.sent == []
    assert transform.stats == {"processed": 0, "skipped": 1, "failed": 0}


@requires_aiokafka
def test_handle_message_skips_undecodable_payload():
    producer = FakeProducer()
    transform = build_transform(FakeConsumer(), producer)

    asyncio.run(transform._handle_message(make_message(b"not-json")))

    assert producer.sent == []
    assert transform.stats["skipped"] == 1


@requires_aiokafka
def test_handle_message_skips_event_with_non_numeric_gps():
    producer = FakeProducer()
    transform = build_transform(FakeConsumer(), producer)
    invalid = {**RAW_SAMPLE, "gps": {"latitude": "18.53", "longitude": 73.85}}

    asyncio.run(transform._handle_message(make_message(invalid)))

    assert producer.sent == []
    assert transform.stats["skipped"] == 1


@requires_aiokafka
def test_handle_message_counts_pending_commit():
    transform = build_transform(FakeConsumer(), FakeProducer())
    asyncio.run(transform._handle_message(make_message(RAW_SAMPLE)))
    assert transform._pending_commit == 1


# --------------------------------------------------------------------------- #
# Publish retry behaviour
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_publish_retries_then_succeeds():
    producer = FakeProducer(failures=2)
    transform = build_transform(FakeConsumer(), producer, PRODUCER_RETRIES="3", RETRY_BACKOFF_SECONDS="0")

    asyncio.run(transform._publish("TRUCK_004", EXPECTED_SAMPLE))

    assert len(producer.sent) == 1
    assert transform.stats["failed"] == 0


@requires_aiokafka
def test_publish_raises_after_exhausting_retries():
    producer = FakeProducer(failures=10)
    transform = build_transform(FakeConsumer(), producer, PRODUCER_RETRIES="2", RETRY_BACKOFF_SECONDS="0")

    with pytest.raises(transform_module.PublishError):
        asyncio.run(transform._publish("TRUCK_004", EXPECTED_SAMPLE))

    assert producer.sent == []
    assert transform.stats["failed"] == 1


@requires_aiokafka
def test_publish_uses_vehicle_id_as_message_key():
    producer = FakeProducer()
    transform = build_transform(FakeConsumer(), producer)

    asyncio.run(transform._publish("TRUCK_007", EXPECTED_SAMPLE))

    assert producer.sent[0][1] == b"TRUCK_007"


# --------------------------------------------------------------------------- #
# Offset commit behaviour
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_maybe_commit_commits_when_batch_size_reached():
    consumer = FakeConsumer()
    transform = build_transform(consumer, FakeProducer(), COMMIT_BATCH_SIZE="2")
    transform._pending_commit = 2

    asyncio.run(transform._maybe_commit())

    assert consumer.commits == 1
    assert transform._pending_commit == 0


@requires_aiokafka
def test_maybe_commit_commits_when_interval_elapsed():
    consumer = FakeConsumer()
    transform = build_transform(consumer, FakeProducer(), COMMIT_INTERVAL_SECONDS="0")
    transform._pending_commit = 1
    transform._last_commit = 0.0

    asyncio.run(transform._maybe_commit())

    assert consumer.commits == 1


@requires_aiokafka
def test_maybe_commit_skips_when_nothing_pending():
    consumer = FakeConsumer()
    transform = build_transform(consumer, FakeProducer())

    asyncio.run(transform._maybe_commit())

    assert consumer.commits == 0


@requires_aiokafka
def test_maybe_commit_skips_when_auto_commit_enabled():
    consumer = FakeConsumer()
    transform = build_transform(consumer, FakeProducer(), ENABLE_AUTO_COMMIT="true")
    transform._pending_commit = 1000

    asyncio.run(transform._maybe_commit())

    assert consumer.commits == 0


# --------------------------------------------------------------------------- #
# Run loop / lifecycle
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_run_processes_batch_then_stops_cleanly(monkeypatch):
    producer = FakeProducer()
    consumer = FakeConsumer()
    transform = transform_module.FleetTelemetryTransform(make_settings())
    consumer.batches = {("nova_fleet.raw", 0): [make_message(RAW_SAMPLE)]}
    consumer.on_empty = transform.request_stop

    monkeypatch.setattr(transform_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    monkeypatch.setattr(transform_module, "AIOKafkaProducer", lambda *a, **k: producer)

    asyncio.run(transform.run())

    assert consumer.started and consumer.stopped
    assert producer.started and producer.stopped
    assert len(producer.sent) == 1
    assert transform.stats["processed"] == 1
    assert consumer.commits >= 1
    assert transform.is_ready is False


@requires_aiokafka
def test_run_skips_bad_records_and_keeps_going(monkeypatch):
    producer = FakeProducer()
    consumer = FakeConsumer()
    transform = transform_module.FleetTelemetryTransform(make_settings())
    consumer.batches = {
        ("nova_fleet.raw", 0): [
            make_message(b"garbage"),
            make_message({**RAW_SAMPLE, "asset_id": ""}),
            make_message(RAW_SAMPLE),
        ]
    }
    consumer.on_empty = transform.request_stop

    monkeypatch.setattr(transform_module, "AIOKafkaConsumer", lambda *a, **k: consumer)
    monkeypatch.setattr(transform_module, "AIOKafkaProducer", lambda *a, **k: producer)

    asyncio.run(transform.run())

    assert len(producer.sent) == 1
    assert transform.stats == {"processed": 1, "skipped": 2, "failed": 0}


@requires_aiokafka
def test_stop_commits_and_closes_clients():
    consumer = FakeConsumer()
    producer = FakeProducer()
    transform = build_transform(consumer, producer)

    asyncio.run(transform.stop())

    assert consumer.commits == 1
    assert consumer.stopped and producer.stopped
    assert transform._consumer is None and transform._producer is None


@requires_aiokafka
def test_stop_is_idempotent():
    consumer = FakeConsumer()
    producer = FakeProducer()
    transform = build_transform(consumer, producer)

    asyncio.run(transform.stop())
    asyncio.run(transform.stop())

    assert consumer.commits == 1


@requires_aiokafka
def test_request_stop_marks_not_ready():
    transform = build_transform(FakeConsumer(), FakeProducer())
    assert transform.is_ready is True
    transform.request_stop()
    assert transform.is_ready is False


# --------------------------------------------------------------------------- #
# Health server
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_health_route_reports_ok():
    transform = build_transform(FakeConsumer(), FakeProducer())
    status, body = transform_module.HealthServer("127.0.0.1", 0, transform).route("/healthz")
    assert status == 200
    assert body["status"] == "ok"


@requires_aiokafka
def test_health_route_reports_ready_with_stats():
    transform = build_transform(FakeConsumer(), FakeProducer())
    status, body = transform_module.HealthServer("127.0.0.1", 0, transform).route("/readyz")
    assert status == 200
    assert body["status"] == "ready"
    assert body["processed"] == 0


@requires_aiokafka
def test_health_route_reports_not_ready_after_stop():
    transform = build_transform(FakeConsumer(), FakeProducer())
    transform.request_stop()
    status, body = transform_module.HealthServer("127.0.0.1", 0, transform).route("/readyz")
    assert status == 503
    assert body["status"] == "not_ready"


@requires_aiokafka
def test_health_route_returns_404_for_unknown_path():
    transform = build_transform(FakeConsumer(), FakeProducer())
    status, _ = transform_module.HealthServer("127.0.0.1", 0, transform).route("/nope")
    assert status == 404


@requires_aiokafka
def test_health_route_ignores_query_string():
    transform = build_transform(FakeConsumer(), FakeProducer())
    status, _ = transform_module.HealthServer("127.0.0.1", 0, transform).route("/healthz?probe=1")
    assert status == 200


@requires_aiokafka
def test_health_server_serves_http_requests():
    async def scenario():
        transform = build_transform(FakeConsumer(), FakeProducer())
        server = transform_module.HealthServer("127.0.0.1", 0, transform)
        await server.start()
        port = server._server.sockets[0].getsockname()[1]
        try:
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            writer.write(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\n\r\n")
            await writer.drain()
            response = await reader.read()
            writer.close()
            await writer.wait_closed()
            return response
        finally:
            await server.stop()

    response = asyncio.run(scenario())
    assert b"200 OK" in response
    assert b'"status": "ok"' in response


@requires_aiokafka
def test_health_server_stop_is_idempotent():
    async def scenario():
        transform = build_transform(FakeConsumer(), FakeProducer())
        server = transform_module.HealthServer("127.0.0.1", 0, transform)
        await server.start()
        await server.stop()
        await server.stop()

    asyncio.run(scenario())


# --------------------------------------------------------------------------- #
# Structured logging
# --------------------------------------------------------------------------- #


@requires_aiokafka
def test_json_formatter_emits_structured_payload():
    import logging

    record = logging.LogRecord(
        name="fleet_telemetry_transform",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="hello %s",
        args=("world",),
        exc_info=None,
    )
    record.context = {"vehicle_id": "TRUCK_004"}

    payload = json.loads(transform_module.JsonFormatter().format(record))

    assert payload["level"] == "INFO"
    assert payload["message"] == "hello world"
    assert payload["vehicle_id"] == "TRUCK_004"
    assert payload["service"] == "fleet-telemetry-transform"
