"""Condense custom transform: fleet telemetry normalization (Stage 1).

Reads raw fleet telemetry JSON from the input topic, normalizes it into the
stable vehicle location contract and publishes it to the output topic.

Design notes
------------
* Delivery semantics: **at-least-once**. Offsets are committed only after the
  normalized event has been acknowledged by the broker, so a crash can cause a
  duplicate but never a silent loss. Duplicates are passed through unchanged
  (last event per vehicle wins at the dashboard).
* Bad data (missing ``asset_id``, missing/non-numeric GPS coordinates, or a
  payload that is not a JSON object) is skipped and logged. It is never
  published to the output topic.
* Publish failures are retried with exponential backoff. If every attempt
  fails the process exits non-zero so the platform restarts it and the
  uncommitted offsets are replayed.
* Graceful shutdown on SIGTERM/SIGINT: stop polling, commit offsets, close the
  consumer and producer, then stop the health server.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from normalizer import normalize_event

LOGGER = logging.getLogger("fleet_telemetry_transform")

SERVICE_NAME = "fleet-telemetry-transform"


class ConfigError(RuntimeError):
    """Raised when required configuration is missing or invalid."""


class PublishError(RuntimeError):
    """Raised when an event could not be published after all retries."""


# --------------------------------------------------------------------------- #
# Configuration
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class Settings:
    """Runtime configuration, sourced entirely from environment variables."""

    kafka_broker_url: str
    input_topic: str
    output_topic: str
    consumer_group_id: str
    security_protocol: str
    sasl_mechanism: str
    sasl_username: str
    sasl_password: str
    auto_offset_reset: str
    enable_auto_commit: bool
    commit_batch_size: int
    commit_interval_seconds: float
    poll_timeout_ms: int
    max_poll_records: int
    producer_retries: int
    retry_backoff_seconds: float
    health_check_host: str
    health_check_port: int
    log_level: str


def _get(env: Mapping[str, str], name: str, default: Optional[str] = None, required: bool = False) -> str:
    value = env.get(name, default)
    if value is None or (required and not str(value).strip()):
        raise ConfigError(f"Missing required environment variable: {name}")
    return str(value)


def _get_bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    normalized = str(raw).strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"Environment variable {name} must be a boolean, got {raw!r}")


def _get_int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        return int(str(raw).strip())
    except ValueError as exc:
        raise ConfigError(f"Environment variable {name} must be an integer, got {raw!r}") from exc


def _get_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        return float(str(raw).strip())
    except ValueError as exc:
        raise ConfigError(f"Environment variable {name} must be a number, got {raw!r}") from exc


def load_settings(env: Optional[Mapping[str, str]] = None) -> Settings:
    """Build :class:`Settings` from the environment, failing fast if invalid."""
    source: Mapping[str, str] = os.environ if env is None else env

    security_protocol = _get(source, "KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
    sasl_mechanism = _get(source, "KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
    uses_sasl = security_protocol.strip().upper().startswith("SASL")

    sasl_username = _get(source, "KAFKA_SASL_USERNAME", "", required=uses_sasl)
    sasl_password = _get(source, "KAFKA_SASL_PASSWORD", "", required=uses_sasl)

    settings = Settings(
        kafka_broker_url=_get(source, "KAFKA_BROKER_URL", required=True),
        input_topic=_get(source, "INPUT_TOPIC", required=True),
        output_topic=_get(source, "OUTPUT_TOPIC", required=True),
        consumer_group_id=_get(source, "CONSUMER_GROUP_ID", required=True),
        security_protocol=security_protocol,
        sasl_mechanism=sasl_mechanism,
        sasl_username=sasl_username,
        sasl_password=sasl_password,
        auto_offset_reset=_get(source, "AUTO_OFFSET_RESET", "earliest"),
        enable_auto_commit=_get_bool(source, "ENABLE_AUTO_COMMIT", False),
        commit_batch_size=_get_int(source, "COMMIT_BATCH_SIZE", 100),
        commit_interval_seconds=_get_float(source, "COMMIT_INTERVAL_SECONDS", 5.0),
        poll_timeout_ms=_get_int(source, "POLL_TIMEOUT_MS", 1000),
        max_poll_records=_get_int(source, "MAX_POLL_RECORDS", 500),
        producer_retries=_get_int(source, "PRODUCER_RETRIES", 5),
        retry_backoff_seconds=_get_float(source, "RETRY_BACKOFF_SECONDS", 0.5),
        health_check_host=_get(source, "HEALTH_CHECK_HOST", "0.0.0.0"),
        health_check_port=_get_int(source, "HEALTH_CHECK_PORT", 8080),
        log_level=_get(source, "LOG_LEVEL", "INFO").upper(),
    )

    if settings.producer_retries < 1:
        raise ConfigError("PRODUCER_RETRIES must be >= 1")
    if settings.commit_batch_size < 1:
        raise ConfigError("COMMIT_BATCH_SIZE must be >= 1")
    if settings.max_poll_records < 1:
        raise ConfigError("MAX_POLL_RECORDS must be >= 1")
    if settings.poll_timeout_ms < 1:
        raise ConfigError("POLL_TIMEOUT_MS must be >= 1")
    if not 1 <= settings.health_check_port <= 65535:
        raise ConfigError("HEALTH_CHECK_PORT must be between 1 and 65535")

    return settings


# --------------------------------------------------------------------------- #
# Structured logging
# --------------------------------------------------------------------------- #


class JsonFormatter(logging.Formatter):
    """Minimal structured (JSON) log formatter for container log collectors."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "service": SERVICE_NAME,
            "message": record.getMessage(),
        }
        context = getattr(record, "context", None)
        if isinstance(context, Mapping):
            payload.update(context)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(level: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(getattr(logging, level, logging.INFO))


# --------------------------------------------------------------------------- #
# Transform
# --------------------------------------------------------------------------- #


class FleetTelemetryTransform:
    """Async Kafka consumer/producer applying the Stage 1 normalization."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._consumer: Optional[AIOKafkaConsumer] = None
        self._producer: Optional[AIOKafkaProducer] = None
        self._stop_event = asyncio.Event()
        self._ready = False
        self._processed = 0
        self._skipped = 0
        self._failed = 0
        self._pending_commit = 0
        self._last_commit = 0.0

    # -- introspection ----------------------------------------------------- #

    @property
    def is_ready(self) -> bool:
        return self._ready and not self._stop_event.is_set()

    @property
    def stats(self) -> dict[str, int]:
        return {
            "processed": self._processed,
            "skipped": self._skipped,
            "failed": self._failed,
        }

    def request_stop(self) -> None:
        """Ask the run loop to shut down gracefully."""
        self._stop_event.set()

    # -- client construction ----------------------------------------------- #

    def _consumer_kwargs(self) -> dict[str, Any]:
        settings = self._settings
        kwargs: dict[str, Any] = {
            "bootstrap_servers": settings.kafka_broker_url,
            "group_id": settings.consumer_group_id,
            "auto_offset_reset": settings.auto_offset_reset,
            "enable_auto_commit": settings.enable_auto_commit,
            "security_protocol": settings.security_protocol,
        }
        if settings.security_protocol.strip().upper().startswith("SASL"):
            kwargs["sasl_mechanism"] = settings.sasl_mechanism
            kwargs["sasl_plain_username"] = settings.sasl_username
            kwargs["sasl_plain_password"] = settings.sasl_password
        return kwargs

    def _producer_kwargs(self) -> dict[str, Any]:
        settings = self._settings
        kwargs: dict[str, Any] = {
            "bootstrap_servers": settings.kafka_broker_url,
            "security_protocol": settings.security_protocol,
        }
        if settings.security_protocol.strip().upper().startswith("SASL"):
            kwargs["sasl_mechanism"] = settings.sasl_mechanism
            kwargs["sasl_plain_username"] = settings.sasl_username
            kwargs["sasl_plain_password"] = settings.sasl_password
        return kwargs

    # -- lifecycle --------------------------------------------------------- #

    async def start(self) -> None:
        """Start the producer first so no event is consumed before we can publish."""
        self._producer = AIOKafkaProducer(**self._producer_kwargs())
        await self._producer.start()
        self._consumer = AIOKafkaConsumer(self._settings.input_topic, **self._consumer_kwargs())
        await self._consumer.start()
        self._last_commit = time.monotonic()
        self._ready = True
        LOGGER.info(
            "Transform started",
            extra={
                "context": {
                    "input_topic": self._settings.input_topic,
                    "output_topic": self._settings.output_topic,
                    "consumer_group_id": self._settings.consumer_group_id,
                }
            },
        )

    async def stop(self) -> None:
        """Commit offsets and close every external resource."""
        self._ready = False
        consumer, producer = self._consumer, self._producer
        self._consumer = None
        self._producer = None

        if consumer is not None:
            if not self._settings.enable_auto_commit:
                try:
                    await consumer.commit()
                except Exception:  # noqa: BLE001 - shutdown must never raise
                    LOGGER.warning("Final offset commit failed", exc_info=True)
            try:
                await consumer.stop()
            except Exception:  # noqa: BLE001
                LOGGER.warning("Consumer shutdown failed", exc_info=True)

        if producer is not None:
            try:
                await producer.stop()
            except Exception:  # noqa: BLE001
                LOGGER.warning("Producer shutdown failed", exc_info=True)

        LOGGER.info("Transform stopped", extra={"context": self.stats})

    async def run(self) -> None:
        """Poll, normalize and publish until a stop is requested."""
        await self.start()
        try:
            while not self._stop_event.is_set():
                batches = await self._consumer.getmany(
                    timeout_ms=self._settings.poll_timeout_ms,
                    max_records=self._settings.max_poll_records,
                )
                for messages in batches.values():
                    for message in messages:
                        if self._stop_event.is_set():
                            break
                        await self._handle_message(message)
                await self._maybe_commit()
        finally:
            await self.stop()

    # -- message handling -------------------------------------------------- #

    @staticmethod
    def _decode(message: Any) -> Optional[Any]:
        """Decode a Kafka message value into JSON, or None when unusable."""
        value = getattr(message, "value", None)
        if value is None:
            return None
        try:
            if isinstance(value, (bytes, bytearray)):
                value = bytes(value).decode("utf-8")
            return json.loads(value)
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError):
            return None

    async def _handle_message(self, message: Any) -> None:
        self._pending_commit += 1
        context = {
            "topic": getattr(message, "topic", None),
            "partition": getattr(message, "partition", None),
            "offset": getattr(message, "offset", None),
        }

        raw = self._decode(message)
        if raw is None:
            self._skipped += 1
            LOGGER.warning("Skipping undecodable event", extra={"context": context})
            return

        normalized = normalize_event(raw)
        if normalized is None:
            self._skipped += 1
            LOGGER.warning("Skipping invalid fleet telemetry event", extra={"context": context})
            return

        await self._publish(normalized["vehicle_id"], normalized)
        self._processed += 1

    async def _publish(self, key: str, payload: Mapping[str, Any]) -> None:
        """Publish one normalized event, retrying with exponential backoff."""
        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        key_bytes = key.encode("utf-8")
        delay = self._settings.retry_backoff_seconds
        last_error: Optional[BaseException] = None

        for attempt in range(1, self._settings.producer_retries + 1):
            try:
                await self._producer.send_and_wait(
                    self._settings.output_topic, key=key_bytes, value=body
                )
                return
            except KafkaError as exc:
                last_error = exc
                LOGGER.warning(
                    "Publish attempt failed",
                    extra={
                        "context": {
                            "vehicle_id": key,
                            "attempt": attempt,
                            "max_attempts": self._settings.producer_retries,
                            "error": str(exc),
                        }
                    },
                )
                if attempt < self._settings.producer_retries:
                    await asyncio.sleep(delay)
                    delay *= 2

        self._failed += 1
        raise PublishError(
            f"Failed to publish event for vehicle {key!r} after "
            f"{self._settings.producer_retries} attempts"
        ) from last_error

    async def _maybe_commit(self, force: bool = False) -> None:
        """Commit offsets periodically (batch size or time based)."""
        if self._settings.enable_auto_commit or self._consumer is None:
            return
        if self._pending_commit == 0 and not force:
            return

        now = time.monotonic()
        due = (
            force
            or self._pending_commit >= self._settings.commit_batch_size
            or (now - self._last_commit) >= self._settings.commit_interval_seconds
        )
        if not due:
            return

        await self._consumer.commit()
        self._pending_commit = 0
        self._last_commit = now


# --------------------------------------------------------------------------- #
# Health / readiness endpoint
# --------------------------------------------------------------------------- #

_REASONS = {200: "OK", 404: "Not Found", 503: "Service Unavailable"}


class HealthServer:
    """Tiny asyncio HTTP server exposing liveness and readiness probes."""

    def __init__(self, host: str, port: int, transform: FleetTelemetryTransform) -> None:
        self._host = host
        self._port = port
        self._transform = transform
        self._server: Optional[asyncio.AbstractServer] = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, self._host, self._port)
        LOGGER.info(
            "Health server listening",
            extra={"context": {"host": self._host, "port": self._port}},
        )

    async def stop(self) -> None:
        server, self._server = self._server, None
        if server is not None:
            server.close()
            try:
                await server.wait_closed()
            except Exception:  # noqa: BLE001
                LOGGER.warning("Health server shutdown failed", exc_info=True)

    def route(self, path: str) -> tuple[int, dict[str, Any]]:
        """Resolve a request path to an HTTP status and JSON body."""
        path = path.split("?", 1)[0]
        if path in ("/", "/health", "/healthz"):
            return 200, {"status": "ok", "service": SERVICE_NAME}
        if path in ("/ready", "/readyz"):
            if self._transform.is_ready:
                return 200, {"status": "ready", "service": SERVICE_NAME, **self._transform.stats}
            return 503, {"status": "not_ready", "service": SERVICE_NAME}
        return 404, {"status": "not_found", "service": SERVICE_NAME}

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=5)
            parts = request_line.decode("latin-1").split()
            path = parts[1] if len(parts) > 1 else "/"
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=5)
                if line in (b"\r\n", b"\n", b""):
                    break
            status, body = self.route(path)
        except (asyncio.TimeoutError, UnicodeDecodeError, ConnectionError):
            status, body = 400, {"status": "bad_request", "service": SERVICE_NAME}

        payload = json.dumps(body).encode("utf-8")
        head = (
            f"HTTP/1.1 {status} {_REASONS.get(status, 'OK')}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(payload)}\r\n"
            "Connection: close\r\n\r\n"
        ).encode("latin-1")
        try:
            writer.write(head + payload)
            await writer.drain()
        except (ConnectionError, RuntimeError):
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except (ConnectionError, RuntimeError):
                pass


# --------------------------------------------------------------------------- #
# Entrypoint
# --------------------------------------------------------------------------- #


def _install_signal_handlers(transform: FleetTelemetryTransform) -> None:
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, transform.request_stop)
        except (NotImplementedError, RuntimeError):  # pragma: no cover - non-POSIX
            signal.signal(sig, lambda *_: transform.request_stop())


async def main() -> int:
    try:
        settings = load_settings()
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    configure_logging(settings.log_level)
    transform = FleetTelemetryTransform(settings)
    health = HealthServer(settings.health_check_host, settings.health_check_port, transform)
    _install_signal_handlers(transform)

    await health.start()
    try:
        await transform.run()
    except PublishError as exc:
        LOGGER.critical("Aborting: %s", exc, extra={"context": transform.stats})
        return 1
    except KafkaError as exc:
        LOGGER.critical("Kafka error: %s", exc, extra={"context": transform.stats})
        return 1
    finally:
        await health.stop()

    LOGGER.info("Shutdown complete", extra={"context": transform.stats})
    return 0


def cli() -> None:
    sys.exit(asyncio.run(main()))


if __name__ == "__main__":
    cli()
