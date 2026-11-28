"""Pure normalization logic for the fleet telemetry transform (Stage 1).

This module deliberately has no Kafka, asyncio or I/O dependencies so the
mapping rules can be unit tested in isolation.

It maps the raw fleet telemetry contract published on the input topic
(``nova_fleet.raw``) onto the stable normalized vehicle location contract published
on the output topic (``nova_fleet.assessed``).

Stage 1 is pure pass-through normalization: no geofencing, no speeding
detection and no alerting. Those are explicitly deferred to Stage 2.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Optional

__all__ = [
    "CARRY_THROUGH_FIELDS",
    "DROPPED_FIELDS",
    "OUTPUT_FIELDS",
    "normalize_event",
]

# Fields copied verbatim from the raw event into the normalized event.
CARRY_THROUGH_FIELDS: tuple[str, ...] = (
    "heading_deg",
    "fuel_level_pct",
    "ignition_on",
    "engine_temp_c",
    "odometer_km",
    "device_id",
    "make_model",
    "asset_type",
    "event_type",
    "schema_version",
)

# Raw fields that are intentionally not part of the normalized contract.
DROPPED_FIELDS: tuple[str, ...] = (
    "altitude_m",
    "engine_rpm",
    "coolant_temp_c",
    "throttle_position_pct",
    "fuel_consumption_lph",
    "trip_distance_km",
    "battery_voltage",
    "ambient_temp_c",
    "tyre_pressure_front_psi",
    "tyre_pressure_rear_psi",
)

# Key order of the normalized output contract.
OUTPUT_FIELDS: tuple[str, ...] = (
    "vehicle_id",
    "event_ts",
    "latitude",
    "longitude",
    "speed_kph",
    "heading_deg",
    "accuracy_m",
    "fuel_level_pct",
    "ignition_on",
    "engine_temp_c",
    "odometer_km",
    "device_id",
    "make_model",
    "asset_type",
    "event_type",
    "schema_version",
)


def _is_number(value: Any) -> bool:
    """Return True for real numbers only.

    ``bool`` is a subclass of ``int`` in Python, so it is rejected explicitly:
    ``true``/``false`` are not valid coordinates.
    """
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _coerce_vehicle_id(value: Any) -> Optional[str]:
    """Return the vehicle identity as a non-empty string, or None if invalid."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        value = str(value)
    if not isinstance(value, str):
        return None
    if not value.strip():
        return None
    return value


def normalize_event(raw: Any) -> Optional[dict]:
    """Normalize one raw fleet telemetry event.

    Args:
        raw: The decoded JSON payload read from the input topic.

    Returns:
        The normalized event as a ``dict`` whose key order follows
        :data:`OUTPUT_FIELDS`, or ``None`` when the event must be skipped.

    An event is skipped (returns ``None``) when:

    * the payload is not a JSON object,
    * ``asset_id`` is missing, empty or not a usable identity, or
    * ``gps.latitude`` / ``gps.longitude`` is missing or not numeric.
    """
    if not isinstance(raw, Mapping):
        return None

    vehicle_id = _coerce_vehicle_id(raw.get("asset_id"))
    if vehicle_id is None:
        return None

    gps = raw.get("gps")
    if not isinstance(gps, Mapping):
        return None

    latitude = gps.get("latitude")
    longitude = gps.get("longitude")
    if not _is_number(latitude) or not _is_number(longitude):
        return None

    return {
        "vehicle_id": vehicle_id,
        "event_ts": raw.get("timestamp"),
        "latitude": latitude,
        "longitude": longitude,
        "speed_kph": raw.get("speed_kmh"),
        "heading_deg": raw.get("heading_deg"),
        "accuracy_m": gps.get("accuracy_m"),
        "fuel_level_pct": raw.get("fuel_level_pct"),
        "ignition_on": raw.get("ignition_on"),
        "engine_temp_c": raw.get("engine_temp_c"),
        "odometer_km": raw.get("odometer_km"),
        "device_id": raw.get("device_id"),
        "make_model": raw.get("make_model"),
        "asset_type": raw.get("asset_type"),
        "event_type": raw.get("event_type"),
        "schema_version": raw.get("schema_version"),
    }
