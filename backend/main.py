"""Fleet telemetry API: consume raw Kafka events and stream them to a UI."""

from __future__ import annotations

import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager, suppress
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles


load_dotenv(Path(__file__).with_name(".env"))


def _required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


KAFKA_TOPIC = os.getenv("INPUT_TOPIC", "nova_fleet.raw")
CONSUMER_GROUP = os.getenv("CONSUMER_GROUP_ID", "nova_82")
SECURITY_PROTOCOL = os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
SASL_MECHANISM = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
SASL_USERNAME = os.getenv("KAFKA_SASL_USERNAME", "")
SASL_PASSWORD = os.getenv("KAFKA_SASL_PASSWORD", "")
FRONTEND_ORIGINS = [
    origin.strip()
    for origin in os.getenv("FRONTEND_ORIGINS", "*").split(",")
    if origin.strip()
]

latest_by_vehicle: dict[str, dict[str, Any]] = {}
subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
stats = {"received": 0, "skipped": 0}
# UI-written state (in memory, like the telemetry snapshot: cleared on restart).
registry: dict[str, dict[str, Any]] = {}      # vehicles added from the dashboard
assignments: dict[str, dict[str, Any]] = {}   # active assignments (route, vehicles, loads)
alert_actions: dict[str, dict[str, Any]] = {} # ack / resolve history per alert id
KAFKA_DISABLED = os.getenv("KAFKA_DISABLED", "").strip().lower() in {"1", "true", "yes"}
FRONTEND_DIR = Path(os.getenv("FRONTEND_DIR", Path(__file__).resolve().parent.parent / "frontend"))
consumer: AIOKafkaConsumer | None = None
consumer_task: asyncio.Task[None] | None = None


def _consumer_kwargs() -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "bootstrap_servers": _required_env("KAFKA_BROKER_URL"),
        "group_id": CONSUMER_GROUP,
        "auto_offset_reset": os.getenv("AUTO_OFFSET_RESET", "latest"),
        "enable_auto_commit": True,
        "security_protocol": SECURITY_PROTOCOL,
    }
    if SECURITY_PROTOCOL.upper().startswith("SASL"):
        if not SASL_USERNAME or not SASL_PASSWORD:
            raise RuntimeError("Set KAFKA_SASL_USERNAME and KAFKA_SASL_PASSWORD")
        kwargs["sasl_mechanism"] = SASL_MECHANISM
        kwargs["sasl_plain_username"] = SASL_USERNAME
        kwargs["sasl_plain_password"] = SASL_PASSWORD
    return kwargs


def _to_frontend(raw: Any) -> dict[str, Any] | None:
    """Flatten a simulator event while retaining its raw fields."""
    if not isinstance(raw, dict):
        return None
    asset_id = raw.get("asset_id")
    gps = raw.get("gps")
    if not isinstance(asset_id, (str, int)) or not str(asset_id).strip():
        return None
    if not isinstance(gps, dict):
        return None
    lat, lon = gps.get("latitude"), gps.get("longitude")
    if isinstance(lat, bool) or not isinstance(lat, (int, float)):
        return None
    if isinstance(lon, bool) or not isinstance(lon, (int, float)):
        return None

    # Keep the raw payload, and add flat aliases for common map bindings.
    event = dict(raw)
    event.update(
        {
            "vehicle_id": str(asset_id),
            "latitude": lat,
            "longitude": lon,
            "speed_kph": raw.get("speed_kph", raw.get("speed_kmh", raw.get("speed"))),
            "event_ts": raw.get("timestamp"),
        }
    )
    return event


def _broadcast(event: dict[str, Any]) -> None:
    for queue in tuple(subscribers):
        if queue.full():
            with suppress(asyncio.QueueEmpty):
                queue.get_nowait()
        with suppress(asyncio.QueueFull):
            queue.put_nowait(event)


async def _consume() -> None:
    assert consumer is not None
    async for message in consumer:
        try:
            raw = json.loads(message.value.decode("utf-8"))
            event = _to_frontend(raw)
        except (UnicodeDecodeError, json.JSONDecodeError, AttributeError):
            event = None
        if event is None:
            stats["skipped"] += 1
            continue
        stats["received"] += 1
        latest_by_vehicle[event["vehicle_id"]] = event
        _broadcast(event)


@asynccontextmanager
async def lifespan(_: FastAPI):
    global consumer, consumer_task
    if KAFKA_DISABLED:  # UI/API development without a broker
        yield
        return
    consumer = AIOKafkaConsumer(KAFKA_TOPIC, **_consumer_kwargs())
    await consumer.start()
    consumer_task = asyncio.create_task(_consume(), name="fleet-kafka-consumer")
    try:
        yield
    finally:
        if consumer_task:
            consumer_task.cancel()
            with suppress(asyncio.CancelledError):
                await consumer_task
        if consumer:
            await consumer.stop()
        consumer = None
        consumer_task = None


app = FastAPI(title="Fleet Telemetry API", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=FRONTEND_ORIGINS,
    allow_credentials=False,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)


@app.get("/healthz")
async def health() -> dict[str, Any]:
    return {"status": "ok", "kafka": not KAFKA_DISABLED, **stats, "vehicles": len(latest_by_vehicle)}


@app.get("/api/vehicles")
async def get_vehicles() -> dict[str, Any]:
    return {"vehicles": list(latest_by_vehicle.values())}


@app.get("/api/vehicles/{vehicle_id}")
async def get_vehicle(vehicle_id: str) -> dict[str, Any]:
    event = latest_by_vehicle.get(vehicle_id)
    if event is None:
        raise HTTPException(status_code=404, detail="Vehicle not seen yet")
    return event


def _body_error(message: str) -> HTTPException:
    return HTTPException(status_code=422, detail=message)


@app.get("/api/registry")
async def get_registry() -> dict[str, Any]:
    """Everything the dashboard wrote earlier, so a page reload can restore it."""
    return {
        "vehicles": list(registry.values()),
        "assignments": [a for a in assignments.values() if a["pending"]],
    }


@app.post("/api/vehicles", status_code=201)
async def add_vehicle(body: dict[str, Any]) -> dict[str, Any]:
    plate = str(body.get("plate", "")).strip().upper()
    model, driver = str(body.get("model", "")).strip(), str(body.get("driver", "")).strip()
    if not plate or not model or not driver:
        raise _body_error("plate, model and driver are required")
    try:
        cap = float(body.get("cap", 0))
        fuel = float(body.get("fuel", 100))
        odo = float(body.get("odo", 0))
    except (TypeError, ValueError):
        raise _body_error("cap, fuel and odo must be numbers") from None
    if cap <= 0 or not 0 <= fuel <= 100 or odo < 0:
        raise _body_error("cap must be > 0, fuel 0-100, odo >= 0")
    squash = lambda p: "".join(str(p).split())
    known = [v["plate"] for v in registry.values()]
    known += [str(e.get("plate", "")) for e in latest_by_vehicle.values()]
    if any(squash(plate) == squash(k) for k in known if k):
        raise HTTPException(status_code=409, detail="A vehicle with this plate already exists")
    vehicle_id = "c-" + uuid.uuid4().hex[:8]
    vehicle = {
        "id": vehicle_id, "name": f"Vehicle {len(registry) + 1:02d}", "plate": plate,
        "model": model, "type": body.get("type") or "Vehicle", "driver": driver,
        "phone": body.get("phone") or "", "fuel": fuel, "fuelType": body.get("fuelType") or "Diesel",
        "consumption": 0, "engineTemp": 0, "load": 0, "cap": cap, "odo": odo,
        "status": "Available", "aid": None, "progress": 0, "lat": None, "lon": None,
        "speed": 0, "delay": 0, "idle": 0, "onRoute": True, "ts": int(time.time() * 1000),
        "custom": True,
    }
    registry[vehicle_id] = vehicle
    return vehicle


@app.post("/api/assignments", status_code=201)
async def create_assignment(body: dict[str, Any]) -> dict[str, Any]:
    assignment_id = str(body.get("id", "")).strip()
    vids = body.get("vids")
    pts = body.get("pts")
    if not assignment_id or not isinstance(vids, list) or not vids:
        raise _body_error("id and a non-empty vids list are required")
    if not isinstance(pts, list) or len(pts) < 2:
        raise _body_error("pts must hold at least two [lat, lon] points")
    busy = [v for a in assignments.values() for v in a["pending"] if v in vids]
    if busy:
        raise HTTPException(status_code=409, detail=f"Already on an assignment: {', '.join(map(str, busy))}")
    assignments[assignment_id] = {**body, "pending": [str(v) for v in vids]}
    return {"id": assignment_id, "status": "Assigned"}


@app.post("/api/assignments/{assignment_id}/complete")
async def complete_assignment(assignment_id: str, body: dict[str, Any]) -> dict[str, Any]:
    """The dashboard reports a vehicle reached the destination (it tracks progress from GPS)."""
    a = assignments.get(assignment_id)
    if a is None:
        raise HTTPException(status_code=404, detail="Unknown assignment")
    a["pending"] = [v for v in a["pending"] if v != str(body.get("vid"))]
    if not a["pending"]:
        del assignments[assignment_id]
    return {"id": assignment_id, "remaining": len(a["pending"])}


@app.post("/api/assignments/{assignment_id}/cancel")
async def cancel_assignment(assignment_id: str) -> dict[str, Any]:
    assignment = assignments.pop(assignment_id, None)
    if assignment is None:
        raise HTTPException(status_code=404, detail="Unknown assignment")
    return {"id": assignment_id, "cancelled": True}


def _alert_action(alert_id: str, action: str) -> dict[str, Any]:
    entry = alert_actions.setdefault(alert_id, {})
    entry[action] = int(time.time() * 1000)
    return {"id": alert_id, **entry}


@app.post("/api/alerts/{alert_id}/ack")
async def ack_alert(alert_id: str) -> dict[str, Any]:
    return _alert_action(alert_id, "ack")


@app.post("/api/alerts/{alert_id}/resolve")
async def resolve_alert(alert_id: str) -> dict[str, Any]:
    return _alert_action(alert_id, "resolve")


@app.get("/api/stream")
async def stream(request: Request) -> StreamingResponse:
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)

    async def events():
        subscribers.add(queue)
        try:
            # Send a snapshot first so a newly opened dashboard populates immediately.
            yield f"event: snapshot\ndata: {json.dumps(list(latest_by_vehicle.values()))}\n\n"
            while not await request.is_disconnected():
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15)
                    yield f"event: vehicle\ndata: {json.dumps(event, separators=(',', ':'))}\n\n"
                except asyncio.TimeoutError:
                    yield ": keep-alive\n\n"
        finally:
            subscribers.discard(queue)

    return StreamingResponse(
        events(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# Serve the dashboard from the same origin (http://localhost:8000/) when ./frontend exists.
# Mounted last so every /api route above wins.
if FRONTEND_DIR.is_dir():
    app.mount("/", StaticFiles(directory=FRONTEND_DIR, html=True), name="frontend")
