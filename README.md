# Fleet Connect

**Real-time fleet visibility and operational risk monitoring, powered by Condense.**

Fleet Connect is a mobility demo for delivery-fleet dispatchers. It turns synthetic vehicle telemetry into a live view of the fleet and a foundation for routing operational alerts. Vehicle data is simulated; Fleet Connect does not connect to or control real vehicles.

## The problem

Fleet operators receive frequent GPS and vehicle-health updates, but dispatchers need a quick way to see where vehicles are and which events deserve attention. Fleet Connect streams vehicle telemetry into a dashboard so a dispatcher can review current locations and recent vehicle data as events arrive.

## Features

- Ingests synthetic GPS and vehicle telemetry from the Condense Data Simulator.
- Uses Condense-managed Kafka topics for the real-time event stream.
- Includes a Python normalizer that maps raw simulator fields to a stable vehicle-location format.
- Provides a Python API backend that keeps the latest event for each vehicle.
- Exposes REST endpoints for the current fleet state and Server-Sent Events (SSE) for live dashboard updates.
- Keeps Kafka credentials on the server side.

### Planned enhancements

These features are the next steps if they are not yet implemented in your team build:

- Geofence-exit and speeding alerts processed in Condense.
- A fleet risk score with a breakdown of contributing signals such as speeding, geofence exit, engine temperature, and fuel level.
- Alert grouping, severity ranking, and suggested dispatcher actions.

## Architecture

```mermaid
flowchart LR
    SIM[Condense Data Simulator<br/>synthetic vehicle events]
    RAW[(nova_fleet_raw)]
    TRANSFORM[Condense Python normalizer]
    ASSESSED[(nova_fleet_assessed)]
    API[Python API backend<br/>FastAPI + aiokafka]
    UI[Dispatcher frontend<br/>map and fleet status]

    SIM --> RAW
    RAW --> TRANSFORM
    TRANSFORM --> ASSESSED
    RAW --> API
    API -->|REST snapshot + SSE updates| UI
```

The backend currently defaults to consuming `nova_fleet_raw`, matching the raw simulator event contract. The Condense normalizer consumes the same raw topic and publishes normalized messages to `nova_fleet_assessed`. To make the dashboard consume the normalized stream, configure the backend to read `nova_fleet_assessed` and update its event parser to accept the normalized schema.

## Kafka topics

The team Kafka cluster requires topic names to start with `nova_`.

| Topic | Purpose |
|---|---|
| `nova_fleet_raw` | Raw JSON events published by the simulator. |
| `nova_fleet_assessed` | Normalized vehicle events published by the Condense transform. |

Use these exact names in the simulator and transform configuration. The simulator's display name can be `fleet-telemetry-simulator`; it is not a Kafka topic.

## Raw event format

The simulator publishes JSON values in this shape. `asset_id`, `gps.latitude`, and `gps.longitude` are required by the normalizer; coordinates must be numbers, not strings.

```json
{
  "schema_version": "1.0",
  "event_type": "fleet_telemetry",
  "asset_id": "TRUCK_001",
  "asset_type": "heavy_vehicle",
  "device_id": "TCU_001",
  "make_model": "Tata Signa 4825",
  "timestamp": "2026-11-28T10:33:08.755Z",
  "speed_kmh": 74,
  "heading_deg": 120.9,
  "engine_temp_c": 93.06,
  "fuel_level_pct": 41.97,
  "ignition_on": true,
  "gps": {
    "latitude": 11.88978,
    "longitude": 75.740267,
    "accuracy_m": 3.37
  }
}
```

## Normalized event fields

The Condense normalizer maps the raw fields as follows:

| Raw field | Normalized field |
|---|---|
| `asset_id` | `vehicle_id` |
| `timestamp` | `event_ts` |
| `gps.latitude` | `latitude` |
| `gps.longitude` | `longitude` |
| `gps.accuracy_m` | `accuracy_m` |
| `speed_kmh` | `speed_kph` |

The raw speed value is copied without a unit conversion. The normalizer carries through supported fields including `heading_deg`, `fuel_level_pct`, `ignition_on`, `engine_temp_c`, `odometer_km`, `device_id`, `make_model`, `asset_type`, `event_type`, and `schema_version`.

## Backend API

The backend is in [`backend/`](backend/). It consumes JSON messages from Kafka, validates the vehicle ID and GPS coordinates, and retains the most recent event per vehicle in memory.

| Endpoint | Description |
|---|---|
| `GET /healthz` | Backend status and received/skipped event counts. |
| `GET /api/vehicles` | Latest event for every vehicle seen by the backend. |
| `GET /api/vehicles/{vehicle_id}` | Latest event for one vehicle. Returns 404 until that vehicle is seen. |
| `GET /api/stream` | SSE stream: an initial `snapshot` event followed by live `vehicle` events. |

The backend preserves raw fields and also adds flat aliases for frontend mapping:

- `vehicle_id` from `asset_id`
- `latitude` and `longitude` from `gps`
- `speed_kph` from `speed_kmh`
- `event_ts` from `timestamp`

### Frontend SSE example

```js
const source = new EventSource(`${API_URL}/api/stream`);

source.addEventListener("snapshot", (event) => {
  const vehicles = JSON.parse(event.data);
  // Initialize or replace all map markers.
});

source.addEventListener("vehicle", (event) => {
  const vehicle = JSON.parse(event.data);
  // Update the marker keyed by vehicle.vehicle_id.
});
```

## Run the backend with Docker

1. Copy `backend/.env.example` to `backend/.env`.
2. Set the broker address, security protocol, SASL mechanism, username, and password to the values provided for your Condense Kafka cluster. Keep the real `.env` file private and out of Git.
3. Confirm `INPUT_TOPIC=nova_fleet_raw` for raw simulator events. Use `nova_fleet_assessed` only after the backend parser is configured for the normalized event shape.
4. Build and start the backend from the repository root:

```sh
docker build -t fleetpulse-backend ./backend
docker run --rm --env-file backend/.env -p 8000:8000 fleetpulse-backend
```

The backend listens on port `8000`. Set `FRONTEND_ORIGINS` to the frontend's origin when deployed. For local development, `*` is the default.

The backend Dockerfile installs Python dependencies from the Tsinghua PyPI mirror used for the hackathon environment.

## Condense transform configuration

The custom transform reads its settings from environment variables:

| Variable | Value |
|---|---|
| `INPUT_TOPIC` | `nova_fleet_raw` |
| `OUTPUT_TOPIC` | `nova_fleet_assessed` |
| `CONSUMER_GROUP_ID` | A unique group ID for the normalizer, such as `fleet-telemetry-normalizer` |
| `KAFKA_BROKER_URL` | Bootstrap address from the Condense cluster connection details |
| `KAFKA_SECURITY_PROTOCOL` | Exact protocol from the cluster connection details |
| `KAFKA_SASL_MECHANISM` | Exact SASL mechanism from the cluster connection details |
| `KAFKA_SASL_USERNAME` | Team Kafka username; configure as a secret |
| `KAFKA_SASL_PASSWORD` | Team Kafka password; configure as a secret |

Do not use `localhost:9092` for the hosted Condense Kafka cluster. Do not commit broker credentials to this repository.

## Demo flow

1. Start the synthetic vehicle simulator.
2. Show the `nova_fleet_raw` stream receiving GPS and vehicle-health events.
3. Show the Condense transform normalizing events to `nova_fleet_assessed`.
4. Open the dispatcher frontend and show truck locations updating as new events arrive.
5. For the alerting enhancement, trigger a synthetic geofence exit or speeding event and show how the Condense pipeline routes it to the dashboard.

## Safe demo data

Use synthetic or otherwise licensed data only. Fleet Connect is a sandbox demo: it does not connect to live vehicles, send commands, or modify real infrastructure.

## Repository contents

```text
backend/
  main.py          # FastAPI app, Kafka consumer, REST and SSE endpoints
  requirements.txt # Python dependencies
  Dockerfile       # Backend container build
  .env.example     # Placeholder configuration; contains no credentials
  README.md        # Backend setup and API notes
```

The Condense custom transform consists of the normalizer and Kafka application wrapper maintained in the Condense-connected application/repository. Keep its environment schema and Docker build files alongside that application source.
