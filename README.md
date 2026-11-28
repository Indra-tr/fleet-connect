# Fleet Telemetry Normalization Transform (Stage 1)

A Condense **custom transform** written in Python (asyncio). It consumes raw
fleet telemetry JSON from the input topic, normalizes it into a stable vehicle
location contract, and publishes the result to the output topic.

* **Input topic:** `nova_fleet.raw` (message key: `asset_id`)
* **Output topic:** `nova_fleet.assessed` (message key: `vehicle_id`)
* **Trigger:** every valid input event read from `nova_fleet.raw`

Stage 1 is **pure pass-through normalization**. Geofencing, speeding detection
and alerting are explicitly deferred to Stage 2.

---

## 1. What it does

| Raw field | Normalized field | Rule |
|---|---|---|
| `asset_id` | `vehicle_id` | Rename. Also the output message key. |
| `timestamp` | `event_ts` | Copied verbatim (ISO-8601, ms + `Z` preserved). |
| `gps.latitude` | `latitude` | Flattened, full decimal precision preserved. |
| `gps.longitude` | `longitude` | Flattened, full decimal precision preserved. |
| `gps.accuracy_m` | `accuracy_m` | Flattened. |
| `speed_kmh` | `speed_kph` | Pure rename — **no unit conversion**. |
| `heading_deg`, `fuel_level_pct`, `ignition_on`, `engine_temp_c`, `odometer_km`, `device_id`, `make_model`, `asset_type`, `event_type`, `schema_version` | same name | Carried through unchanged. |

Dropped (not part of the normalized contract): `altitude_m`, `engine_rpm`,
`coolant_temp_c`, `throttle_position_pct`, `fuel_consumption_lph`,
`trip_distance_km`, `battery_voltage`, `ambient_temp_c`,
`tyre_pressure_front_psi`, `tyre_pressure_rear_psi`.

### Worked example

Input (`nova_fleet.raw`):

```json
{"schema_version":"1.0","event_type":"fleet_telemetry","asset_id":"TRUCK_004","asset_type":"heavy_vehicle","device_id":"TCU_004","make_model":"Tata Signa 4825","timestamp":"2026-11-28T06:50:34.804Z","speed_kmh":77.61,"heading_deg":145.7,"altitude_m":912.4,"engine_rpm":1910,"engine_temp_c":93.44,"coolant_temp_c":88.21,"throttle_position_pct":44.87,"fuel_level_pct":42,"fuel_consumption_lph":8.88,"odometer_km":100758.07,"trip_distance_km":124.568,"ignition_on":true,"battery_voltage":13.85,"ambient_temp_c":31.5,"tyre_pressure_front_psi":98.3,"tyre_pressure_rear_psi":102.44,"gps":{"latitude":18.530119,"longitude":73.855202,"accuracy_m":4.85}}
```

Output (`nova_fleet.assessed`):

```json
{"vehicle_id":"TRUCK_004","event_ts":"2026-11-28T06:50:34.804Z","latitude":18.530119,"longitude":73.855202,"speed_kph":77.61,"heading_deg":145.7,"accuracy_m":4.85,"fuel_level_pct":42,"ignition_on":true,"engine_temp_c":93.44,"odometer_km":100758.07,"device_id":"TCU_004","make_model":"Tata Signa 4825","asset_type":"heavy_vehicle","event_type":"fleet_telemetry","schema_version":"1.0"}
```

---

## 2. Behaviour decisions

| Situation | Behaviour |
|---|---|
| Duplicate events | Passed through unchanged. Last event per vehicle wins at the dashboard. |
| Bad data (missing/empty `asset_id`, missing or non-numeric `gps.latitude` / `gps.longitude`, non-JSON payload) | Event is **skipped and logged**. Nothing is published to `nova_fleet.assessed`. |
| Publish failure | Retried with exponential backoff (`PRODUCER_RETRIES`, `RETRY_BACKOFF_SECONDS`). If every attempt fails the process exits non-zero so the platform restarts it and the uncommitted offsets are replayed. |
| Replicas | 1 |

### Delivery semantics

**At-least-once.** Offsets are committed only after the broker has acknowledged
the normalized event, and commits are batched (`COMMIT_BATCH_SIZE` /
`COMMIT_INTERVAL_SECONDS`) for throughput. A crash between publish and commit
can therefore produce a duplicate, never a silent loss. Consumers of
`nova_fleet.assessed` should be idempotent on `vehicle_id` + `event_ts`.

---

## 3. Configuration

All configuration comes from environment variables — nothing is hardcoded.
See `env_variables.json` (platform schema) and `.env.example` (local template).

| Variable | Type | Default | Purpose |
|---|---|---|---|
| `KAFKA_BROKER_URL` | String | `localhost:9092` | Kafka broker address |
| `KAFKA_SECURITY_PROTOCOL` | String | `SASL_PLAINTEXT` | Kafka security protocol |
| `KAFKA_SASL_MECHANISM` | String | `SCRAM-SHA-512` | Kafka SASL mechanism |
| `KAFKA_SASL_USERNAME` | Password | — | Kafka SASL username |
| `KAFKA_SASL_PASSWORD` | Password | — | Kafka SASL password |
| `INPUT_TOPIC` | String | `nova_fleet.raw` | Input Kafka topic |
| `OUTPUT_TOPIC` | String | `nova_fleet.assessed` | Output Kafka topic |
| `CONSUMER_GROUP_ID` | String | `fleet-telemetry-normalizer` | Kafka consumer group ID |
| `AUTO_OFFSET_RESET` | String | `earliest` | Offset reset policy |
| `ENABLE_AUTO_COMMIT` | Boolean | `false` | Enable Kafka auto commit |
| `COMMIT_BATCH_SIZE` | Integer | `100` | Messages per offset commit |
| `COMMIT_INTERVAL_SECONDS` | Float | `5.0` | Seconds between commits |
| `POLL_TIMEOUT_MS` | Integer | `1000` | Consumer poll timeout ms |
| `MAX_POLL_RECORDS` | Integer | `500` | Max records per poll |
| `PRODUCER_RETRIES` | Integer | `5` | Producer publish retries |
| `RETRY_BACKOFF_SECONDS` | Float | `0.5` | Initial retry backoff seconds |
| `HEALTH_CHECK_HOST` | String | `0.0.0.0` | Health check bind address |
| `HEALTH_CHECK_PORT` | Integer | `8080` | Health check HTTP port |
| `LOG_LEVEL` | String | `INFO` | Logging level |

`KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` are required whenever
`KAFKA_SECURITY_PROTOCOL` starts with `SASL`. Startup fails fast with a clear
message if a required variable is missing or malformed.

---

## 4. Operations

### Health probes

| Endpoint | Meaning |
|---|---|
| `GET /healthz` | Liveness — always `200` while the process is alive. |
| `GET /readyz` | Readiness — `200` once the consumer and producer are started, `503` while stopping. Includes processed/skipped/failed counters. |

### Graceful shutdown

On `SIGTERM` / `SIGINT` the transform stops polling, commits the final offsets,
closes the consumer and producer, then stops the health server. No local disk
state is used, so a restart is always safe.

### Logging

Structured JSON logs on stdout, one object per line, including
`topic`/`partition`/`offset` context for skipped records.

---

## 5. Running locally

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env          # then fill in the SASL credentials
set -a && source .env && set +a
python -u transform.py
```

### Tests

```bash
pytest test.py -v
```

The normalization tests need no third-party packages; the Kafka-facing tests
are skipped automatically when `aiokafka` is not installed.

### Docker

```bash
docker build -t fleet-telemetry-normalizer:1.0 .
docker run --rm -p 8080:8080 --env-file .env fleet-telemetry-normalizer:1.0
```

---

## 6. Project layout

```
.
├── transform.py          # asyncio Kafka consumer/producer + health server
├── normalizer.py         # pure normalization rules (no I/O, unit tested)
├── test.py               # pytest suite
├── requirements.txt      # runtime dependencies
├── requirements-dev.txt  # test dependencies
├── Dockerfile
├── env_variables.json    # Condense env schema
├── .env.example
└── README.md
```

## 7. Deferred to Stage 2

Geofencing, speeding detection, alerting, dead-letter topic routing and any
enrichment beyond the field mapping above are intentionally **not** part of
this stage.
