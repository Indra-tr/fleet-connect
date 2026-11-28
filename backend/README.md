# FleetPulse backend

Python API that consumes raw simulator events from `nova_fleet.raw`, keeps the
latest event for each vehicle in memory, and exposes REST plus Server-Sent Events
for the frontend. Kafka credentials stay on the server.

## Configure

Set the variables in `.env.example` in the backend hosting service. Use the
bootstrap address, SASL protocol, mechanism, username, and password from your
team's Condense Kafka connection details. Do not use `localhost:9092` for the
hosted Condense cluster. Set `FRONTEND_ORIGINS` to the deployed frontend origin
when available.

For local development, create `backend\.env` from `.env.example` and fill in
the Kafka settings. The backend loads that file automatically; variables already
set in the terminal take precedence.

The raw JSON event must contain a non-empty `asset_id` and numeric
`gps.latitude` / `gps.longitude`. The API preserves raw fields and adds
`vehicle_id`, `latitude`, `longitude`, `speed_kph`, and `event_ts` aliases.

## Run locally

From the project root, install the backend dependencies and switch to the
`backend` directory before running Uvicorn:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r backend\requirements.txt
Set-Location backend
uvicorn main:app --host 0.0.0.0 --port 8000
```

On macOS/Linux, activate the virtual environment with
`source .venv/bin/activate` instead.

The broker URL is checked during startup, so a missing value is reported as a
configuration error rather than an import error.

If dependencies are already installed and the terminal is in the `backend`
directory, the command is:

```sh
uvicorn main:app --host 0.0.0.0 --port 8000
```

## Frontend endpoints

- `GET /api/vehicles` — latest event for every vehicle.
- `GET /api/vehicles/{vehicle_id}` — latest event for one vehicle.
- `GET /api/stream` — SSE stream. The first event is `snapshot`, followed by
  `vehicle` events as Kafka messages arrive.
- `GET /healthz` — process and message counters.

Example browser connection:

```js
const source = new EventSource(`${API_URL}/api/stream`);
source.addEventListener("snapshot", (event) => {
  const vehicles = JSON.parse(event.data);
  // Initialize map markers.
});
source.addEventListener("vehicle", (event) => {
  const vehicle = JSON.parse(event.data);
  // Update the marker for vehicle.vehicle_id.
});
```

The first version is intentionally in-memory: restarting the backend clears its
snapshot, which repopulates as new simulator events arrive.

## Dashboard endpoints (added for the frontend)

- `POST /api/vehicles` - register a vehicle added in the UI; replies with the vehicle (201).
- `GET /api/registry` - vehicles and active assignments saved earlier (used to restore the page after a reload).
- `POST /api/assignments` - save an assignment (id, vids, loads, start/end, pts, dist, dur).
- `POST /api/assignments/{id}/complete` - body `{"vid": "..."}`; the UI reports a vehicle arrived.
- `POST /api/alerts/{id}/ack` and `/resolve` - record the dispatcher's action.

All UI-written state is in memory, like the telemetry snapshot.

## Extra settings

- `KAFKA_DISABLED=1` starts the API without connecting to Kafka (UI work only).
- `FRONTEND_DIR` overrides the folder served at `/` (default `../frontend`).
