# FleetConnect, integrated

```
backend/   FastAPI: Kafka (nova_fleet.raw) -> REST + SSE, plus the write endpoints the UI needs
frontend/  dashboard (no build step); frontend/live.js connects it to the backend
```

## Run

1. `cd backend`, copy `.env.example` to `.env` and put the real Kafka password in it (never commit `.env`).
2. Install and start:
   ```
   python -m venv .venv
   .venv\Scripts\Activate.ps1        # macOS/Linux: source .venv/bin/activate
   pip install -r requirements.txt
   uvicorn main:app --host 0.0.0.0 --port 8000
   ```
3. Open **http://localhost:8000/** (the backend serves `frontend/`, so there is no CORS or Live Server step).

Other ways to open the UI:
- Live Server on `frontend/index.html`: it calls `http://localhost:8000` by default.
- `?api=https://your-backend` points the page at another backend; `?demo` uses the built-in mock data.
- No Kafka access yet? Start the backend with `KAFKA_DISABLED=1`; the UI loads but shows no vehicles.

## How the pieces connect

| UI needs | Provided by |
|---|---|
| Vehicle position, speed | Kafka event -> `/api/stream` (SSE) -> `live.js` |
| Name, plate, driver, fuel, temperature, odometer | Raw event fields if present (names listed in `ALIAS` in `live.js`); otherwise defaults |
| Assignment progress, ETA, delay, completion | Computed in `live.js` from GPS against the saved route |
| Alerts (speeding, low fuel, idle, off route, delay) | Computed in `live.js`; thresholds in `LIM` |
| Add vehicle, create assignment, acknowledge / resolve | `POST` endpoints in `main.py` |

## Known limits

- The simulator's real field names are unknown to this integration. Open the browser console and read
  `[FleetConnect] first raw event`; if fuel, plate, driver etc. are under other names, add them to `ALIAS` in `live.js`.
  Until then those fields show defaults (fuel 100% and no fuel alerts, capacity 1000 kg).
- Vehicles added from the UI are saved by the backend but have no GPS feed (they are not Kafka assets), so they
  appear in the Vehicles list, not on the map.
- Backend state (added vehicles, assignments) is in memory and clears on restart.
