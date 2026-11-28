# Walkthrough — Kafka topic rename

## Change
Renamed the Kafka topics used by the fleet telemetry normalizer transform:

| Setting | Old value | New value |
|---------|-----------|-----------|
| `INPUT_TOPIC` | `fleet.raw` | `nova_fleet.raw` |
| `OUTPUT_TOPIC` | `fleet.assessed` | `nova_fleet.assessed` |

All other settings (broker URL, SASL credentials, consumer group, health port, etc.) are unchanged.

## Files changed
- `env_variables.json` — `default_value` for `INPUT_TOPIC` and `OUTPUT_TOPIC`.
- `.env` — `INPUT_TOPIC` / `OUTPUT_TOPIC` values.
- `.env.example` — `INPUT_TOPIC` / `OUTPUT_TOPIC` values.
- `README.md` — topic references in overview, data-flow examples, and env-var table.
- `test.py` — fixtures, assertions, and consumer batch keys.
- `normalizer.py` — module docstring topic references.

## Not changed
- `transform.py` — `load_settings` reads `INPUT_TOPIC` / `OUTPUT_TOPIC` as required env vars with no hardcoded defaults, so no code change was needed.

## Verification
- `grep -rnP '(?<!nova_)fleet\.(raw|assessed)'` returns no matches — no stale references remain.
- Env schema pushed to Condense successfully.

## Test
- File: `test.py`
- Run: `pytest test.py -v`
