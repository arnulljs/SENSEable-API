# SENSEable — Backend (edge server + cloud bridge)

Ingests raw ADC telemetry (frozen wire protocol), applies calibration in the
backend (never on the node), stores everything in PostgreSQL and serves the
React dashboard's data shape over REST and WebSocket. There is no mock or demo
data: a fresh install shows an empty dashboard until real hardware reports.

Organization configuration (formulas, sensor profiles, notifications, map
placements and saved map layouts, port settings) is read and written with the
cloud tier's own functions, mirrored in `src/config.js` and checked by
`node scripts/drift-check.mjs`, so the on-site dashboard and Vercel always agree.

## Run

```bash
npm install
npm start                # http://localhost:4000
npm run simulate         # (separate terminal) fake ESP32 posting telemetry
```

The dashboard (SENSEable) talks to it through `src/api.js`: `npm run dev` there
uses `http://localhost:4000`; a production build copied into `public/` is served
by this server as the on-site dashboard (same origin). Every request except
ingest and health must carry `x-tenant-id` (the organization slug); without it
the API answers 400, exactly like the cloud tier.

## Data flow

```
ESP32 → (raw ADC counts) → ingest.js → calibration.js → store.js → REST → React
                                            │
                        raw count ──► engineering value (mg/L, PSU, °C)
```

The edge sends only raw 16-bit counts + per-port health codes. `calibration.js`
converts to engineering units (linear by default, optional expression formula
with a hardened mathjs evaluator). `status.js` folds health codes + safe-range
checks + staleness into the UI's `Normal | Warning | Fault | Offline` states.

## Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| GET  | `/api/devices` | The organization's node→module→port tree (frontend shape) |
| GET/POST | `/api/notifications`, `/notifications/read-all`, `/notifications/:id/read` | Notifications |
| GET/POST/DELETE | `/api/formulas` | Calibration formula bank (POST replaces a formula with the same label) |
| POST | `/api/formulas/fit` | Least-squares fit from `{raw,value}` points |
| PUT | `/api/devices/:deviceId/modules/:moduleId/ports/:portId/formula` | Assign a port's calibration formula (`{ formulaLabel }`, `null` clears) |
| PATCH | `/api/devices/:deviceId/modules/:moduleId/ports/:portId` | Port label, unit, range and safe band (Edit Sensor) |
| GET/POST/DELETE | `/api/sensor-profiles` | Saved sensor profiles |
| GET/PUT | `/api/map-sensors` | Interactive-map sensor placements |
| GET/PUT/DELETE | `/api/map-profiles` | Saved map layouts ("Save as Profile") |
| POST | `/api/ingest/telemetry` | Ingest a `tlm` payload (broker-free) |
| POST | `/api/ingest/discovery` | Ingest a `dsc` payload (broker-free) |
| GET  | `/api/health` | Liveness |

## Live MQTT (optional)

Set `MQTT_URL` (+ credentials) in `.env` to also subscribe to
`telemetry/{appId}/+` and `discovery/{appId}/+/init`. Unset, the server runs
fine on HTTP ingest alone.

## ⚠ Spec vs. firmware discrepancy

Your frozen spec and your current firmware disagree on port health codes:

| Code | Frozen spec | firmware `evaluate_port_status()` |
|------|-------------|-----------------------------------|
| 1 | CELLULAR_ACTIVE | open circuit |
| 2 | I2C_BUS_TIMEOUT | saturation/overflow |
| 3 | DRV_THERMAL_SHUTDOWN | I²C timeout |
| 5 | PORT_OPEN_CIRCUIT | (unused) |

The firmware also omits `sid`, `q`, and the `st` block and hardcodes
`tid:"tenant-123"`. Ingest tolerates the missing fields, and
`STATUS_PROFILE=spec|firmware` (in `.env`) picks which code table to trust.
Reconcile the firmware to the frozen spec before this matters in production —
it's a single mapping table in `status.js`.
