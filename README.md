# Fleetlens — Fleetlens

## What This Is
A multi-engine operational intelligence system that detects financial
leakage in fleet operations across fuel, GPS movement, and maintenance streams.

## Project Structure

```
fleet_platform/
├── api/
│   └── main.py              ← FastAPI backend (GPS, fuel, trip ingestion + dashboard)
├── database/
│   ├── schema.py            ← SQLite schema + seeder from Excel
│   └── fleet_intelligence.db ← Database (created after setup)
├── engines/
│   ├── fuel_anomaly_engine.py      ← Engine 01 ✅
│   ├── ghost_trip_engine.py        ← Engine 02 ✅
│   └── maintenance_fraud_engine.py ← Engine 03 ✅
├── orchestrator.py          ← Runs all 3 engines, unified report ✅
├── scripts/
│   └── run_orchestrator.py  ← Terminal report runner
├── data/
│   └── Fleet_Intelligence_Enhanced_v2.xlsx
├── tests/
│   └── test_fuel_engine.py
└── docs/
    └── ARCHITECTURE.md
```

## Setup (VS Code)

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Create database + seed from Excel dataset
python database/schema.py

# 3. Run terminal report (all 3 engines)
python scripts/run_orchestrator.py

# 4. Start the API server
uvicorn api.main:app --reload --port 8000
# Then open: http://localhost:8000/docs
```

## API Endpoints

| Method | Endpoint | Purpose |
|--------|----------|---------|
| GET | /health | Database health check |
| GET | /fleet/summary | Manager morning report |
| POST | /ingest/gps | Receive GPS ping from driver app |
| POST | /ingest/gps/batch | Bulk GPS upload (after coverage gap) |
| POST | /ingest/trip/open | Driver starts a trip |
| POST | /ingest/trip/close | Driver closes a trip |
| POST | /ingest/fuel | Log fuel transaction |
| POST | /ingest/explanation | Driver submits anomaly explanation |
| GET | /anomalies | All open anomaly flags |
| GET | /anomalies/{id} | Single anomaly detail |
| PATCH | /anomalies/{id}/resolve | Manager resolves anomaly |
| POST | /run/orchestrator | Trigger full fleet scan |
| GET | /run/history | Batch run history |

## Database Tables

| Table | Records | Purpose |
|-------|---------|---------|
| vehicles | 150 | Fleet baseline + KPL baselines |
| drivers | 150 | Driver profiles |
| trips | 777 | Trip manifests |
| gps_events | 7,337 | Physical movement truth |
| fuel_transactions | 516 | Fuel purchases |
| maintenance_events | 45 | Workshop records |
| odometer_logs | 563 | Multi-source odometer readings |
| anomaly_flags | - | Engine output (grows with each run) |
| batch_runs | - | Orchestrator audit log |

## Known Fraud in Dataset (Ground Truth)

| Vehicle | Fraud Type | Severity |
|---------|-----------|----------|
| LAG-XA-212 | Fuel siphoning (intermittent) | CRITICAL |
| LAG-XA-245 | Ghost trip — destination mismatch | CRITICAL |
| LAG-XA-288 | Duplicate maintenance invoice | CRITICAL |
| LAG-XA-225 | GPS device disabled during trip | HIGH |
| LAG-XA-230 | Odometer rollback tampering | HIGH |
| LAG-XA-255 | Duplicate fuel receipt | HIGH |
