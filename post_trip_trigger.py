"""
Fleet Operational Intelligence Platform
Post-Trip Intelligence Trigger

Called automatically when a driver closes a trip.
Runs all three detection engines on that vehicle's data
and writes anomaly flags to the database immediately.

This is the event-driven intelligence loop:

    Driver closes trip
         ↓
    post_trip_trigger(vehicle_id, trip_id)
         ↓
    Pull vehicle data from DB → pandas DataFrames
         ↓
    Run Fuel + Ghost Trip + Maintenance engines
         ↓
    Write anomaly flags to anomaly_flags table
         ↓
    Return structured alert to API (manager notified)

No waiting for 6am. Intelligence runs the moment the trip ends.
"""

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import uuid
import json
import pandas as pd
from datetime import datetime
from typing import Optional

from database.schema import get_connection, DB_PATH
from engines.fuel_anomaly_engine       import FuelAnomalyEngine,       RiskLevel  as FuelRisk
from engines.ghost_trip_engine         import GhostTripEngine,          GhostRisk  as GhostRisk
from engines.maintenance_fraud_engine  import MaintenanceFraudEngine,   MaintRisk  as MaintRisk


# ─────────────────────────────────────────────────────────────────────
# DB → DATAFRAME LOADERS
# These pull a single vehicle's data from the database
# and return the same DataFrame shape the engines expect
# ─────────────────────────────────────────────────────────────────────

def load_fleet_baseline(vehicle_id: str) -> pd.DataFrame:
    """Load single vehicle row as a one-row fleet baseline DataFrame."""
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                v.vehicle_id        AS Vehicle_ID,
                d.full_name         AS Driver_Name,
                v.baseline_kpl      AS Baseline_Efficiency_KPL,
                v.starting_odometer AS Starting_Odometer_KM,
                v.profile_assignment AS Profile_Assignment,
                v.dispatch_style    AS dispatch_style
            FROM vehicles v
            LEFT JOIN drivers d ON d.assigned_vehicle_id = v.vehicle_id
            WHERE v.vehicle_id = ?
        """, (vehicle_id,)).fetchall()
    return pd.DataFrame([dict(r) for r in rows])


def load_fleet_baseline_all() -> pd.DataFrame:
    """Load all vehicles as fleet baseline DataFrame."""
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                v.vehicle_id        AS Vehicle_ID,
                d.full_name         AS Driver_Name,
                v.baseline_kpl      AS Baseline_Efficiency_KPL,
                v.starting_odometer AS Starting_Odometer_KM,
                v.profile_assignment AS Profile_Assignment
            FROM vehicles v
            LEFT JOIN drivers d ON d.assigned_vehicle_id = v.vehicle_id
        """).fetchall()
    return pd.DataFrame([dict(r) for r in rows])


def load_fuel_transactions(vehicle_id: str) -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                transaction_id  AS Fuel_Transaction_ID,
                vehicle_id      AS Vehicle_ID,
                timestamp       AS Timestamp,
                volume_liters   AS Volume_Liters,
                cost_per_liter_ngn AS Cost_Per_Liter_NGN,
                total_cost_ngn  AS Total_Paid_NGN,
                odometer_km     AS Odometer_Reading,
                fuel_station    AS Fuel_Station
            FROM fuel_transactions
            WHERE vehicle_id = ?
            ORDER BY timestamp
        """, (vehicle_id,)).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df


def load_fuel_all() -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                transaction_id  AS Fuel_Transaction_ID,
                vehicle_id      AS Vehicle_ID,
                timestamp       AS Timestamp,
                volume_liters   AS Volume_Liters,
                cost_per_liter_ngn AS Cost_Per_Liter_NGN,
                total_cost_ngn  AS Total_Paid_NGN,
                odometer_km     AS Odometer_Reading,
                fuel_station    AS Fuel_Station
            FROM fuel_transactions
            ORDER BY vehicle_id, timestamp
        """).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df


def load_trips(vehicle_id: str) -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                trip_id             AS Trip_ID,
                vehicle_id          AS Vehicle_ID,
                d.full_name         AS Driver_Name,
                origin              AS Origin,
                destination         AS Destination,
                paper_distance_km   AS Paper_Distance_KM,
                start_time          AS Start_Time,
                end_time            AS End_Time,
                t.status             AS Status
            FROM trips t
            LEFT JOIN drivers d ON d.assigned_vehicle_id = t.vehicle_id
            WHERE t.vehicle_id = ?
            ORDER BY start_time
        """, (vehicle_id,)).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Start_Time"] = pd.to_datetime(df["Start_Time"])
        df["End_Time"]   = pd.to_datetime(df["End_Time"])
    return df


def load_trips_all() -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                trip_id             AS Trip_ID,
                vehicle_id          AS Vehicle_ID,
                d.full_name         AS Driver_Name,
                origin              AS Origin,
                destination         AS Destination,
                paper_distance_km   AS Paper_Distance_KM,
                start_time          AS Start_Time,
                end_time            AS End_Time,
                t.status             AS Status
            FROM trips t
            LEFT JOIN drivers d ON d.assigned_vehicle_id = t.vehicle_id
            ORDER BY t.vehicle_id, start_time
        """).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Start_Time"] = pd.to_datetime(df["Start_Time"])
        df["End_Time"]   = pd.to_datetime(df["End_Time"])
    return df


def load_gps(vehicle_id: str) -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                event_id        AS Event_ID,
                vehicle_id      AS Vehicle_ID,
                timestamp       AS Timestamp,
                lat             AS Lat,
                lng             AS Lng,
                speed_kph       AS Speed_KPH,
                ignition_signal AS Ignition_Signal,
                signal_quality  AS Signal_Quality,
                dropout_reason  AS Dropout_Reason
            FROM gps_events
            WHERE vehicle_id = ?
            ORDER BY timestamp
        """, (vehicle_id,)).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df


def load_gps_all() -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                event_id        AS Event_ID,
                vehicle_id      AS Vehicle_ID,
                timestamp       AS Timestamp,
                lat             AS Lat,
                lng             AS Lng,
                speed_kph       AS Speed_KPH,
                ignition_signal AS Ignition_Signal,
                signal_quality  AS Signal_Quality,
                dropout_reason  AS Dropout_Reason
            FROM gps_events
            ORDER BY vehicle_id, timestamp
        """).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df


def load_maintenance(vehicle_id: str) -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                maintenance_id  AS Maintenance_ID,
                vehicle_id      AS Vehicle_ID,
                timestamp       AS Timestamp,
                reported_issue  AS Reported_Issue,
                action_executed AS Action_Executed,
                parts_cost_ngn  AS Parts_Cost_NGN,
                labor_cost_ngn  AS Labor_Cost_NGN,
                downtime_hours  AS Downtime_Hours
            FROM maintenance_events
            WHERE vehicle_id = ?
            ORDER BY timestamp
        """, (vehicle_id,)).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df


def load_maintenance_all() -> pd.DataFrame:
    with get_connection(DB_PATH) as conn:
        rows = conn.execute("""
            SELECT
                maintenance_id  AS Maintenance_ID,
                vehicle_id      AS Vehicle_ID,
                timestamp       AS Timestamp,
                reported_issue  AS Reported_Issue,
                action_executed AS Action_Executed,
                parts_cost_ngn  AS Parts_Cost_NGN,
                labor_cost_ngn  AS Labor_Cost_NGN,
                downtime_hours  AS Downtime_Hours
            FROM maintenance_events
            ORDER BY vehicle_id, timestamp
        """).fetchall()
    df = pd.DataFrame([dict(r) for r in rows])
    if not df.empty:
        df["Timestamp"] = pd.to_datetime(df["Timestamp"])
    return df


# ─────────────────────────────────────────────────────────────────────
# DB-NATIVE ENGINE WRAPPERS
# Engines normally read from Excel files.
# These wrappers feed them DataFrames from the database instead.
# ─────────────────────────────────────────────────────────────────────

def run_fuel_engine_on_vehicle(vehicle_id: str):
    """Run fuel anomaly engine on one vehicle using DB data."""
    df_fleet = load_fleet_baseline_all()
    df_fuel  = load_fuel_all()

    engine = FuelAnomalyEngine.__new__(FuelAnomalyEngine)
    engine.dataset_path = None
    engine.df_fleet     = df_fleet
    engine.df_fuel      = df_fuel
    engine.ground_truth = None
    engine._loaded      = True

    reports = engine.run()
    return next((r for r in reports if r.vehicle_id == vehicle_id), None)


def run_ghost_engine_on_vehicle(vehicle_id: str):
    """Run ghost trip engine on one vehicle using DB data."""
    df_fleet = load_fleet_baseline_all()
    df_trips = load_trips_all()
    df_gps   = load_gps_all()

    engine = GhostTripEngine.__new__(GhostTripEngine)
    engine.dataset_path = None
    engine.df_fleet     = df_fleet
    engine.df_trips     = df_trips
    engine.df_gps       = df_gps
    engine.ground_truth = None

    return engine._analyse_vehicle(vehicle_id)


def run_maintenance_engine_on_vehicle(vehicle_id: str):
    """Run maintenance fraud engine on one vehicle using DB data."""
    df_fleet = load_fleet_baseline_all()
    df_maint = load_maintenance_all()

    engine = MaintenanceFraudEngine.__new__(MaintenanceFraudEngine)
    engine.dataset_path = None
    engine.df_fleet     = df_fleet
    engine.df_maint     = df_maint
    engine.df_odo       = None
    engine.ground_truth = None

    return engine._analyse_vehicle(vehicle_id)


# ─────────────────────────────────────────────────────────────────────
# RISK HELPERS
# ─────────────────────────────────────────────────────────────────────

RISK_ORDER = ["CRITICAL", "HIGH", "MEDIUM", "LOW", "CLEAR"]

def worst_risk(*risks: str) -> str:
    valid = [r for r in risks if r in RISK_ORDER]
    return min(valid, key=lambda r: RISK_ORDER.index(r)) if valid else "CLEAR"

def escalate(risk: str, multi_engine: bool) -> str:
    if not multi_engine or risk == "CRITICAL":
        return risk
    idx = RISK_ORDER.index(risk)
    return RISK_ORDER[max(0, idx - 1)]


# ─────────────────────────────────────────────────────────────────────
# WRITE ANOMALY TO DATABASE
# ─────────────────────────────────────────────────────────────────────

def write_anomaly_flag(
    vehicle_id:       str,
    trip_id:          Optional[str],
    engine_name:      str,
    anomaly_type:     str,
    severity:         str,
    confidence:       str,
    evidence:         dict,
    estimated_loss:   float,
    engines_triggered: list,
    recommendation:   str,
) -> str:
    """Write a single anomaly flag to the database. Returns anomaly_id."""
    anomaly_id = f"ANM-{uuid.uuid4().hex[:8].upper()}"

    with get_connection(DB_PATH) as conn:
        # Get driver_id for this vehicle
        driver = conn.execute(
            "SELECT driver_id FROM drivers WHERE assigned_vehicle_id=?",
            (vehicle_id,)
        ).fetchone()
        driver_id = driver["driver_id"] if driver else None

        conn.execute("""
            INSERT INTO anomaly_flags (
                anomaly_id, vehicle_id, driver_id, detected_at,
                engine, anomaly_type, severity, confidence,
                evidence_json, estimated_loss_ngn,
                engines_triggered, engine_count,
                recommendation, status, created_at
            ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """, (
            anomaly_id, vehicle_id, driver_id,
            datetime.now().isoformat(),
            engine_name, anomaly_type, severity, confidence,
            json.dumps(evidence),
            estimated_loss,
            json.dumps(engines_triggered),
            len(engines_triggered),
            recommendation,
            "OPEN",
            datetime.now().isoformat()
        ))
        conn.commit()

    return anomaly_id


# ─────────────────────────────────────────────────────────────────────
# MAIN TRIGGER FUNCTION
# ─────────────────────────────────────────────────────────────────────

def post_trip_trigger(vehicle_id: str, trip_id: str) -> dict:
    """
    Called when a driver closes a trip.

    Runs all 3 engines on the vehicle, writes any anomaly flags
    to the database, and returns a structured alert summary.

    This function is called from:
        - API: POST /ingest/trip/close
        - Scheduler: after batch run per vehicle
    """
    print(f"  [POST-TRIP] Analysing {vehicle_id} after trip {trip_id}...")
    started = datetime.now()

    anomalies_found = []
    engines_fired   = []

    # ── ENGINE 01: Fuel Anomaly ───────────────────────────────────────
    try:
        fuel_report = run_fuel_engine_on_vehicle(vehicle_id)
        if fuel_report and fuel_report.anomaly_detected and \
                fuel_report.risk_level.value in ("CRITICAL", "HIGH"):
            engines_fired.append("FUEL_ANOMALY")
            a_id = write_anomaly_flag(
                vehicle_id=vehicle_id,
                trip_id=trip_id,
                engine_name="FUEL_ANOMALY",
                anomaly_type=fuel_report.fraud_pattern.value,
                severity=fuel_report.risk_level.value,
                confidence=fuel_report.confidence,
                evidence={
                    "avg_observed_kpl":         fuel_report.avg_observed_kpl,
                    "baseline_kpl":             fuel_report.baseline_kpl,
                    "worst_deviation_pct":      fuel_report.worst_event_deviation_pct,
                    "flagged_events":           fuel_report.flagged_event_count,
                    "total_events":             fuel_report.total_valid_events,
                    "summary":                  fuel_report.evidence_summary,
                    "flagged_transactions":     fuel_report.flagged_events[:3],
                },
                estimated_loss=0.0,
                engines_triggered=["FUEL_ANOMALY"],
                recommendation=fuel_report.recommendation,
            )
            anomalies_found.append({
                "anomaly_id": a_id,
                "engine":     "FUEL_ANOMALY",
                "severity":   fuel_report.risk_level.value,
                "pattern":    fuel_report.fraud_pattern.value,
                "confidence": fuel_report.confidence,
            })
    except Exception as e:
        print(f"    [FUEL ENGINE ERROR] {e}")

    # ── ENGINE 02: Ghost Trip ─────────────────────────────────────────
    try:
        ghost_report = run_ghost_engine_on_vehicle(vehicle_id)
        if ghost_report and ghost_report.anomaly_detected and \
                ghost_report.risk_level.value in ("CRITICAL", "HIGH"):
            engines_fired.append("GHOST_TRIP")
            flagged_trips = [
                {
                    "trip_id":          inv.trip_id,
                    "date":             inv.date,
                    "declared_dest":    inv.declared_destination,
                    "gps_nearest_city": inv.gps_nearest_city,
                    "deviation_km":     inv.gps_dist_to_declared_dest_km,
                    "evidence":         inv.evidence_notes,
                }
                for inv in ghost_report.trip_investigations
                if inv.anomaly_detected
            ]
            a_id = write_anomaly_flag(
                vehicle_id=vehicle_id,
                trip_id=trip_id,
                engine_name="GHOST_TRIP",
                anomaly_type=ghost_report.pattern.value,
                severity=ghost_report.risk_level.value,
                confidence=ghost_report.confidence,
                evidence={
                    "flagged_trips":  flagged_trips,
                    "summary":        ghost_report.evidence_summary,
                },
                estimated_loss=0.0,
                engines_triggered=["GHOST_TRIP"],
                recommendation=ghost_report.recommendation,
            )
            anomalies_found.append({
                "anomaly_id": a_id,
                "engine":     "GHOST_TRIP",
                "severity":   ghost_report.risk_level.value,
                "pattern":    ghost_report.pattern.value,
                "confidence": ghost_report.confidence,
            })
    except Exception as e:
        print(f"    [GHOST ENGINE ERROR] {e}")

    # ── ENGINE 03: Maintenance Fraud ──────────────────────────────────
    try:
        maint_report = run_maintenance_engine_on_vehicle(vehicle_id)
        if maint_report and maint_report.anomaly_detected and \
                maint_report.risk_level.value in ("CRITICAL", "HIGH"):
            engines_fired.append("MAINTENANCE_FRAUD")
            a_id = write_anomaly_flag(
                vehicle_id=vehicle_id,
                trip_id=trip_id,
                engine_name="MAINTENANCE_FRAUD",
                anomaly_type=maint_report.pattern.value,
                severity=maint_report.risk_level.value,
                confidence=maint_report.confidence,
                evidence={
                    "flags":   [
                        {"id_a": f.maintenance_id_a,
                         "id_b": f.maintenance_id_b,
                         "issue": f.issue,
                         "evidence": f.evidence}
                        for f in maint_report.flags
                    ],
                    "summary": maint_report.evidence_summary,
                },
                estimated_loss=maint_report.estimated_fraudulent_spend_ngn,
                engines_triggered=["MAINTENANCE_FRAUD"],
                recommendation=maint_report.recommendation,
            )
            anomalies_found.append({
                "anomaly_id":         a_id,
                "engine":             "MAINTENANCE_FRAUD",
                "severity":           maint_report.risk_level.value,
                "pattern":            maint_report.pattern.value,
                "confidence":         maint_report.confidence,
                "estimated_loss_ngn": maint_report.estimated_fraudulent_spend_ngn,
            })
    except Exception as e:
        print(f"    [MAINTENANCE ENGINE ERROR] {e}")

    # ── CROSS-ENGINE ESCALATION ───────────────────────────────────────
    # If 2+ engines fired on the same vehicle → CONFIRMED FRAUD
    if len(engines_fired) >= 2:
        # Write a combined CONFIRMED flag
        all_severities = [a["severity"] for a in anomalies_found]
        combined_severity = worst_risk(*all_severities)
        escalated = escalate(combined_severity, multi_engine=True)

        a_id = write_anomaly_flag(
            vehicle_id=vehicle_id,
            trip_id=trip_id,
            engine_name="ORCHESTRATOR",
            anomaly_type="CONFIRMED_FRAUD",
            severity=escalated,
            confidence="CONFIRMED",
            evidence={
                "engines_triggered": engines_fired,
                "individual_flags":  anomalies_found,
                "note": "Multiple independent engines agree. High confidence.",
            },
            estimated_loss=sum(
                a.get("estimated_loss_ngn", 0) for a in anomalies_found
            ),
            engines_triggered=engines_fired,
            recommendation=(
                "CONFIRMED FRAUD — Multiple independent engines agree. "
                "Immediate management escalation. "
                "Do not alert driver until investigation is complete."
            ),
        )
        anomalies_found.append({
            "anomaly_id": a_id,
            "engine":     "ORCHESTRATOR",
            "severity":   escalated,
            "pattern":    "CONFIRMED_FRAUD",
            "confidence": "CONFIRMED",
        })

    elapsed = (datetime.now() - started).total_seconds()

    return {
        "vehicle_id":       vehicle_id,
        "trip_id":          trip_id,
        "analysis_complete": True,
        "elapsed_seconds":  round(elapsed, 2),
        "engines_run":      3,
        "engines_triggered": engines_fired,
        "anomalies_found":  len([a for a in anomalies_found
                                  if a["engine"] != "ORCHESTRATOR"]),
        "confirmed_fraud":  any(a["confidence"] == "CONFIRMED"
                                for a in anomalies_found),
        "alerts":           anomalies_found,
        "action_required":  len(engines_fired) > 0,
    }


# ─────────────────────────────────────────────────────────────────────
# CONFIGURABLE SCHEDULER
# ─────────────────────────────────────────────────────────────────────

class FleetScheduler:
    """
    Intelligent batch scheduler.
    Instead of a fixed 6am run, triggers based on:
        1. Fleet activity rhythm (last trip ends + buffer)
        2. Configurable window per company
        3. Manual override via API

    Usage:
        scheduler = FleetScheduler(company_id="COMP-001")
        scheduler.set_batch_window(start_hour=22, end_hour=23)
        scheduler.run_if_due()
    """

    def __init__(self, company_id: str = "COMP-001"):
        self.company_id   = company_id
        self.batch_hour   = 22   # default: 10pm (after most trips end)
        self.batch_minute = 0

    def set_batch_window(self, start_hour: int, end_hour: int = None):
        """
        Set the nightly batch run hour.
        Each company can configure their own based on their operation.

        Examples:
            Day freight company:   set_batch_window(21)   # 9pm
            Night freight company: set_batch_window(6)    # 6am
            24hr operation:        use trip-close trigger only
        """
        self.batch_hour = start_hour
        print(f"  Batch scheduled for {start_hour:02d}:00 daily "
              f"(company: {self.company_id})")

    def last_trip_end_hour(self) -> Optional[int]:
        """Find what hour most trips end for this fleet."""
        with get_connection(DB_PATH) as conn:
            row = conn.execute("""
                SELECT strftime('%H', end_time) as end_hour, COUNT(*) as cnt
                FROM trips
                WHERE status='COMPLETED' AND end_time IS NOT NULL
                GROUP BY end_hour
                ORDER BY cnt DESC
                LIMIT 1
            """).fetchone()
        return int(row["end_hour"]) if row else None

    def recommended_batch_hour(self) -> int:
        """
        Auto-detect the best batch time based on fleet rhythm.
        Runs 2 hours after the peak trip-end hour.
        """
        peak_hour = self.last_trip_end_hour()
        if peak_hour is None:
            return 22   # fallback default
        recommended = (peak_hour + 2) % 24
        print(f"  Peak trip end hour: {peak_hour:02d}:00")
        print(f"  Recommended batch:  {recommended:02d}:00 "
              f"(2 hours after peak)")
        return recommended

    def run_now(self) -> dict:
        """Run fleet-wide batch analysis on all vehicles."""
        from orchestrator import FleetIntelligenceOrchestrator

        # For DB-backed runs, use the Excel file as data source
        # (future: engines will read directly from DB)
        DATASET = os.path.join(
            os.path.dirname(__file__), "data",
            "Fleet_Intelligence_Enhanced_v2.xlsx"
        )

        print(f"\n[SCHEDULER] Running fleet-wide batch analysis...")
        orch    = FleetIntelligenceOrchestrator(DATASET).load()
        results = orch.run()

        anomaly_count = len([r for r in results if r.anomaly_detected])
        confirmed     = len([r for r in results if r.confidence == "CONFIRMED"])

        return {
            "batch_completed_at": datetime.now().isoformat(),
            "vehicles_scanned":   len(results),
            "anomalies_detected": anomaly_count,
            "confirmed_fraud":    confirmed,
            "triggered_by":       "SCHEDULER",
        }


# ─────────────────────────────────────────────────────────────────────
# QUICK TEST
# ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=== POST-TRIP TRIGGER TEST ===\n")

    # Test on the known siphoning vehicle
    result = post_trip_trigger("LAG-XA-212", "TRIP-26-1676")

    print(f"\nVehicle  : {result['vehicle_id']}")
    print(f"Trip     : {result['trip_id']}")
    print(f"Elapsed  : {result['elapsed_seconds']}s")
    print(f"Engines triggered: {result['engines_triggered']}")
    print(f"Anomalies found  : {result['anomalies_found']}")
    print(f"Confirmed fraud  : {result['confirmed_fraud']}")
    print(f"Action required  : {result['action_required']}")

    if result['alerts']:
        print(f"\nAlerts:")
        for a in result['alerts']:
            print(f"  [{a['severity']}] {a['engine']} — {a['pattern']} "
                  f"(confidence: {a['confidence']})")
            print(f"    ID: {a['anomaly_id']}")

    print("\n=== SCHEDULER RECOMMENDATION TEST ===\n")
    scheduler = FleetScheduler("COMP-001")
    recommended = scheduler.recommended_batch_hour()
    scheduler.set_batch_window(recommended)

    # Check what's now in the DB
    from database.schema import get_connection, DB_PATH
    with get_connection(DB_PATH) as conn:
        count = conn.execute(
            "SELECT COUNT(*) FROM anomaly_flags"
        ).fetchone()[0]
    print(f"\nAnomaly flags in database: {count}")
