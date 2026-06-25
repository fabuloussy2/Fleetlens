"""
Fleet Operational Intelligence Platform
Orchestrator: Multi-Engine Intelligence Runner

Executes all three detection engines against the same dataset,
merges findings per vehicle, applies cross-engine confidence
escalation, and produces a single unified fleet anomaly report.

Cross-engine logic:
    If Engine 01 (Fuel) AND Engine 02 (Ghost Trip) both flag
    the same vehicle → confidence escalates to CONFIRMED
    (fuel records + GPS movement are independent data streams,
    so agreement between them is near-irrefutable evidence)

Output:
    - Terminal report (priority-sorted by risk)
    - Unified anomaly objects ready for API / dashboard
    - Ground truth accuracy across all engines combined
"""

import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dataclasses import dataclass, field, asdict
from datetime import datetime
from enum import Enum
from typing import Optional

from engines.fuel_anomaly_engine       import FuelAnomalyEngine,        RiskLevel  as FuelRisk
from engines.ghost_trip_engine         import GhostTripEngine,           GhostRisk  as GhostRisk
from engines.maintenance_fraud_engine  import MaintenanceFraudEngine,    MaintRisk  as MaintRisk

import pandas as pd


# ─────────────────────────────────────────────────────────────────────
# UNIFIED RISK SCALE
# ─────────────────────────────────────────────────────────────────────

RISK_ORDER = ["CRITICAL", "HIGH", "MEDIUM", "LOW", "CLEAR"]

def escalate_risk(base_risk: str, multi_engine: bool) -> str:
    """
    Escalate risk one level when multiple engines agree on a vehicle.
    CRITICAL stays CRITICAL. MEDIUM → HIGH. HIGH → CRITICAL.
    """
    if not multi_engine:
        return base_risk
    idx = RISK_ORDER.index(base_risk)
    return RISK_ORDER[max(0, idx - 1)]


# ─────────────────────────────────────────────────────────────────────
# UNIFIED ANOMALY OBJECT
# ─────────────────────────────────────────────────────────────────────

@dataclass
class UnifiedVehicleAnomaly:
    """
    Single vehicle's complete intelligence profile across all engines.
    This is the object the API and dashboard will consume.
    """
    vehicle_id:         str
    driver_name:        str
    profile_assignment: str

    # Engine findings
    fuel_risk:          str   # CLEAR if not flagged
    ghost_risk:         str
    maint_risk:         str

    # Unified output
    unified_risk:       str   # worst risk across all engines (possibly escalated)
    engines_triggered:  list  # which engines fired
    engine_count:       int   # number of engines that flagged this vehicle
    confidence:         str   # CONFIRMED / HIGH / MEDIUM / LOW
    anomaly_detected:   bool

    # Evidence from each engine
    fuel_evidence:      str
    ghost_evidence:     str
    maint_evidence:     str

    # Financial impact
    estimated_fraud_ngn: float

    # Action
    recommendation:     str
    priority_rank:      int   # 1 = most urgent in fleet

    # Metadata
    generated_at:       str = field(
        default_factory=lambda: datetime.now().isoformat()
    )

    def to_dict(self):
        return asdict(self)


# ─────────────────────────────────────────────────────────────────────
# ORCHESTRATOR
# ─────────────────────────────────────────────────────────────────────

class FleetIntelligenceOrchestrator:
    """
    Runs all three detection engines and merges their findings
    into a single unified fleet anomaly report.
    """

    def __init__(self, dataset_path: str):
        self.dataset_path  = dataset_path
        self.fuel_engine   = FuelAnomalyEngine(dataset_path)
        self.ghost_engine  = GhostTripEngine(dataset_path)
        self.maint_engine  = MaintenanceFraudEngine(dataset_path)
        self.ground_truth  = None
        self._vehicle_ids  = []

    def load(self) -> "FleetIntelligenceOrchestrator":
        self.fuel_engine.load()
        self.ghost_engine.load()
        self.maint_engine.load()
        df_fleet = pd.read_excel(self.dataset_path, sheet_name="Fleet_Baseline")
        self._vehicle_ids = df_fleet["Vehicle_ID"].tolist()
        try:
            self.ground_truth = pd.read_excel(
                self.dataset_path, sheet_name="Anomaly_Ground_Truth"
            )
        except Exception:
            pass
        return self

    # ── Run All Engines ───────────────────────────────────────────────

    def run(self) -> list[UnifiedVehicleAnomaly]:
        """
        Execute all three engines. Merge per vehicle. Apply
        cross-engine escalation. Return priority-ranked list.
        """
        fuel_reports  = {r.vehicle_id: r for r in self.fuel_engine.run()}
        ghost_reports = {r.vehicle_id: r for r in self.ghost_engine.run()}
        maint_reports = {r.vehicle_id: r for r in self.maint_engine.run()}

        results = []

        for vid in self._vehicle_ids:
            fr = fuel_reports.get(vid)
            gr = ghost_reports.get(vid)
            mr = maint_reports.get(vid)

            if not fr:
                continue

            # ── Per-engine risk strings ───────────────────────────────
            fuel_risk  = fr.risk_level.value  if fr else "CLEAR"
            ghost_risk = gr.risk_level.value  if gr else "CLEAR"
            maint_risk = mr.risk_level.value  if mr else "CLEAR"

            # ── Which engines fired? ──────────────────────────────────
            # Only count HIGH and CRITICAL as "triggered" for escalation
            engines_triggered = []
            if fr and fr.anomaly_detected and fuel_risk  in ("CRITICAL","HIGH"):
                engines_triggered.append("FUEL")
            if gr and gr.anomaly_detected and ghost_risk in ("CRITICAL","HIGH"):
                engines_triggered.append("GHOST_TRIP")
            if mr and mr.anomaly_detected and maint_risk in ("CRITICAL","HIGH"):
                engines_triggered.append("MAINTENANCE")

            engine_count = len(engines_triggered)
            anomaly_detected = engine_count > 0 or any([
                fr and fr.anomaly_detected and fuel_risk == "MEDIUM",
                gr and gr.anomaly_detected and ghost_risk == "MEDIUM",
                mr and mr.anomaly_detected and maint_risk == "MEDIUM",
            ])

            if not anomaly_detected:
                continue

            # ── Worst single-engine risk ──────────────────────────────
            all_risks = [fuel_risk, ghost_risk, maint_risk]
            worst = min(all_risks, key=lambda r: RISK_ORDER.index(r))

            # ── Cross-engine escalation ───────────────────────────────
            multi = engine_count >= 2
            unified_risk = escalate_risk(worst, multi)

            # ── Confidence ───────────────────────────────────────────
            if engine_count >= 2:
                confidence = "CONFIRMED"
            elif engine_count == 1 and worst in ("CRITICAL","HIGH"):
                confidence = "HIGH"
            else:
                confidence = "MEDIUM"

            # ── Evidence strings ─────────────────────────────────────
            fuel_ev  = fr.evidence_summary  if fr and fr.anomaly_detected else "No fuel anomaly detected."
            ghost_ev = gr.evidence_summary  if gr and gr.anomaly_detected else "No ghost trip detected."
            maint_ev = mr.evidence_summary  if mr and mr.anomaly_detected else "No maintenance fraud detected."

            # ── Financial impact ─────────────────────────────────────
            fraud_ngn = getattr(mr, "estimated_fraudulent_spend_ngn", 0.0) or 0.0

            # ── Recommendation ───────────────────────────────────────
            if confidence == "CONFIRMED":
                rec = (
                    "CONFIRMED FRAUD — Multiple independent engines agree. "
                    "Immediate management escalation required. "
                    "Do not alert driver until investigation is complete."
                )
            elif unified_risk == "CRITICAL":
                rec = "IMMEDIATE ACTION: Suspend vehicle pending investigation."
            elif unified_risk == "HIGH":
                rec = "ESCALATE: Supervisor review within 24 hours."
            else:
                rec = "MONITOR: Flag for next audit cycle."

            results.append(UnifiedVehicleAnomaly(
                vehicle_id=vid,
                driver_name=fr.driver_name,
                profile_assignment=fr.profile_assignment,
                fuel_risk=fuel_risk,
                ghost_risk=ghost_risk,
                maint_risk=maint_risk,
                unified_risk=unified_risk,
                engines_triggered=engines_triggered,
                engine_count=engine_count,
                confidence=confidence,
                anomaly_detected=anomaly_detected,
                fuel_evidence=fuel_ev,
                ghost_evidence=ghost_ev,
                maint_evidence=maint_ev,
                estimated_fraud_ngn=fraud_ngn,
                recommendation=rec,
                priority_rank=0,
            ))

        # ── Priority ranking ─────────────────────────────────────────
        def sort_key(a):
            return (
                RISK_ORDER.index(a.unified_risk),
                -a.engine_count,
                ["CONFIRMED","HIGH","MEDIUM","LOW"].index(a.confidence)
            )

        results.sort(key=sort_key)
        for i, r in enumerate(results, 1):
            r.priority_rank = i

        return results

    # ── Ground Truth Validation ───────────────────────────────────────

    def validate(self, results: list[UnifiedVehicleAnomaly]) -> dict:
        """
        Cross-engine ground truth accuracy.
        Counts a vehicle as correctly detected if ANY engine caught it
        at HIGH or CRITICAL.
        """
        if self.ground_truth is None:
            return {"error": "No ground truth sheet."}

        gt_fraud = self.ground_truth[
            self.ground_truth["Is_Intentional_Fraud"] == True
        ]
        known    = set(gt_fraud["Vehicle_ID"].tolist())
        detected = {
            r.vehicle_id for r in results
            if r.unified_risk in ("CRITICAL","HIGH","CONFIRMED")
        }

        tp = known & detected
        fp = detected - known
        fn = known - detected
        p  = len(tp)/len(detected) if detected else 0
        r  = len(tp)/len(known)    if known    else 0
        f1 = 2*p*r/(p+r)           if (p+r)   else 0

        return {
            "known_fraud_vehicles": sorted(known),
            "detected_vehicles":    sorted(detected),
            "true_positives":       sorted(tp),
            "false_positives":      sorted(fp),
            "false_negatives":      sorted(fn),
            "precision":            round(p  * 100, 1),
            "recall":               round(r  * 100, 1),
            "f1_score":             round(f1 * 100, 1),
        }
