"""
Fleet Operational Intelligence Platform
LLM Report Generator

Converts raw anomaly objects from the detection engines into
professional, plain-English investigation briefs for fleet managers.

Instead of:
    KPL deviation: -40.3% | Pattern: INTERMITTENT_THEFT | Confidence: HIGH

Fleet manager reads:
    "Okey Adeyemi's vehicle shows a recurring fuel consumption pattern
    consistent with systematic siphoning. Over 6 fuel events, 3 show
    consumption 35-48% above what the distance required..."

Uses the Anthropic API (claude-sonnet-4-6).
Runs after the orchestrator completes — generates one brief per
flagged vehicle plus an executive summary for the whole fleet.

Usage:
    python scripts/run_llm_report.py
"""

import sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import json
import requests
from datetime import datetime
from orchestrator import FleetIntelligenceOrchestrator, UnifiedVehicleAnomaly


ANTHROPIC_API_URL = "https://api.anthropic.com/v1/messages"
MODEL             = "claude-sonnet-4-6"

DATASET = os.path.join(
    os.path.dirname(__file__), "..", "data",
    "Fleet_Intelligence_Enhanced_v2.xlsx"
)


# ─────────────────────────────────────────────────────────────────────
# CORE LLM CALL
# ─────────────────────────────────────────────────────────────────────

def call_llm(prompt: str, max_tokens: int = 800) -> str:
    """Call Anthropic API and return plain text response."""
    response = requests.post(
        ANTHROPIC_API_URL,
        headers={"Content-Type": "application/json"},
        json={
            "model":      MODEL,
            "max_tokens": max_tokens,
            "messages":   [{"role": "user", "content": prompt}],
        },
        timeout=30,
    )
    if response.status_code != 200:
        return f"[API Error {response.status_code}: {response.text[:200]}]"

    data = response.json()
    return data["content"][0]["text"].strip()


# ─────────────────────────────────────────────────────────────────────
# VEHICLE INVESTIGATION BRIEF
# ─────────────────────────────────────────────────────────────────────

def build_vehicle_prompt(anomaly: UnifiedVehicleAnomaly) -> str:
    """
    Build a structured prompt for one vehicle's anomaly brief.
    Passes all raw engine data as context so the LLM can
    write an accurate, evidence-based narrative.
    """
    engines = ", ".join(anomaly.engines_triggered) if anomaly.engines_triggered else "Single engine"
    fraud_spend = (f"₦{anomaly.estimated_fraud_ngn:,.0f}"
                   if anomaly.estimated_fraud_ngn > 0 else "not yet quantified")

    return f"""You are writing a professional fleet investigation brief for a Nigerian logistics company.

A fleet intelligence system has flagged a vehicle. Write a concise, professional investigation brief
that a fleet manager can read in 60 seconds and immediately understand what happened, why it matters,
and what to do next.

VEHICLE DATA:
- Vehicle ID: {anomaly.vehicle_id}
- Driver: {anomaly.driver_name}
- Overall Risk: {anomaly.unified_risk}
- Confidence: {anomaly.confidence}
- Engines that flagged this vehicle: {engines}

FUEL ENGINE FINDINGS:
{anomaly.fuel_evidence}

GPS / GHOST TRIP ENGINE FINDINGS:
{anomaly.ghost_evidence}

MAINTENANCE ENGINE FINDINGS:
{anomaly.maint_evidence}

ESTIMATED FRAUDULENT SPEND: {fraud_spend}

Write the brief in this exact format:

VEHICLE: {anomaly.vehicle_id} | DRIVER: {anomaly.driver_name} | RISK: {anomaly.unified_risk}

WHAT HAPPENED:
[2-3 sentences explaining what the system detected in plain English.
Be specific — mention actual patterns, not just "anomaly detected".
Write as if explaining to a non-technical fleet manager.]

WHY THIS MATTERS:
[1-2 sentences on the financial or operational impact.
If fraud spend is quantified, mention it.
Connect to real business cost — fuel waste, asset wear, cash loss.]

EVIDENCE STRENGTH:
[1 sentence on why the system is confident — or not confident — in this finding.
Mention how many engines flagged it and what makes the evidence strong or weak.]

RECOMMENDED ACTION:
[1-2 specific, actionable steps the fleet manager should take TODAY.
Be direct. No vague recommendations.]

Keep the entire brief under 200 words. Use professional but plain language.
No technical jargon like "KPL deviation" or "haversine distance".
Write numbers in Nigerian context — use ₦ for currency, KM for distance."""


# ─────────────────────────────────────────────────────────────────────
# EXECUTIVE SUMMARY
# ─────────────────────────────────────────────────────────────────────

def build_executive_summary_prompt(
    results: list[UnifiedVehicleAnomaly],
    report_date: str
) -> str:
    """Build prompt for the morning executive summary."""

    critical_high = [r for r in results if r.unified_risk in ("CRITICAL","HIGH")]
    confirmed     = [r for r in results if r.confidence == "CONFIRMED"]
    total_fraud   = sum(r.estimated_fraud_ngn for r in results)
    medium        = [r for r in results if r.unified_risk == "MEDIUM"]

    top_cases = "\n".join([
        f"- {r.vehicle_id} ({r.driver_name}): {r.unified_risk} | "
        f"Engines: {', '.join(r.engines_triggered) or 'single'} | "
        f"Confidence: {r.confidence}"
        for r in critical_high[:5]
    ])

    return f"""You are writing the daily fleet intelligence morning briefing for a Nigerian logistics company.

DATE: {report_date}
FLEET SIZE: 150 vehicles

OVERNIGHT SCAN RESULTS:
- Total anomalies detected: {len(results)}
- CRITICAL / HIGH priority: {len(critical_high)} vehicles
- CONFIRMED fraud (multiple engines): {len(confirmed)} vehicles
- Under monitoring (MEDIUM): {len(medium)} vehicles
- Estimated quantified fraud exposure: ₦{total_fraud:,.0f}

TOP PRIORITY CASES:
{top_cases}

Write a professional morning briefing in this format:

FLEET INTELLIGENCE MORNING BRIEFING — {report_date}

OVERNIGHT SUMMARY:
[2-3 sentences. What does the overnight scan tell us about the fleet's health?
Be direct about the risk level. Mention confirmed fraud count prominently.]

IMMEDIATE PRIORITIES (Action required today):
[List the top 2-3 cases that need action TODAY. One line each.
Format: Vehicle ID — Driver name — What to do — Why urgent]

FINANCIAL EXPOSURE:
[1-2 sentences on the money at risk or already lost.
Make it concrete — ₦ amounts, not percentages.]

MONITORING WATCH:
[1 sentence on the medium-risk vehicles to watch this week.]

FLEET MANAGER NOTE:
[1 encouraging but realistic sentence about what this intelligence
means for the company's ability to protect its assets.]

Keep the entire briefing under 250 words.
Write for a senior fleet manager — direct, professional, action-oriented.
This is what they read with their morning tea before the day begins."""


# ─────────────────────────────────────────────────────────────────────
# MAIN REPORT RUNNER
# ─────────────────────────────────────────────────────────────────────

def generate_fleet_report(dataset_path: str = DATASET) -> dict:
    """
    Run orchestrator + generate full LLM report.
    Returns structured report dict with all briefs.
    """
    print("Running fleet intelligence scan...")
    orch    = FleetIntelligenceOrchestrator(dataset_path).load()
    results = orch.run()

    critical_high = [r for r in results if r.unified_risk in ("CRITICAL","HIGH")]
    report_date   = datetime.now().strftime("%A, %d %B %Y")

    print(f"Scan complete. {len(critical_high)} priority vehicles found.")
    print(f"Generating LLM report via Anthropic API...\n")

    report = {
        "generated_at":     datetime.now().isoformat(),
        "report_date":      report_date,
        "fleet_size":       150,
        "total_anomalies":  len(results),
        "critical_high":    len(critical_high),
        "confirmed_fraud":  len([r for r in results if r.confidence=="CONFIRMED"]),
        "executive_summary": "",
        "vehicle_briefs":   [],
    }

    # ── Executive Summary ─────────────────────────────────────────────
    print("Generating executive summary...")
    exec_prompt   = build_executive_summary_prompt(results, report_date)
    exec_summary  = call_llm(exec_prompt, max_tokens=600)
    report["executive_summary"] = exec_summary

    # ── Per-vehicle briefs (CRITICAL and HIGH only) ───────────────────
    for i, anomaly in enumerate(critical_high[:10], 1):   # cap at 10
        print(f"  Generating brief {i}/{min(len(critical_high),10)}: {anomaly.vehicle_id}...")
        prompt = build_vehicle_prompt(anomaly)
        brief  = call_llm(prompt, max_tokens=500)
        report["vehicle_briefs"].append({
            "vehicle_id":   anomaly.vehicle_id,
            "driver_name":  anomaly.driver_name,
            "risk_level":   anomaly.unified_risk,
            "confidence":   anomaly.confidence,
            "brief":        brief,
        })

    return report


# ─────────────────────────────────────────────────────────────────────
# TERMINAL DISPLAY
# ─────────────────────────────────────────────────────────────────────

def print_report(report: dict):
    BOLD="\033[1m"; RED="\033[91m"; YLW="\033[93m"
    GRN="\033[92m"; MAG="\033[95m"; RST="\033[0m"
    DIM="\033[2m"

    def divider(c="═", w=68): return c * w

    print()
    print(divider())
    print(f"{BOLD}  FLEET OPERATIONAL INTELLIGENCE — MORNING BRIEFING{RST}")
    print(f"  {report['report_date']}")
    print(divider())

    print(f"\n{BOLD}  EXECUTIVE SUMMARY{RST}")
    print(divider("─"))
    for line in report["executive_summary"].split("\n"):
        print(f"  {line}")

    print(f"\n{BOLD}  VEHICLE INVESTIGATION BRIEFS{RST}")
    print(divider("─"))

    for brief_data in report["vehicle_briefs"]:
        risk  = brief_data["risk_level"]
        conf  = brief_data["confidence"]
        col   = RED if risk == "CRITICAL" else YLW
        c_col = MAG if conf == "CONFIRMED" else col

        print()
        print(f"{col}{BOLD}{'─'*68}{RST}")
        print(f"{col}{BOLD}  {brief_data['vehicle_id']} | {brief_data['driver_name']}{RST}")
        print(f"  Risk: {col}{BOLD}{risk}{RST}  |  Confidence: {c_col}{BOLD}{conf}{RST}")
        print(f"{col}{BOLD}{'─'*68}{RST}")

        for line in brief_data["brief"].split("\n"):
            print(f"  {line}")

    print()
    print(divider())
    print(f"{DIM}  Generated by Fleet Intelligence Platform | "
          f"Powered by Claude Sonnet | {report['generated_at'][:19]}{RST}")
    print(divider())
    print()


# ─────────────────────────────────────────────────────────────────────
# SAVE REPORT TO FILE
# ─────────────────────────────────────────────────────────────────────

def save_report(report: dict, output_dir: str = None):
    """Save report as JSON and plain text."""
    if output_dir is None:
        output_dir = os.path.join(
            os.path.dirname(__file__), "..", "outputs"
        )
    os.makedirs(output_dir, exist_ok=True)

    date_str  = datetime.now().strftime("%Y%m%d_%H%M")
    json_path = os.path.join(output_dir, f"fleet_report_{date_str}.json")
    txt_path  = os.path.join(output_dir, f"fleet_report_{date_str}.txt")

    with open(json_path, "w") as f:
        json.dump(report, f, indent=2)

    with open(txt_path, "w", encoding="utf-8") as f:
        f.write(f"FLEET INTELLIGENCE REPORT — {report['report_date']}\n")
        f.write("="*70 + "\n\n")
        f.write("EXECUTIVE SUMMARY\n")
        f.write("-"*70 + "\n")
        f.write(report["executive_summary"] + "\n\n")
        for b in report["vehicle_briefs"]:
            f.write("="*70 + "\n")
            f.write(f"{b['vehicle_id']} | {b['driver_name']} | {b['risk_level']}\n")
            f.write("-"*70 + "\n")
            f.write(b["brief"] + "\n\n")

    print(f"Report saved:")
    print(f"  JSON : {json_path}")
    print(f"  Text : {txt_path}")
    return txt_path


if __name__ == "__main__":
    report = generate_fleet_report()
    print_report(report)
    save_report(report)
