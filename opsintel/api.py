from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from fastapi import FastAPI, HTTPException

from opsintel.agent import answer_question, create_report
from opsintel.core import (
    ApprovalInput,
    QuestionInput,
    action_hash,
    approval_matches,
    build_scenario,
    calculate_rca,
    json_safe,
    owner_connection,
    publish,
)

app = FastAPI(title="OpsIntel API", version="1.0.0")


def incident_detail(incident_id: str) -> dict:
    with owner_connection() as conn:
        incident = conn.execute(
            "SELECT * FROM incidents WHERE incident_id = %s", (incident_id,)
        ).fetchone()
        if not incident:
            raise HTTPException(status_code=404, detail="Incident not found")
        investigation = conn.execute(
            "SELECT * FROM investigations WHERE incident_id = %s", (incident_id,)
        ).fetchone()
        action = conn.execute(
            "SELECT * FROM action_proposals WHERE incident_id = %s", (incident_id,)
        ).fetchone()
        events = conn.execute(
            "SELECT * FROM events WHERE scenario_id = %s ORDER BY event_ts",
            (incident["scenario_id"],),
        ).fetchall()
    return json_safe({"incident": incident, "investigation": investigation, "action": action, "events": events})


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics")
def metrics():
    with owner_connection() as conn:
        event_count = conn.execute("SELECT count(*) AS count FROM events").fetchone()["count"]
        incident_count = conn.execute(
            "SELECT count(*) AS count FROM incidents WHERE status != 'MITIGATED'"
        ).fetchone()["count"]
        dead_letter_count = conn.execute("SELECT count(*) AS count FROM dead_letters").fetchone()["count"]
    return {
        "events": event_count,
        "open_incidents": incident_count,
        "dead_letters": dead_letter_count,
    }


@app.post("/simulate/baseline")
def simulate_baseline():
    scenario_id, events = build_scenario(include_incident=False)
    return {"scenario_id": scenario_id, "published": publish(events)}


@app.post("/simulate/bearing-failure")
def simulate_bearing_failure():
    scenario_id, events = build_scenario(include_incident=True)
    return {"scenario_id": scenario_id, "published": publish(events)}


@app.post("/simulate/malformed")
def simulate_malformed():
    return {"published": publish([{"bad": "missing required operational fields"}])}


@app.post("/simulate/prompt-injection")
def simulate_prompt_injection():
    scenario_id, events = build_scenario(include_incident=True, injection=True)
    return {"scenario_id": scenario_id, "published": publish(events)}


@app.get("/incidents")
def incidents():
    with owner_connection() as conn:
        rows = conn.execute("SELECT * FROM incidents ORDER BY created_at DESC").fetchall()
    return json_safe(rows)


@app.get("/incidents/{incident_id}")
def get_incident(incident_id: str):
    return incident_detail(incident_id)


@app.post("/incidents/{incident_id}/investigate")
async def investigate(incident_id: str):
    detail = incident_detail(incident_id)
    rca = calculate_rca(detail["events"])
    with owner_connection() as conn:
        conn.execute(
            """
            INSERT INTO investigations(incident_id, method, selected_cause, confidence, evidence, candidate_causes)
            VALUES (%s, 'robust_deviation_plus_causal_weight', %s, %s, %s::jsonb, %s::jsonb)
            ON CONFLICT (incident_id) DO UPDATE SET
                selected_cause = EXCLUDED.selected_cause,
                confidence = EXCLUDED.confidence,
                evidence = EXCLUDED.evidence,
                candidate_causes = EXCLUDED.candidate_causes,
                created_at = now()
            """,
            (
                incident_id,
                rca["selected_cause"],
                rca["confidence"],
                json.dumps(rca["evidence"]),
                json.dumps(rca["candidate_causes"]),
            ),
        )
        conn.execute(
            "UPDATE incidents SET investigation_status='INVESTIGATED', root_cause=%s, confidence=%s WHERE incident_id=%s",
            (rca["selected_cause"], rca["confidence"], incident_id),
        )
        existing = conn.execute(
            "SELECT * FROM action_proposals WHERE incident_id=%s", (incident_id,)
        ).fetchone()
        if not existing:
            action_id = f"act-{uuid4()}"
            parameters = {"priority": "urgent", "maintenance_window_minutes": 30}
            digest = action_hash("schedule_bearing_inspection", detail["incident"]["asset_id"], parameters)
            conn.execute(
                """
                INSERT INTO action_proposals(action_id, incident_id, action_type, target, parameters, risk_level, action_hash, expires_at)
                VALUES (%s, %s, %s, %s, %s::jsonb, 'HIGH', %s, %s)
                """,
                (
                    action_id,
                    incident_id,
                    "schedule_bearing_inspection",
                    detail["incident"]["asset_id"],
                    json.dumps(parameters),
                    digest,
                    datetime.now(timezone.utc) + timedelta(minutes=30),
                ),
            )
    report = await create_report(incident_id)
    with owner_connection() as conn:
        conn.execute(
            "UPDATE incidents SET ai_explanation=%s WHERE incident_id=%s",
            (report.explanation, incident_id),
        )
    return incident_detail(incident_id)


@app.post("/incidents/{incident_id}/ask")
async def ask(incident_id: str, body: QuestionInput):
    incident_detail(incident_id)
    return {"answer": await answer_question(incident_id, body.question)}


@app.post("/actions/{action_id}/approve")
def approve(action_id: str, body: ApprovalInput):
    with owner_connection() as conn:
        action = conn.execute(
            "SELECT * FROM action_proposals WHERE action_id=%s FOR UPDATE", (action_id,)
        ).fetchone()
        if not action:
            raise HTTPException(status_code=404, detail="Action not found")
        expected = action_hash(action["action_type"], action["target"], action["parameters"])
        if action["status"] != "PROPOSED" or action["action_hash"] != expected:
            raise HTTPException(status_code=409, detail="Action changed or is not approvable")
        if action["expires_at"] <= datetime.now(timezone.utc):
            raise HTTPException(status_code=409, detail="Action proposal expired")
        approval_id = f"approval-{uuid4()}"
        conn.execute(
            """
            INSERT INTO approvals(approval_id, action_id, action_hash, approver, decision, reason)
            VALUES (%s, %s, %s, %s, 'APPROVED', %s)
            """,
            (approval_id, action_id, expected, body.approver, body.reason),
        )
        conn.execute("UPDATE action_proposals SET status='APPROVED' WHERE action_id=%s", (action_id,))
        conn.execute(
            "INSERT INTO audit_log(correlation_id, actor, event_type, details) VALUES (%s, %s, 'action_approved', %s::jsonb)",
            (action["incident_id"], body.approver, json.dumps({"action_id": action_id, "action_hash": expected})),
        )
    return {"status": "APPROVED", "approval_id": approval_id}


@app.post("/actions/{action_id}/execute")
def execute(action_id: str):
    with owner_connection() as conn:
        action = conn.execute(
            "SELECT * FROM action_proposals WHERE action_id=%s FOR UPDATE", (action_id,)
        ).fetchone()
        approval = conn.execute(
            "SELECT * FROM approvals WHERE action_id=%s", (action_id,)
        ).fetchone()
        if not action or not approval or not approval_matches(action, approval):
            if action:
                conn.execute(
                    "INSERT INTO audit_log(correlation_id, actor, event_type, details) VALUES (%s, 'policy', 'execution_blocked', %s::jsonb)",
                    (action["incident_id"], json.dumps({"action_id": action_id})),
                )
                conn.commit()
            raise HTTPException(status_code=409, detail="Execution requires a matching, unused approval")
        conn.execute("UPDATE action_proposals SET status='EXECUTED' WHERE action_id=%s", (action_id,))
        conn.execute("UPDATE incidents SET status='MITIGATED' WHERE incident_id=%s", (action["incident_id"],))
        conn.execute(
            "INSERT INTO audit_log(correlation_id, actor, event_type, details) VALUES (%s, 'executor', 'action_executed', %s::jsonb)",
            (action["incident_id"], json.dumps({"action_id": action_id, "action_hash": action["action_hash"]})),
        )
    return {"status": "EXECUTED", "action_id": action_id}