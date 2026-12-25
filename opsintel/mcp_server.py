from __future__ import annotations

from mcp.server import MCPServer

from opsintel.core import INDEX, json_safe, reader_connection, search_client

mcp = MCPServer("OpsIntel Data Gateway")


@mcp.tool()
def get_incident(incident_id: str) -> dict:
    """Read one incident by its exact identifier."""
    with reader_connection() as conn:
        row = conn.execute(
            "SELECT * FROM incidents WHERE incident_id = %s",
            (incident_id,),
        ).fetchone()
    return json_safe(row or {})


@mcp.tool()
def get_root_cause_analysis(incident_id: str) -> dict:
    """Read the deterministic RCA evidence stored for one incident."""
    with reader_connection() as conn:
        row = conn.execute(
            "SELECT * FROM investigations WHERE incident_id = %s",
            (incident_id,),
        ).fetchone()
    return json_safe(row or {})


@mcp.tool()
def get_incident_evidence(incident_id: str) -> list[dict]:
    """Read the ordered operational events associated with one incident."""
    with reader_connection() as conn:
        incident = conn.execute(
            "SELECT scenario_id FROM incidents WHERE incident_id = %s",
            (incident_id,),
        ).fetchone()
        if not incident:
            return []
        rows = conn.execute(
            "SELECT * FROM events WHERE scenario_id = %s ORDER BY event_ts",
            (incident["scenario_id"],),
        ).fetchall()
    return json_safe(rows)


@mcp.tool()
def search_historical_failures(asset_id: str, limit: int = 5) -> list[dict]:
    """Search a bounded number of historical events for one exact asset."""
    safe_limit = max(1, min(limit, 20))
    response = search_client().search(
        index=INDEX,
        size=safe_limit,
        query={"match": {"asset_id": asset_id}},
    )
    return json_safe([hit["_source"] for hit in response["hits"]["hits"]])


@mcp.tool()
def get_data_quality_summary() -> dict:
    """Read accepted-event and rejected-event counts."""
    with reader_connection() as conn:
        accepted = conn.execute("SELECT count(*) AS count FROM events").fetchone()["count"]
        rejected = conn.execute("SELECT count(*) AS count FROM dead_letters").fetchone()["count"]
    return {"accepted_events": accepted, "rejected_events": rejected}


if __name__ == "__main__":
    mcp.run()