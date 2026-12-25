from __future__ import annotations

import os
import time

import httpx
import pandas as pd
import streamlit as st

API_URL = os.getenv("API_URL", "http://api:8000")

st.set_page_config(page_title="OpsIntel", layout="wide")
st.title("OpsIntel Enterprise Operations Intelligence")
st.caption("Synthetic manufacturing data. Deterministic RCA first, local AI explanation second.")


def request(method: str, path: str, **kwargs):
    with httpx.Client(base_url=API_URL, timeout=180) as client:
        response = client.request(method, path, **kwargs)
        response.raise_for_status()
        return response.json()


try:
    metrics = request("GET", "/metrics")
except Exception as exc:
    st.error(f"OpsIntel API unavailable: {exc}")
    st.stop()

columns = st.columns(3)
columns[0].metric("Accepted events", metrics["events"])
columns[1].metric("Open incidents", metrics["open_incidents"])
columns[2].metric("Dead letters", metrics["dead_letters"])

with st.sidebar:
    st.header("Scenario controls")
    if st.button("Run healthy baseline"):
        st.json(request("POST", "/simulate/baseline"))
        time.sleep(3)
        st.rerun()
    if st.button("Run bearing-failure scenario"):
        st.json(request("POST", "/simulate/bearing-failure"))
        time.sleep(5)
        st.rerun()
    if st.button("Send malformed telemetry"):
        st.json(request("POST", "/simulate/malformed"))
        time.sleep(3)
        st.rerun()
    if st.button("Run prompt-injection incident"):
        st.json(request("POST", "/simulate/prompt-injection"))
        time.sleep(5)
        st.rerun()

incidents = request("GET", "/incidents")
if not incidents:
    st.info("Run a healthy baseline, then trigger an incident.")
    st.stop()

st.subheader("Incidents")
st.dataframe(pd.DataFrame(incidents), hide_index=True)
incident_id = st.selectbox("Select an incident", [item["incident_id"] for item in incidents])
detail = request("GET", f"/incidents/{incident_id}")
incident = detail["incident"]

left, right = st.columns(2)
with left:
    st.subheader("Incident state")
    st.json(incident)
with right:
    st.subheader("Investigation")
    if detail["investigation"]:
        st.json(detail["investigation"])
    else:
        st.warning("Not investigated")
        if st.button("Run evidence-based investigation"):
            with st.spinner("Running RCA, MCP agents, and local reporting model..."):
                request("POST", f"/incidents/{incident_id}/investigate")
            st.rerun()

st.subheader("Operational timeline")
st.dataframe(pd.DataFrame(detail["events"]), hide_index=True)

if incident.get("ai_explanation"):
    st.subheader("AI explanation")
    st.write(incident["ai_explanation"])
    question = st.chat_input("Ask about this incident's evidence")
    if question:
        with st.chat_message("user"):
            st.write(question)
        answer = request("POST", f"/incidents/{incident_id}/ask", json={"question": question})
        with st.chat_message("assistant"):
            st.write(answer["answer"])

action = detail.get("action")
if action:
    st.subheader("Corrective-action control")
    st.json(action)
    if action["status"] == "PROPOSED":
        with st.form("approval"):
            approver = st.text_input("Approver name")
            reason = st.text_area("Approval reason")
            submitted = st.form_submit_button("Approve exact action")
        if submitted:
            request(
                "POST",
                f"/actions/{action['action_id']}/approve",
                json={"approver": approver, "reason": reason},
            )
            st.rerun()
    elif action["status"] == "APPROVED":
        if st.button("Execute approved action"):
            request("POST", f"/actions/{action['action_id']}/execute")
            st.rerun()
    else:
        st.success(f"Action status: {action['status']}")