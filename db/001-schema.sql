CREATE TABLE events (
    event_id text PRIMARY KEY,
    scenario_id text NOT NULL,
    event_type text NOT NULL,
    asset_id text NOT NULL,
    event_ts timestamptz NOT NULL,
    metric_name text,
    metric_value double precision,
    unit text,
    message text NOT NULL,
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    inserted_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX events_asset_time_idx ON events (asset_id, event_ts);
CREATE INDEX events_scenario_idx ON events (scenario_id);

CREATE TABLE incidents (
    incident_id text PRIMARY KEY,
    scenario_id text NOT NULL,
    asset_id text NOT NULL,
    title text NOT NULL,
    severity text NOT NULL CHECK (severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    status text NOT NULL DEFAULT 'OPEN',
    investigation_status text NOT NULL DEFAULT 'UNINVESTIGATED',
    root_cause text,
    confidence double precision,
    ai_explanation text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE investigations (
    incident_id text PRIMARY KEY REFERENCES incidents(incident_id),
    method text NOT NULL,
    selected_cause text NOT NULL,
    confidence double precision NOT NULL,
    evidence jsonb NOT NULL,
    candidate_causes jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE action_proposals (
    action_id text PRIMARY KEY,
    incident_id text NOT NULL UNIQUE REFERENCES incidents(incident_id),
    action_type text NOT NULL,
    target text NOT NULL,
    parameters jsonb NOT NULL,
    risk_level text NOT NULL,
    action_hash text NOT NULL UNIQUE,
    status text NOT NULL DEFAULT 'PROPOSED',
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE approvals (
    approval_id text PRIMARY KEY,
    action_id text NOT NULL UNIQUE REFERENCES action_proposals(action_id),
    action_hash text NOT NULL,
    approver text NOT NULL,
    decision text NOT NULL CHECK (decision IN ('APPROVED', 'REJECTED')),
    reason text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE dead_letters (
    id bigserial PRIMARY KEY,
    payload text NOT NULL,
    error text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE audit_log (
    id bigserial PRIMARY KEY,
    correlation_id text NOT NULL,
    actor text NOT NULL,
    event_type text NOT NULL,
    details jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);