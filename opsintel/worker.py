from __future__ import annotations

import json
import logging
import os
import time
from uuid import uuid4

from confluent_kafka import Consumer
from pydantic import ValidationError

from opsintel.core import INDEX, TOPIC, OperationalEvent, owner_connection, search_client

logging.basicConfig(level=logging.INFO, format="%(message)s")
logger = logging.getLogger("opsintel.worker")


def log(event_type: str, **details):
    logger.info(json.dumps({"event_type": event_type, **details}, default=str))


def write_dead_letter(raw: bytes, error: str):
    payload = raw.decode("utf-8", errors="replace")[:2000]
    with owner_connection() as conn:
        conn.execute(
            "INSERT INTO dead_letters(payload, error) VALUES (%s, %s)",
            (payload, error[:1000]),
        )


def persist(item: OperationalEvent) -> bool:
    with owner_connection() as conn:
        inserted = conn.execute(
            """
            INSERT INTO events(
                event_id, scenario_id, event_type, asset_id, event_ts,
                metric_name, metric_value, unit, message, metadata
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                item.event_id,
                item.scenario_id,
                item.event_type,
                item.asset_id,
                item.event_ts,
                item.metric_name,
                item.metric_value,
                item.unit,
                item.message,
                json.dumps(item.metadata),
            ),
        ).fetchone()
        if not inserted:
            conn.execute(
                "INSERT INTO audit_log(correlation_id, actor, event_type, details) VALUES (%s, %s, %s, %s::jsonb)",
                (item.scenario_id, "worker", "duplicate_ignored", json.dumps({"event_id": item.event_id})),
            )
            return False
        if item.event_type == "incident_created":
            incident_id = f"inc-{uuid4()}"
            conn.execute(
                """
                INSERT INTO incidents(incident_id, scenario_id, asset_id, title, severity)
                VALUES (%s, %s, %s, %s, 'HIGH')
                """,
                (incident_id, item.scenario_id, item.asset_id, item.message),
            )
    return True


def main():
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "group.id": "opsintel-worker",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TOPIC])
    log("worker_started", topic=TOPIC)
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            log("kafka_error", error=str(message.error()))
            continue
        raw = message.value()
        try:
            item = OperationalEvent.model_validate_json(raw)
            if item.event_type != "maintenance_log" and (
                item.event_type != "incident_created"
                and (item.metric_name is None or item.metric_value is None)
            ):
                raise ValueError("Metric events require metric_name and metric_value")
            if persist(item):
                for attempt in range(10):
                    try:
                        search_client().index(
                            index=INDEX,
                            id=item.event_id,
                            document=item.model_dump(mode="json"),
                        )
                        break
                    except Exception as exc:
                        if attempt == 9:
                            raise
                        log("elasticsearch_retry", attempt=attempt + 1, error=str(exc))
                        time.sleep(2)
                log("event_ingested", event_id=item.event_id, scenario_id=item.scenario_id)
        except (ValidationError, ValueError) as exc:
            write_dead_letter(raw, str(exc))
            log("dead_letter", error=str(exc))
        except Exception as exc:
            log("worker_failure", error=str(exc))
            time.sleep(2)


if __name__ == "__main__":
    main()