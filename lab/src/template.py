"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from pyexpat.errors import messages
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    path = seed_path or (RAW_DATA_DIR / "logix_shipments_seed.json") 
    with open(path, "r", encoding="utf-8") as f:
        seed_rows = json.load(f)

    db = SourceDatabase()
    db.create_replication_slot("logix_m1_slot", start_lsn=0)

    for row in seed_rows:
        db.insert_shipment(row)

    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", 1764661000000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", 1764662000000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", 1764663000000)

    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    batch_rows = db.extract_nightly_batch(since_ts_ms=0)
    batch_shipment_ids = [r["shipment_id"] for r in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_shipment_ids
    batch_saw_intermediate_failed = any(
        r["shipment_id"] == hop_shipment_id and r["status"] == "DELIVERY_FAILED"
        for r in batch_rows
    )

    cdc_events = db.read_cdc_events("logix_m1_slot", include_tombstones=True, advance_slot=True)

    cdc_delete_events = [
        e for e in cdc_events
        if e["key"] == delete_shipment_id
        and isinstance(e["value"], dict)
        and e["value"].get("op") == "d"
    ]
    tombstone_events = [
        e for e in cdc_events
        if e["key"] == delete_shipment_id and e["value"] is None
    ]
    cdc_hop_statuses = [
        e["value"]["after"]["status"]
        for e in cdc_events
        if e["key"] == hop_shipment_id
        and isinstance(e["value"], dict)
        and e["value"].get("after") is not None
    ]

    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": batch_saw_delete,
        "batch_saw_intermediate_failed": batch_saw_intermediate_failed,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }
    


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated mid-tx failure")
        db.insert_outbox_event(
            {
                "id": event_id,
                "aggregatetype": "Shipment",
                "aggregateid": order["shipment_id"],
                "type": event_type,
                "payload": order,
            }
        )
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    key = str(outbox_record["aggregateid"])
    raw_payload = outbox_record["payload"]
    value = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    headers = {
        "event_id": outbox_record["id"],
        "event_type": outbox_record["type"],
    }
    return broker.produce(topic=topic, key=key, value=value, headers=headers)


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    processed = 0
    max_offset_by_partition: Dict[int, int] = {}

    for msg in messages:
        prev_max = max_offset_by_partition.get(msg.partition, -1)
        if msg.offset > prev_max:
            max_offset_by_partition[msg.partition] = msg.offset

        if msg.value is None:
            processed += 1
        else:
            op = msg.value["op"]
            lsn = int(msg.value["lsn"])

            if sink.mode == "merge":
                if op in ("c", "u", "r"):
                    after = msg.value["after"]
                    sink.upsert_shipment(
                    shipment_id=after["shipment_id"],
                    depot_id=after["depot_id"],
                    cod_amount_vnd=int(after["cod_amount_vnd"]),
                    status=after["status"],
                    lsn=lsn,
                )
                elif op == "d":
                    before = msg.value.get("before") or {}
                    shipment_id = before.get("shipment_id") or msg.key
                    sink.delete_shipment(shipment_id, lsn)
            elif sink.mode == "append":
                if op in ("c", "u", "r"):
                    after = msg.value["after"]
                    sink.append_shipment(
                    shipment_id=after["shipment_id"],
                    depot_id=after["depot_id"],
                    cod_amount_vnd=int(after["cod_amount_vnd"]),
                    status=after["status"],
                    lsn=lsn,
                )

            processed += 1

        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(f"Simulated crash after {processed} messages")

    for partition, highest_offset in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, partition, highest_offset + 1)

    return processed


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    path = events_path or (RAW_DATA_DIR / "logix_cod_events.jsonl")
    topic = "logix.public.cod_shipments"

    with open(path, "r", encoding="utf-8") as f:
        raw_events = [json.loads(line) for line in f if line.strip()]

    def _build_broker() -> LocalKafkaBroker:
        broker = LocalKafkaBroker()
        for ev in raw_events:
            broker.produce(topic=topic, key=ev["key"], value=ev["value"])
        return broker

    golden_sink = CodSinkTable(mode="merge")
    consume_batch_with_sink(_build_broker(), topic, "golden_group", golden_sink, crash_after_n=None)
    golden_count = golden_sink.row_count()
    golden_total_cod_vnd = golden_sink.total_cod_vnd()
    golden_sha256 = golden_sink.sha256_checksum()

    merge_broker = _build_broker()
    merge_sink = CodSinkTable(mode="merge")
    try:
        consume_batch_with_sink(merge_broker, topic, "merge_group", merge_sink, crash_after_n=crash_after_n)
    except SimulatedCrashError:
        consume_batch_with_sink(merge_broker, topic, "merge_group", merge_sink, crash_after_n=None)
    merge_count = merge_sink.row_count()
    merge_total_cod_vnd = merge_sink.total_cod_vnd()
    merge_sha256 = merge_sink.sha256_checksum()

    append_base_sink = CodSinkTable(mode="append")
    consume_batch_with_sink(_build_broker(), topic, "append_base_group", append_base_sink, crash_after_n=None)
    append_baseline_count = append_base_sink.row_count()
    append_baseline_total_cod_vnd = append_base_sink.total_cod_vnd()
    append_baseline_sha256 = append_base_sink.sha256_checksum()

    append_broker = _build_broker()
    append_sink = CodSinkTable(mode="append")
    try:
        consume_batch_with_sink(append_broker, topic, "append_group", append_sink, crash_after_n=crash_after_n)
    except SimulatedCrashError:
        consume_batch_with_sink(append_broker, topic, "append_group", append_sink, crash_after_n=None)
    append_count = append_sink.row_count()
    append_total_cod_vnd = append_sink.total_cod_vnd()
    append_sha256 = append_sink.sha256_checksum()

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total_cod_vnd,
        "golden_sha256": golden_sha256,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total_cod_vnd,
        "merge_sha256": merge_sha256,
        "merge_matches_golden": (
            merge_count == golden_count
            and merge_total_cod_vnd == golden_total_cod_vnd
            and merge_sha256 == golden_sha256
        ),
        "append_count": append_count,
        "append_total_cod_vnd": append_total_cod_vnd,
        "append_sha256": append_sha256,
        "append_corrupted": (
            append_count != golden_count or append_total_cod_vnd != golden_total_cod_vnd
        ),
        "append_baseline_count": append_baseline_count,
        "append_baseline_total_cod_vnd": append_baseline_total_cod_vnd,
        "append_baseline_sha256": append_baseline_sha256,
        "replay_extra_rows": append_count - append_baseline_count,
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    db = SourceDatabase()
    slot_name = "logix_cod_slot"
    db.create_replication_slot(slot_name, start_lsn=0)

    db.pause_connector(slot_name)
    db.write_noise_events(count=noise_writes, bytes_each=4096)

    lag_while_paused = db.get_slot_lag_bytes(slot_name)
    alert_triggered = lag_while_paused > wal_alert_threshold_bytes

    db.resume_connector(slot_name)
    db.emit_heartbeat(slot_name)
    lag_after_hb = db.get_slot_lag_bytes(slot_name)

    db.drop_replication_slot(slot_name)
    db.reclaim_wal()
    retained_after_drop = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_hb,
        "retained_wal_after_drop_bytes": retained_after_drop,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    prev_schema = registry.get_latest_schema(subject)
    if prev_schema is None:
        ver = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": ver,
            "breaking_fields": [],
            "reasons": [],
        }

    prev_fields = {f["name"]: f for f in prev_schema.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        if name not in prev_fields:
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(f"New required field '{name}' has no default value")
        else:
            old_type = prev_fields[name].get("type")
            new_type = field.get("type")
            if new_type != old_type:
                breaking_fields.append(name)
                reasons.append(f"Field '{name}' changed type from '{old_type}' to '{new_type}'")

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    ver = registry.register_raw(subject, candidate_schema)
    return {
        "compatible": True,
        "registered_version": ver,
        "breaking_fields": [],
        "reasons": [],
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()
