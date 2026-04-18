# generator/generate_couriers.py

import argparse
import json
import os
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import fastavro

from generator.simulation_logic import SimulationEngine, Zone


COURIER_STATUSES = [
    "ONLINE",
    "OFFLINE",
    "IDLE",
    "ASSIGNED",
    "PICKING_UP",
    "DELIVERING",
]


def epoch_ms(dt: datetime) -> int:
    return int(dt.timestamp() * 1000)


def ensure_dir(path: str) -> None:
    d = os.path.dirname(path)
    if d:
        os.makedirs(d, exist_ok=True)


def load_avro_schema(schema_path: str) -> Dict[str, Any]:
    with open(schema_path, "r", encoding="utf-8") as f:
        schema = json.load(f)
    return fastavro.parse_schema(schema)


def write_jsonl(records: List[Dict[str, Any]], out_path: str) -> None:
    ensure_dir(out_path)
    with open(out_path, "w", encoding="utf-8") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")


def write_avro(records: List[Dict[str, Any]], out_path: str, parsed_schema: Dict[str, Any]) -> None:
    ensure_dir(out_path)
    with open(out_path, "wb") as out:
        fastavro.writer(out, parsed_schema, records)


def make_courier_event(
    *,
    event_id: str,
    event_time_ms: int,
    ingest_time_ms: int,
    courier_id: str,
    zone_id: str,
    status: str,
    lat: Optional[float],
    lon: Optional[float],
    order_id: Optional[str],
    schema_version: int = 1,
) -> Dict[str, Any]:
    return {
        "schema_version": schema_version,
        "event_id": event_id,
        "event_time": event_time_ms,
        "ingest_time": ingest_time_ms,
        "courier_id": courier_id,
        "zone_id": zone_id,
        "status": status,
        "order_id": order_id,
        "lat": lat,
        "lon": lon,
    }


def generate_couriers(
    engine: SimulationEngine,
    *,
    start_dt: datetime,
    minutes: int,
    num_couriers: int,
    updates_per_minute: int,
) -> List[Dict[str, Any]]:
    """
    Generate courier availability/status events.

    Includes:
      - zone-level skew
      - geo jitter
      - late arrivals
      - duplicates
      - impossible timestamps
      - courier offline mid-delivery
    """
    events_out: List[Dict[str, Any]] = []

    # Assign each courier a home zone
    courier_zones: List[Zone] = [engine.choose_zone() for _ in range(num_couriers)]

    # Initial ONLINE + IDLE state
    for i in range(num_couriers):
        courier_id = f"COU-{i+1:04d}"
        zone = courier_zones[i]

        lat, lon = engine.jitter(zone)

        t = start_dt

        e_online = make_courier_event(
            event_id=str(uuid.uuid4()),
            event_time_ms=epoch_ms(t),
            ingest_time_ms=epoch_ms(t),
            courier_id=courier_id,
            zone_id=zone.zone_id,
            status="ONLINE",
            lat=lat,
            lon=lon,
            order_id=None,
        )

        e_idle = make_courier_event(
            event_id=str(uuid.uuid4()),
            event_time_ms=epoch_ms(t + timedelta(seconds=5)),
            ingest_time_ms=epoch_ms(t + timedelta(seconds=5)),
            courier_id=courier_id,
            zone_id=zone.zone_id,
            status="IDLE",
            lat=lat,
            lon=lon,
            order_id=None,
        )

        events_out.extend(engine.maybe_duplicate(engine.maybe_late(e_online)))
        events_out.extend(engine.maybe_duplicate(engine.maybe_late(e_idle)))

    # Main timeline
    for m in range(minutes):
        base_minute = start_dt + timedelta(minutes=m)

        for i in range(num_couriers):
            courier_id = f"COU-{i+1:04d}"
            zone = courier_zones[i]

            for _ in range(updates_per_minute):
                t = base_minute + timedelta(seconds=engine.rng.randint(0, 59))

                # Weighted status selection
                status = engine.rng.choices(
                    ["IDLE", "ASSIGNED", "PICKING_UP", "DELIVERING"],
                    weights=[0.5, 0.2, 0.15, 0.15],
                    k=1,
                )[0]

                order_id = None

                # If assigned/delivering, attach fake order_id
                if status in ("ASSIGNED", "PICKING_UP", "DELIVERING"):
                    order_id = f"ORD-{engine.rng.randint(1, 9999):04d}"

                # Offline mid-delivery edge case
                if status == "DELIVERING" and engine.should_go_offline():
                    status = "OFFLINE"

                lat, lon = engine.jitter(zone, meters=600.0)

                event = make_courier_event(
                    event_id=str(uuid.uuid4()),
                    event_time_ms=epoch_ms(t),
                    ingest_time_ms=epoch_ms(t),
                    courier_id=courier_id,
                    zone_id=zone.zone_id,
                    status=status,
                    lat=lat,
                    lon=lon,
                    order_id=order_id,
                )

                # Apply edge cases
                event = engine.maybe_impossible(event)
                event = engine.maybe_late(event)

                events_out.extend(engine.maybe_duplicate(event))

    # Sort by ingest_time
    events_out.sort(key=lambda x: x["ingest_time"])

    # Small random jitter swap
    for i in range(len(events_out) - 1):
        if engine.rng.random() < 0.05:
            events_out[i], events_out[i + 1] = events_out[i + 1], events_out[i]

    return events_out


def main() -> None:
    ap = argparse.ArgumentParser(description="Generate synthetic courier status events (JSONL + AVRO).")
    ap.add_argument("--config", default="generator/config.yaml")
    ap.add_argument("--schema", default="schemas/courier_status.avsc")
    ap.add_argument("--out-jsonl", default="sample_data/courier_events.jsonl")
    ap.add_argument("--out-avro", default="sample_data/courier_events.avro")

    ap.add_argument("--minutes", type=int, default=30)
    ap.add_argument("--couriers", type=int, default=50)
    ap.add_argument("--updates-per-minute", type=int, default=1)
    ap.add_argument("--start", default=None)

    args = ap.parse_args()

    engine = SimulationEngine(args.config)

    if args.start:
        start_dt = datetime.fromisoformat(args.start)
    else:
        start_dt = datetime.now().replace(hour=8, minute=0, second=0, microsecond=0)

    parsed_schema = load_avro_schema(args.schema)

    events = generate_couriers(
        engine,
        start_dt=start_dt,
        minutes=args.minutes,
        num_couriers=args.couriers,
        updates_per_minute=args.updates_per_minute,
    )

    write_jsonl(events, args.out_jsonl)
    write_avro(events, args.out_avro, parsed_schema)

    print(f"[OK] Generated {len(events)} courier events")
    print(f"  JSONL: {args.out_jsonl}")
    print(f"  AVRO : {args.out_avro}")


if __name__ == "__main__":
    main()
