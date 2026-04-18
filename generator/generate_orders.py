# generator/generate_orders.py

import argparse
import json
import os
import uuid
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import fastavro

from generator.simulation_logic import SimulationEngine


ORDER_EVENT_TYPES = [
    "ORDER_CREATED",
    "RESTAURANT_ACCEPTED",
    "PREP_STARTED",
    "READY_FOR_PICKUP",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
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


def make_order_event(
    *,
    event_id: str,
    event_time_ms: int,
    ingest_time_ms: int,
    order_id: str,
    restaurant_id: str,
    zone_id: str,
    event_type: str,
    schema_version: int = 1,
    customer_id: Optional[str] = None,
    courier_id: Optional[str] = None,
    order_value: Optional[float] = None,
    cancel_reason: Optional[str] = None,
) -> Dict[str, Any]:
    # Keep keys aligned with schema. Extra keys would break Avro writer.
    return {
        "schema_version": schema_version,
        "event_id": event_id,
        "event_time": event_time_ms,
        "ingest_time": ingest_time_ms,
        "order_id": order_id,
        "restaurant_id": restaurant_id,
        "zone_id": zone_id,
        "customer_id": customer_id,
        "courier_id": courier_id,
        "event_type": event_type,
        "order_value": order_value,
        "cancel_reason": cancel_reason,
    }


def generate_orders(
    engine: SimulationEngine,
    *,
    start_dt: datetime,
    minutes: int,
    num_restaurants: int,
    base_orders_per_restaurant_per_min: float,
    couriers_pool_size: int,
) -> List[Dict[str, Any]]:
    """
    Generate a list of order lifecycle events with realistic distributions and edge cases:
      - lunch/dinner/weekend peaks via engine.get_time_multiplier
      - late arrivals via ingest_time delays
      - duplicates via repeating same event payload
      - missing steps (e.g., DELIVERED without PICKED_UP)
      - impossible durations via event_time corruption
      - cancellations
    """
    events_out: List[Dict[str, Any]] = []

    for m in range(minutes):
        minute_base = start_dt + timedelta(minutes=m)
        mult = engine.get_time_multiplier(minute_base)

        for r in range(num_restaurants):
            restaurant_id = f"RES-{r+1:04d}"
            zone = engine.choose_zone()
            zone_id = zone.zone_id

            # Orders per restaurant for this minute (skewed by multiplier)
            n_orders = int(base_orders_per_restaurant_per_min * mult)
            if n_orders <= 0:
                continue

            for _ in range(n_orders):
                order_id = f"ORD-{uuid.uuid4().hex[:8].upper()}"
                customer_id = f"CUS-{engine.rng.randint(1, 5000):05d}"

                # Spread orders across the minute
                t = minute_base + timedelta(seconds=engine.rng.randint(0, 59))

                # A simple plausible order value
                order_value = round(engine.rng.uniform(8.0, 45.0), 2)

                # Build lifecycle
                lifecycle: List[Dict[str, Any]] = []

                # ORDER_CREATED
                e = make_order_event(
                    event_id=str(uuid.uuid4()),
                    event_time_ms=epoch_ms(t),
                    ingest_time_ms=epoch_ms(t),
                    order_id=order_id,
                    restaurant_id=restaurant_id,
                    zone_id=zone_id,
                    event_type="ORDER_CREATED",
                    customer_id=customer_id,
                    courier_id=None,
                    order_value=order_value,
                    cancel_reason=None,
                )
                lifecycle.append(e)
                t += timedelta(seconds=engine.rng.randint(10, 60))

                # Possible cancellation early
                if engine.should_cancel():
                    cancel_reason = engine.rng.choice(["CUSTOMER", "RESTAURANT", "COURIER", "SYSTEM"])
                    e = make_order_event(
                        event_id=str(uuid.uuid4()),
                        event_time_ms=epoch_ms(t),
                        ingest_time_ms=epoch_ms(t),
                        order_id=order_id,
                        restaurant_id=restaurant_id,
                        zone_id=zone_id,
                        event_type="CANCELLED",
                        customer_id=customer_id,
                        courier_id=None,
                        order_value=order_value,
                        cancel_reason=cancel_reason,
                    )
                    lifecycle.append(engine.maybe_impossible(e))
                else:
                    # RESTAURANT_ACCEPTED (may be missing)
                    if not engine.should_skip():
                        e = make_order_event(
                            event_id=str(uuid.uuid4()),
                            event_time_ms=epoch_ms(t),
                            ingest_time_ms=epoch_ms(t),
                            order_id=order_id,
                            restaurant_id=restaurant_id,
                            zone_id=zone_id,
                            event_type="RESTAURANT_ACCEPTED",
                            customer_id=customer_id,
                            courier_id=None,
                            order_value=order_value,
                            cancel_reason=None,
                        )
                        lifecycle.append(e)
                    t += timedelta(seconds=engine.rng.randint(20, 90))

                    # PREP_STARTED (may be missing; may be impossible)
                    if not engine.should_skip():
                        e = make_order_event(
                            event_id=str(uuid.uuid4()),
                            event_time_ms=epoch_ms(t),
                            ingest_time_ms=epoch_ms(t),
                            order_id=order_id,
                            restaurant_id=restaurant_id,
                            zone_id=zone_id,
                            event_type="PREP_STARTED",
                            customer_id=customer_id,
                            courier_id=None,
                            order_value=order_value,
                            cancel_reason=None,
                        )
                        lifecycle.append(engine.maybe_impossible(e))
                    t += timedelta(seconds=engine.rng.randint(300, 1200))  # 5–20 min prep

                    # READY_FOR_PICKUP (we keep this as a key milestone)
                    e = make_order_event(
                        event_id=str(uuid.uuid4()),
                        event_time_ms=epoch_ms(t),
                        ingest_time_ms=epoch_ms(t),
                        order_id=order_id,
                        restaurant_id=restaurant_id,
                        zone_id=zone_id,
                        event_type="READY_FOR_PICKUP",
                        customer_id=customer_id,
                        courier_id=None,
                        order_value=order_value,
                        cancel_reason=None,
                    )
                    lifecycle.append(e)
                    t += timedelta(seconds=engine.rng.randint(60, 420))  # courier wait

                    # Assign courier id after ready
                    courier_id = f"COU-{engine.rng.randint(1, couriers_pool_size):04d}"

                    # PICKED_UP (may be missing; may be impossible)
                    if not engine.should_skip():
                        e = make_order_event(
                            event_id=str(uuid.uuid4()),
                            event_time_ms=epoch_ms(t),
                            ingest_time_ms=epoch_ms(t),
                            order_id=order_id,
                            restaurant_id=restaurant_id,
                            zone_id=zone_id,
                            event_type="PICKED_UP",
                            customer_id=customer_id,
                            courier_id=courier_id,
                            order_value=order_value,
                            cancel_reason=None,
                        )
                        lifecycle.append(engine.maybe_impossible(e))
                    t += timedelta(seconds=engine.rng.randint(300, 1800))  # 5–30 min delivery

                    # DELIVERED (we keep delivered always for KPI calculations)
                    e = make_order_event(
                        event_id=str(uuid.uuid4()),
                        event_time_ms=epoch_ms(t),
                        ingest_time_ms=epoch_ms(t),
                        order_id=order_id,
                        restaurant_id=restaurant_id,
                        zone_id=zone_id,
                        event_type="DELIVERED",
                        customer_id=customer_id,
                        courier_id=courier_id,
                        order_value=order_value,
                        cancel_reason=None,
                    )
                    lifecycle.append(e)

                # Apply lateness and duplicates to each event
                for ev in lifecycle:
                    ev2 = engine.maybe_late(ev)
                    events_out.extend(engine.maybe_duplicate(ev2))

    # Sort by ingest_time, then apply small jitter swaps to simulate network ordering noise
    events_out.sort(key=lambda x: x["ingest_time"])
    for i in range(len(events_out) - 1):
        if engine.rng.random() < 0.06:
            events_out[i], events_out[i + 1] = events_out[i + 1], events_out[i]

    return events_out


def main() -> None:
    ap = argparse.ArgumentParser(description="Generate synthetic order lifecycle events (JSONL + AVRO).")
    ap.add_argument("--config", default="generator/config.yaml")
    ap.add_argument("--schema", default="schemas/order_events.avsc")
    ap.add_argument("--out-jsonl", default="sample_data/order_events.jsonl")
    ap.add_argument("--out-avro", default="sample_data/order_events.avro")
    ap.add_argument("--out-sample-jsonl", default="sample_data/order_events_sample.jsonl")
    ap.add_argument("--out-sample-avro", default="sample_data/order_events_sample.avro")

    ap.add_argument("--minutes", type=int, default=30, help="Simulated time range in minutes.")
    ap.add_argument("--restaurants", type=int, default=20)
    ap.add_argument("--base-orders-per-restaurant-per-min", type=float, default=0.25)
    ap.add_argument("--couriers-pool-size", type=int, default=50)
    ap.add_argument("--sample-size", type=int, default=250)

    ap.add_argument("--start", default=None, help="Optional start datetime ISO, e.g. 2026-03-09T08:00:00")
    args = ap.parse_args()

    engine = SimulationEngine(args.config)

    if args.start:
        start_dt = datetime.fromisoformat(args.start)
    else:
        start_dt = datetime.now().replace(hour=8, minute=0, second=0, microsecond=0)

    parsed_schema = load_avro_schema(args.schema)

    events = generate_orders(
        engine,
        start_dt=start_dt,
        minutes=args.minutes,
        num_restaurants=args.restaurants,
        base_orders_per_restaurant_per_min=args.base_orders_per_restaurant_per_min,
        couriers_pool_size=args.couriers_pool_size,
    )

    # Write outputs
    write_jsonl(events, args.out_jsonl)
    write_avro(events, args.out_avro, parsed_schema)

    # Write samples
    sample = events[: min(args.sample_size, len(events))]
    write_jsonl(sample, args.out_sample_jsonl)
    write_avro(sample, args.out_sample_avro, parsed_schema)

    print(f"[OK] Generated {len(events)} order events")
    print(f"  JSONL:  {args.out_jsonl}")
    print(f"  AVRO :  {args.out_avro}")
    print(f"  SAMPLE: {args.out_sample_jsonl}, {args.out_sample_avro}")


if __name__ == "__main__":
    main()
