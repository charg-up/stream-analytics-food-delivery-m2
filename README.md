# Stream Analytics – Food Delivery Platform
## Milestone 1 – Streaming Data Feed Design & Generation

This project simulates a real-time food delivery marketplace (e.g., Uber Eats, Glovo, Deliveroo) and generates two independent streaming feeds representing demand-side and supply-side system activity.

The objective of Milestone 1 is to design realistic, join-ready streaming data feeds using AVRO schemas, proper event-time modeling, and controlled edge-case injection to support downstream processing with Spark Structured Streaming.

---------------------------------------------------------------------

# Project Overview

The system generates:

1. order_events (customer order lifecycle)
2. courier_status_events (courier operational state)

Both feeds:
- Use AVRO schemas (.avsc)
- Produce JSONL and AVRO container files
- Include event-time and ingestion-time fields
- Inject realistic streaming imperfections

---------------------------------------------------------------------

# Repository Structure

generator/
  generate_orders.py
  generate_couriers.py
  simulation_logic.py
  config.yaml
  __init__.py

schemas/
  order_events.avsc
  courier_status.avsc

sample_data/
  order_events.jsonl
  order_events.avro
  order_events_sample.jsonl
  order_events_sample.avro
  courier_events.jsonl
  courier_events.avro

requirements.txt
README.md

---------------------------------------------------------------------

# Feed 1 – order_events

## Description

Represents the full lifecycle of a customer order, from creation to delivery or cancellation.

This feed models demand-side activity and enables:

- Order volume KPIs
- Cancellation rate monitoring
- Delivery duration analysis
- Restaurant SLA tracking
- Fraud and anomaly detection

## Event Types

- ORDER_CREATED
- RESTAURANT_ACCEPTED
- PREP_STARTED
- READY_FOR_PICKUP
- PICKED_UP
- DELIVERED
- CANCELLED

## Core Fields

- event_id (UUID, deduplication)
- event_time (business timestamp, event-time processing)
- ingest_time (simulated arrival timestamp)
- order_id (primary join key)
- restaurant_id
- courier_id (nullable)
- customer_id (nullable)
- zone_id
- event_type (enum)
- order_value (nullable)
- cancel_reason (nullable enum)
- schema_version

---------------------------------------------------------------------

# Feed 2 – courier_status_events

## Description

Represents courier availability and operational state transitions in real time.

This feed models supply-side dynamics and enables:

- Courier session analytics
- Demand–supply imbalance metrics
- Operational anomaly detection
- Geo-spatial tracking

## Status Types

- ONLINE
- OFFLINE
- IDLE
- ASSIGNED
- PICKING_UP
- DELIVERING

## Core Fields

- event_id
- event_time
- ingest_time
- courier_id (primary join key)
- zone_id
- order_id (nullable; enables stream join with order_events)
- status (enum)
- lat, lon (nullable location)
- schema_version

---------------------------------------------------------------------

# Event-Time & Join Design

Both feeds are designed for event-time stream processing.

Key properties:

- event_time uses AVRO logical type: timestamp-millis
- ingest_time simulates late/out-of-order arrivals
- event_id enables deduplication logic

Join keys across streams:

- order_id
- courier_id
- zone_id
- restaurant_id

This design supports:

- Stream–stream joins
- Watermarking
- Tumbling / sliding windows
- Session windows
- SLA monitoring
- Anomaly detection

---------------------------------------------------------------------

# Streaming Realism & Edge Cases

The generator simulates real-world streaming imperfections.

## Demand Modeling

- Lunch peak multiplier
- Dinner peak multiplier
- Weekend multiplier
- Zone-level demand skew

## Injected Edge Cases

- Late (out-of-order) events
- Duplicate messages
- Missing lifecycle steps
- Impossible timestamps (anomaly injection)
- Courier going offline mid-delivery
- Geo jitter around zone centers

These conditions enable correct demonstration of:

- Watermark handling
- Stateful processing
- Deduplication logic
- Anomaly detection mechanisms

---------------------------------------------------------------------

# How to Run

From repository root:

python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

Generate order events:
python -m generator.generate_orders

Generate courier events:
python -m generator.generate_couriers

Optional parameters:
--minutes
--restaurants
--couriers
--sample-size

Outputs are written to:
sample_data/

---------------------------------------------------------------------

# Milestone 1 Objectives Achieved

- Two independent streaming feeds
- Proper AVRO schema definitions
- Event-time modeling
- Join-ready identifiers
- Configurable demand distributions
- Edge-case injection for streaming correctness
- JSON + AVRO sample batches
- Reproducible execution from clean environment

---------------------------------------------------------------------

# Next Step (Milestone 2)

In Milestone 2, these feeds will be:

- Ingested into Azure Event Hubs
- Processed with Spark Structured Streaming
- Stored as Parquet in Azure Blob Storage
- Visualized through a live dashboard
