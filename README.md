# Megapack Quality Pipeline

A real-time manufacturing quality monitoring system built with **Apache Kafka** and **Python**. Simulates quality inspection events from a battery production line and computes rolling defect rates per station, alerting when failure rates exceed configurable thresholds.

## What It Does

A **producer** simulates automated quality checks at five inspection stations on a Megapack battery manufacturing line (cell voltage, weld integrity, thermal readings, insulation resistance, enclosure seal). Each event includes the measurement value, pass/fail status, and the acceptable threshold range.

A **consumer** reads these events, maintains a sliding-window defect rate per station, and flags anomalies when any station's failure rate spikes above 15%. It prints a live dashboard summarizing production health across all stations.

The producer simulates realistic conditions: ~8% baseline defect rate with periodic spikes (every ~200 events) that mimic equipment drift or material batch issues.

## Tech Stack

- **Apache Kafka** (KRaft mode, no Zookeeper) — event streaming
- **Python** — producer and consumer applications
- **confluent-kafka** — Python client for Kafka
- **Docker Compose** — local Kafka infrastructure

## Architecture

```
┌──────────────┐       ┌───────────────┐       ┌──────────────────┐
│   Producer   │──────>│  Kafka Topic  │──────>│    Consumer      │
│              │       │               │       │                  │
│ Simulates QC │       │ quality-events│       │ Rolling defect   │
│ events from  │       │ (3 partitions)│       │ rate per station │
│ 5 stations   │       │               │       │ + alert system   │
└──────────────┘       └───────────────┘       └──────────────────┘
```

Events are keyed by `station_id`, so all events for a given station land in the same partition. This preserves per-station ordering, which matters for accurate rolling window calculations.

## Setup

### Prerequisites

- Docker and Docker Compose
- Python 3.10+

### Run

```bash
# 1. Start Kafka
docker compose up -d

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start the consumer (in one terminal)
python consumer.py

# 4. Start the producer (in another terminal)
python producer.py
```

The producer emits ~2 events/second. The consumer prints a dashboard summary every 25 events and alerts in real time when a station's defect rate crosses 15%.

### Stop

```bash
# Stop producer/consumer with Ctrl+C, then:
docker compose down
```

## Sample Output

**Producer:**
```
[2026-04-25T18:30:01] MP3-00042 |          cell-voltage |   3.1847 V    | PASS
[2026-04-25T18:30:01] MP3-00042 |        weld-integrity |   5.8102 kN   | FAIL
```

**Consumer dashboard:**
```
========================================================================
  QUALITY DASHBOARD — 2026-04-25 18:30:15
========================================================================
  Station                  Window Rate  Window Fails   Total     Status
------------------------------------------------------------------------
  cell-voltage                   6.0%             3      50         OK
  enclosure-seal                 4.0%             2      50         OK
  insulation-resistance         22.0%            11      50   !! ALERT
  thermal-reading                8.0%             4      50         OK
  weld-integrity                10.0%             5      50         OK
========================================================================
```

## What I'd Improve

- **Persist metrics to a database** (PostgreSQL or TimescaleDB) for historical trend analysis
- **Add a Tableau or Grafana dashboard** consuming from the database layer
- **Implement Kafka Connect** to sink events directly to a data warehouse
- **Add schema validation** with Avro or Protobuf via Schema Registry
- **Scale consumers** by running multiple instances in the same consumer group to parallelize across partitions
