"""
Cell Consumer — Kafka consumer + quality grading.

Reads cell events from Kafka, computes a weighted quality score
for each cell using the grading formula, and writes the result
to PostgreSQL. Cells that score below the minimum threshold are
rejected and logged separately for analytics.

Quality Score Formula:
    Q = w₁ × (1 - |C - C_nom| / C_nom)
      + w₂ × (1 - IR / IR_max)
      + w₃ × (1 - |OCV - OCV_nom| / OCV_nom)
      + w₄ × (1 - K / K_max)

Each component normalizes to [0, 1]. The weighted sum gives
an overall score where 1.0 = perfect and 0.0 = worst possible.
Cells scoring below CELL_QUALITY_MIN are rejected.
"""

import json
from confluent_kafka import Consumer, KafkaError
from config import (
    KAFKA_BROKER, CELL_TOPIC, CONSUMER_GROUP,
    CELL_GRADE_WEIGHTS, CELL_THRESHOLDS, CELL_QUALITY_MIN,
)
from db import get_connection, insert_cell, insert_rejected_cell


def compute_quality_score(cell: dict) -> float:
    """
    Compute the weighted composite quality index for a cell.

    Each of the four measurements is normalized against its
    nominal/max value, weighted, and summed. The result is
    clamped to [0, 1].
    """
    t = CELL_THRESHOLDS
    w = CELL_GRADE_WEIGHTS

    # Capacity: penalize deviation from nominal in either direction
    cap_score = max(0.0, 1.0 - abs(cell["capacity_ah"] - t["capacity_ah_nominal"]) / t["capacity_ah_nominal"])

    # Internal resistance: lower is better, penalize toward max
    ir_score = max(0.0, 1.0 - cell["internal_resistance_mohm"] / t["internal_resistance_mohm_max"])

    # OCV: penalize deviation from nominal
    ocv_score = max(0.0, 1.0 - abs(cell["ocv_v"] - t["ocv_v_nominal"]) / t["ocv_v_nominal"])

    # K-value: lower is better (less self-discharge)
    k_score = max(0.0, 1.0 - cell["k_value"] / t["k_value_max"])

    score = (
        w["capacity"] * cap_score
        + w["internal_resistance"] * ir_score
        + w["ocv"] * ocv_score
        + w["k_value"] * k_score
    )

    return round(max(0.0, min(1.0, score)), 4)


def determine_rejection_reason(cell: dict) -> str:
    """Identify which measurement caused a cell to fail."""
    t = CELL_THRESHOLDS
    reasons = []

    cap_dev = abs(cell["capacity_ah"] - t["capacity_ah_nominal"]) / t["capacity_ah_nominal"]
    if cap_dev > 0.05:  # More than 5% deviation
        reasons.append(f"capacity_deviation={cap_dev:.1%}")

    if cell["internal_resistance_mohm"] > t["internal_resistance_mohm_max"]:
        reasons.append(f"high_ir={cell['internal_resistance_mohm']:.3f}mΩ")

    ocv_dev = abs(cell["ocv_v"] - t["ocv_v_nominal"]) / t["ocv_v_nominal"]
    if ocv_dev > 0.02:
        reasons.append(f"ocv_deviation={ocv_dev:.1%}")

    if cell["k_value"] > t["k_value_max"]:
        reasons.append(f"high_k_value={cell['k_value']:.3f}")

    return "; ".join(reasons) if reasons else "low_composite_score"


def main():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BROKER,
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([CELL_TOPIC])

    total = 0
    passed = 0
    rejected = 0

    print(f"Consuming from '{CELL_TOPIC}', grading and writing to PostgreSQL...")
    print(f"Quality threshold: {CELL_QUALITY_MIN}")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Consumer error: {msg.error()}")
                break

            cell = json.loads(msg.value().decode("utf-8"))
            quality_score = compute_quality_score(cell)
            cell["quality_score"] = quality_score
            cell["passed"] = quality_score >= CELL_QUALITY_MIN

            with get_connection() as conn:
                if cell["passed"]:
                    insert_cell(conn, cell)
                    passed += 1
                    status = "PASS"
                else:
                    reason = determine_rejection_reason(cell)
                    insert_rejected_cell(conn, cell, reason)
                    rejected += 1
                    status = "REJECT"

            total += 1
            print(
                f"  {cell['cell_id']} | Q={quality_score:.3f} | {status}"
                f"  [total: {total}, passed: {passed}, rejected: {rejected}]"
            )

    except KeyboardInterrupt:
        print(f"\nShutting down consumer. Processed {total} cells "
              f"({passed} passed, {rejected} rejected).")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
