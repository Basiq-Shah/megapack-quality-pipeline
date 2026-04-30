"""
Cell Producer — Kafka streaming source.

Simulates a continuous LFP battery cell production line. Each cell
is measured on four properties during formation and grading:
  - Capacity (Ah)
  - Internal Resistance (mΩ)
  - Open Circuit Voltage (V)
  - Self-Discharge Rate (K-value, mV/day)

Most cells fall within spec (~92%). A configurable percentage are
defective — their measurements drift outside tolerance. Periodic
spikes simulate equipment drift or material batch issues.

Events are keyed by batch_id so cells from the same production
batch land in the same Kafka partition, preserving batch ordering.
"""

import json
import time
import random
import argparse
from datetime import datetime, timezone
from confluent_kafka import Producer
from config import KAFKA_BROKER, CELL_TOPIC, CELL_DEFAULTS

# Global counter for cell IDs
cell_count = 0


def generate_cell(params: dict) -> dict:
    """
    Generate a single cell with four quality measurements.

    Under normal conditions, values are drawn from a normal
    distribution around the nominal. Defective cells have
    measurements that drift by a configurable factor.
    """
    global cell_count
    cell_count += 1

    # Determine if this cell is defective
    # Every ~200 cells, simulate a spike where defect rate triples
    in_spike = (cell_count % 200) > 180
    effective_defect_rate = min(params["defect_rate"] * 3, 0.5) if in_spike else params["defect_rate"]
    is_defective = random.random() < effective_defect_rate

    drift = params["defect_drift_factor"] if is_defective else 1.0

    # Generate the four measurements
    capacity_ah = random.gauss(
        params["capacity_ah_mean"],
        params["capacity_ah_std"] * drift,
    )

    internal_resistance_mohm = abs(random.gauss(
        params["internal_resistance_mohm_mean"],
        params["internal_resistance_mohm_std"] * drift,
    ))

    ocv_v = random.gauss(
        params["ocv_v_mean"],
        params["ocv_v_std"] * drift,
    )

    k_value = abs(random.gauss(
        params["k_value_mean"],
        params["k_value_std"] * drift,
    ))

    # Batch ID: groups of 50 cells per batch
    batch_num = (cell_count - 1) // 50
    batch_id = f"CELL-B{batch_num:04d}"
    cell_id = f"CELL-{cell_count:06d}"

    return {
        "cell_id": cell_id,
        "batch_id": batch_id,
        "produced_at": datetime.now(timezone.utc).isoformat(),
        "capacity_ah": round(capacity_ah, 4),
        "internal_resistance_mohm": round(internal_resistance_mohm, 4),
        "ocv_v": round(ocv_v, 4),
        "k_value": round(k_value, 4),
    }


def delivery_callback(err, msg):
    """Log delivery success or failure."""
    if err:
        print(f"  DELIVERY FAILED: {err}")


def main():
    parser = argparse.ArgumentParser(description="Cell production Kafka producer")
    parser.add_argument("--count", type=int, default=0,
                        help="Number of cells to produce (0 = infinite)")
    parser.add_argument("--interval", type=float, default=None,
                        help="Override production interval (seconds)")
    args = parser.parse_args()

    params = dict(CELL_DEFAULTS)
    if args.interval is not None:
        params["production_interval_sec"] = args.interval

    producer = Producer({"bootstrap.servers": KAFKA_BROKER})

    print(f"Producing cell events to topic '{CELL_TOPIC}'...")
    print(f"Defect rate: {params['defect_rate']:.0%}")
    print(f"Production interval: {params['production_interval_sec']}s")
    if args.count > 0:
        print(f"Will produce {args.count} cells then stop.")
    print("Press Ctrl+C to stop.\n")

    produced = 0
    try:
        while True:
            cell = generate_cell(params)
            producer.produce(
                topic=CELL_TOPIC,
                key=cell["batch_id"],
                value=json.dumps(cell),
                callback=delivery_callback,
            )

            print(
                f"[{cell['produced_at'][:19]}] {cell['cell_id']} | "
                f"batch {cell['batch_id']} | "
                f"C={cell['capacity_ah']:>7.2f}Ah  "
                f"IR={cell['internal_resistance_mohm']:>5.3f}mΩ  "
                f"OCV={cell['ocv_v']:>5.3f}V  "
                f"K={cell['k_value']:>5.3f}"
            )

            producer.flush()
            produced += 1

            if args.count > 0 and produced >= args.count:
                break

            time.sleep(params["production_interval_sec"])

    except KeyboardInterrupt:
        print("\nShutting down cell producer...")

    producer.flush()
    print(f"Total cells produced: {produced}")


if __name__ == "__main__":
    main()
