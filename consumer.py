"""
Consumer: Reads quality check events and monitors production health.

Computes a rolling defect rate per station over a configurable window.
When any station's defect rate exceeds the alert threshold, it flags
the issue with the station name, current rate, and recent failure count.
Prints a summary dashboard every N events so an operator (or downstream
dashboard) can see production health at a glance.

This is the kind of real-time quality monitoring pipeline that feeds
into a Tableau or Grafana dashboard on a factory floor.
"""

import json
from collections import deque
from datetime import datetime
from confluent_kafka import Consumer, KafkaError

KAFKA_BROKER = "localhost:9092"
TOPIC = "quality-events"
GROUP_ID = "quality-monitor"

# Rolling window size: how many recent events per station to track
WINDOW_SIZE = 50

# Alert when defect rate exceeds this percentage
ALERT_THRESHOLD = 0.15  # 15%

# Print a summary dashboard every N total events
DASHBOARD_INTERVAL = 25


class StationMonitor:
    """
    Tracks a rolling window of pass/fail results for a single station.

    Uses a deque (double-ended queue) as a fixed-size sliding window.
    When the window is full, the oldest result is automatically dropped
    as new results are added. This gives us a constant-memory, O(1)
    computation of the rolling defect rate.
    """

    def __init__(self, station_id: str, window_size: int = WINDOW_SIZE):
        self.station_id = station_id
        self.window = deque(maxlen=window_size)
        self.total_events = 0
        self.total_failures = 0

    def record(self, passed: bool):
        """Add a new inspection result to the rolling window."""
        self.window.append(passed)
        self.total_events += 1
        if not passed:
            self.total_failures += 1

    @property
    def defect_rate(self) -> float:
        """Defect rate over the current rolling window."""
        if len(self.window) == 0:
            return 0.0
        failures_in_window = sum(1 for p in self.window if not p)
        return failures_in_window / len(self.window)

    @property
    def window_failures(self) -> int:
        """Number of failures in the current window."""
        return sum(1 for p in self.window if not p)

    def is_alerting(self) -> bool:
        """True if the rolling defect rate exceeds the alert threshold."""
        # Only alert once we have enough data to be meaningful
        return len(self.window) >= 10 and self.defect_rate > ALERT_THRESHOLD


def print_dashboard(monitors: dict):
    """
    Print a summary of all station health.

    In a production system, this data would be written to a database
    or pushed to a visualization tool like Tableau or Grafana.
    """
    print("\n" + "=" * 72)
    print(
        f"  QUALITY DASHBOARD — {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
    )
    print("=" * 72)
    print(
        f"  {'Station':<24} {'Window Rate':>12} {'Window Fails':>13} "
        f"{'Total':>7} {'Status':>10}"
    )
    print("-" * 72)

    for station_id in sorted(monitors.keys()):
        m = monitors[station_id]
        rate = m.defect_rate
        status = "!! ALERT" if m.is_alerting() else "OK"
        print(
            f"  {station_id:<24} {rate:>11.1%} {m.window_failures:>13} "
            f"{m.total_events:>7} {status:>10}"
        )

    print("=" * 72 + "\n")


def main():
    """
    Main consumer loop.

    Subscribes to the quality-events topic, deserializes each event,
    updates the rolling window for that station, checks for alerts,
    and periodically prints a dashboard summary.

    Key Kafka consumer concepts demonstrated:
    - Consumer group (GROUP_ID): allows multiple consumers to split
      partitions for parallel processing
    - Auto offset reset: 'earliest' means a new consumer group reads
      from the beginning of the topic, not just new messages
    - Poll loop: the standard pattern for consuming from Kafka
    """
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BROKER,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([TOPIC])

    # One monitor per station, created on first event
    monitors: dict[str, StationMonitor] = {}
    events_since_dashboard = 0

    print(f"Consuming from topic '{TOPIC}'...")
    print(f"Alert threshold: {ALERT_THRESHOLD:.0%} defect rate")
    print(f"Rolling window: {WINDOW_SIZE} events per station")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Reached end of partition, just wait for more
                    continue
                else:
                    print(f"Consumer error: {msg.error()}")
                    break

            # Deserialize the event
            event = json.loads(msg.value().decode("utf-8"))
            station_id = event["station_id"]
            passed = event["passed"]

            # Create a monitor for this station if we haven't seen it
            if station_id not in monitors:
                monitors[station_id] = StationMonitor(station_id)

            monitor = monitors[station_id]
            monitor.record(passed)

            # Check for alert condition
            if not passed and monitor.is_alerting():
                print(
                    f"  *** ALERT: {station_id} defect rate at "
                    f"{monitor.defect_rate:.1%} "
                    f"({monitor.window_failures}/{len(monitor.window)} "
                    f"in window) ***"
                )

            # Periodic dashboard
            events_since_dashboard += 1
            if events_since_dashboard >= DASHBOARD_INTERVAL:
                print_dashboard(monitors)
                events_since_dashboard = 0

    except KeyboardInterrupt:
        print("\nShutting down consumer...")
    finally:
        # Commit final offsets and leave the consumer group cleanly
        consumer.close()


if __name__ == "__main__":
    main()
