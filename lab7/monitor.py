"""Лаг и скорость -> logs/metrics.csv."""
from __future__ import annotations

import argparse
import csv
import time
from datetime import datetime

from confluent_kafka import Consumer, KafkaException

from lib import config
from lib.kafka_util import group_progress

HEADER = [
    "ts",
    "vacancies_total",
    "decision_consumed",
    "lag_decision",
    "answers_total",
    "lag_sink",
    "iceberg_rows",
    "pending_iceberg",
    "speed_per_min",
]


def progress(consumer: Consumer, topic: str) -> dict:
    last = None
    for i in range(20):
        try:
            return group_progress(consumer, topic)
        except KafkaException as exc:
            last = exc
            time.sleep(min(2.0, 0.3 * (i + 1)))
    raise last  # type: ignore[misc]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--interval", type=float, default=5.0)
    ap.add_argument("--out", default=str(config.LOGS / "metrics.csv"))
    ap.add_argument("--no-iceberg", action="store_true")
    args = ap.parse_args()

    def group_consumer(group: str) -> Consumer:
        return Consumer({"bootstrap.servers": config.KAFKA, "group.id": group, "enable.auto.commit": False})

    c_dec, c_sink = group_consumer(config.GROUP_DECISION), group_consumer(config.GROUP_SINK)
    cat = None if args.no_iceberg else config.catalog()
    prev = None

    with open(args.out, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(HEADER)
        print("\t".join(HEADER))
        try:
            while True:
                t = time.monotonic()
                try:
                    dec = progress(c_dec, config.TOPIC_VACANCIES)
                    snk = progress(c_sink, config.TOPIC_ANSWERS)
                except KafkaException as exc:
                    print(f"kafka не готова: {exc}")
                    time.sleep(args.interval)
                    continue

                rows = ""
                if cat is not None:
                    try:
                        table = cat.load_table(config.ANSWERS_TABLE)
                        rows = table.scan(selected_fields=("vacancy_id",)).to_arrow().num_rows
                    except Exception:
                        rows = ""

                speed = ""
                if prev is not None:
                    speed = round((dec["consumed"] - prev[1]) / ((t - prev[0]) / 60), 2)
                prev = (t, dec["consumed"])

                line = [
                    datetime.now().isoformat(timespec="seconds"),
                    dec["total"],
                    dec["consumed"],
                    dec["lag"],
                    snk["total"],
                    snk["lag"],
                    rows,
                    (dec["total"] - rows) if rows != "" else "",
                    speed,
                ]
                writer.writerow(line)
                fh.flush()
                print("\t".join(map(str, line)))
                time.sleep(max(0.0, args.interval - (time.monotonic() - t)))
        except KeyboardInterrupt:
            pass
        finally:
            c_dec.close()
            c_sink.close()
            if cat is not None:
                cat.engine.dispose()


if __name__ == "__main__":
    main()
