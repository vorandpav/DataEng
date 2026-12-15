"""Создаёт топики vacancies и answers (одна партиция). --recreate: сначала удалить."""
from __future__ import annotations

import argparse
import time

from confluent_kafka.admin import AdminClient, NewTopic

from lib import config


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--recreate", action="store_true")
    args = ap.parse_args()

    admin = AdminClient({"bootstrap.servers": config.KAFKA})
    names = [config.TOPIC_VACANCIES, config.TOPIC_ANSWERS]
    existing = set(admin.list_topics(timeout=15).topics)

    if args.recreate:
        for name, fut in admin.delete_topics([n for n in names if n in existing], operation_timeout=30).items():
            fut.result()
            print(f"удалён топик {name}")
        for _ in range(30):
            if not set(names) & set(admin.list_topics(timeout=15).topics):
                break
            time.sleep(1)
        existing = set()

    new = [NewTopic(n, num_partitions=1, replication_factor=1) for n in names if n not in existing]
    for name, fut in admin.create_topics(new).items():
        fut.result()
        print(f"создан топик {name}")
    for n in names:
        if n in existing:
            print(f"топик {n} уже есть")


if __name__ == "__main__":
    main()
