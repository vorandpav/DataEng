"""Батч -> топик vacancies."""
from __future__ import annotations

import argparse
import json
import time

from confluent_kafka import Consumer

from lib import config
from lib.kafka_util import make_producer, topic_total
from lib.logs import event, setup_log
from lib.messages import load_validator, now_iso


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", default=str(config.DATA / "batch.jsonl"))
    ap.add_argument("--delay", type=float, default=0.0, help="пауза между сообщениями, сек")
    ap.add_argument("--force", action="store_true", help="слать, даже если в топике уже есть сообщения")
    args = ap.parse_args()

    log = setup_log("producer")
    validator = load_validator("vacancy")

    probe = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "_probe", "enable.auto.commit": False})
    already = topic_total(probe, config.TOPIC_VACANCIES)
    probe.close()
    if already and not args.force:
        raise SystemExit(
            f"в топике {config.TOPIC_VACANCIES} уже {already} сообщений: py create_topics.py --recreate или --force"
        )

    with open(args.batch, encoding="utf-8") as f:
        records = [json.loads(line) for line in f if line.strip()]
    log.info(f"отправка {len(records)} вакансий в топик {config.TOPIC_VACANCIES}")

    producer = make_producer()
    stats = {"delivered": 0, "failed": 0}

    def on_delivery(err, _msg):
        if err is not None:
            stats["failed"] += 1
            log.info(f"не доставлено: {err}")
        else:
            stats["delivered"] += 1

    for i, rec in enumerate(records, 1):
        message = {
            "vacancy_id": int(rec["vacancy_id"]),
            "name": rec["name"],
            "description": rec["description"],
            "sent_at": now_iso(),
        }
        validator.validate(message)
        payload = json.dumps(message, ensure_ascii=False).encode("utf-8")
        while True:
            try:
                producer.produce(config.TOPIC_VACANCIES, key=str(message["vacancy_id"]), value=payload, on_delivery=on_delivery)
                break
            except BufferError:
                producer.poll(0.5)
        producer.poll(0)
        event("producer", event="sent", n=i, vacancy_id=message["vacancy_id"])
        if args.delay:
            time.sleep(args.delay)

    producer.flush()
    log.info(f"готово: отправлено {len(records)}, доставлено {stats['delivered']}, ошибок {stats['failed']}")
    if stats["failed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
