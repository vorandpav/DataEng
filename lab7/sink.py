"""answers -> Iceberg stream.answers; дубли vacancy_id не пишем."""
from __future__ import annotations

import argparse
import json
import os
import signal
import time

import pyarrow as pa
from confluent_kafka import KafkaError, TopicPartition

from lib import config
from lib.answers import ANSWER_FIELDS, ARROW_SCHEMA, existing_ids, get_or_create_table
from lib.kafka_util import make_consumer
from lib.logs import event, setup_log
from lib.messages import load_validator


def write_batch(table, buffer: list[dict], seen: set[int]) -> tuple[int, int]:
    rows, dups = [], 0
    for rec in buffer:
        if rec["vacancy_id"] in seen:
            dups += 1
            continue
        seen.add(rec["vacancy_id"])
        rows.append({f: rec[f] for f in ANSWER_FIELDS})
    if rows:
        table.append(pa.Table.from_pylist(rows, schema=ARROW_SCHEMA))
    return len(rows), dups


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--exit-after-idle", type=float, default=0, help="выйти, если сообщений не было N секунд")
    args = ap.parse_args()

    log = setup_log("sink")
    validator = load_validator("answer")
    cat = config.catalog()
    table = get_or_create_table(cat)
    seen = existing_ids(table)
    log.info(f"старт sink pid={os.getpid()} таблица={config.ANSWERS_TABLE}, уже записано vacancy_id: {len(seen)}")
    event("sink", event="started", pid=os.getpid(), rows_in_table=len(seen))

    consumer = make_consumer(config.GROUP_SINK)
    consumer.subscribe([config.TOPIC_ANSWERS])

    stop = {"now": False}
    signal.signal(signal.SIGINT, lambda *_: stop.update(now=True))
    signal.signal(signal.SIGTERM, lambda *_: stop.update(now=True))

    buffer: list[dict] = []
    last_offsets: dict[tuple[str, int], int] = {}
    buffer_since = None
    last_msg_at = time.monotonic()
    total_written = total_dups = 0

    def flush() -> None:
        nonlocal buffer, last_offsets, buffer_since, total_written, total_dups
        if not last_offsets:
            return
        written, dups = write_batch(table, buffer, seen)
        consumer.commit(
            offsets=[TopicPartition(t, p, o + 1) for (t, p), o in last_offsets.items()], asynchronous=False
        )
        total_written += written
        total_dups += dups
        log.info(f"append в Iceberg: +{written} строк, дублей пропущено: {dups} (всего в таблице: {len(seen)})")
        event("sink", event="flushed", written=written, duplicates_skipped=dups, rows_in_table=len(seen))
        buffer, last_offsets, buffer_since = [], {}, None

    try:
        while not stop["now"]:
            msg = consumer.poll(1.0)
            now = time.monotonic()
            if msg is not None and msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.info(f"ошибка Kafka: {msg.error()}")
                msg = None
            if msg is not None:
                last_msg_at = now
                try:
                    rec = json.loads(msg.value().decode("utf-8"))
                    validator.validate(rec)
                    buffer.append(rec)
                except Exception as exc:
                    log.info(f"битое сообщение offset={msg.offset()}: {exc}, пропускаю")
                    event("sink", event="bad_message", offset=msg.offset(), error=str(exc))
                last_offsets[(msg.topic(), msg.partition())] = msg.offset()
                buffer_since = buffer_since or now
            if last_offsets and (len(buffer) >= config.SINK_BATCH or now - (buffer_since or now) >= config.SINK_FLUSH_SEC):
                flush()
            if args.exit_after_idle and now - last_msg_at >= args.exit_after_idle and not last_offsets:
                log.info(f"нет новых сообщений {args.exit_after_idle:.0f} с, выхожу")
                break
    finally:
        try:
            flush()
        finally:
            consumer.close()
            cat.engine.dispose()
            log.info(f"стоп: записано {total_written} строк, дублей пропущено {total_dups}")
            event("sink", event="stopped", written=total_written, duplicates_skipped=total_dups)


if __name__ == "__main__":
    main()
