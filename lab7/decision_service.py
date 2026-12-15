"""vacancies -> regex (grade + format) -> answers. Группа decision-service, commit после отправки ответа."""
from __future__ import annotations

import json
import os
import random
import signal
import time

from confluent_kafka import KafkaError, TopicPartition

from lib import config, rules
from lib.kafka_util import make_consumer, make_producer, partitions_of
from lib.logs import event, setup_log
from lib.messages import load_validator, now_iso


def log_committed_at_start(consumer, log) -> None:
    try:
        parts = partitions_of(consumer, config.TOPIC_VACANCIES)
        res = consumer.committed([TopicPartition(config.TOPIC_VACANCIES, p) for p in parts], timeout=10)
        info = {tp.partition: (tp.offset if tp.offset >= 0 else None) for tp in res}
        log.info(f"закоммиченные offset'ы группы {config.GROUP_DECISION} на старте: {info}")
        event("decision", event="committed_at_start", offsets=info)
    except Exception as exc:
        log.info(f"не удалось прочитать закоммиченные offset'ы: {exc}")


def main() -> None:
    log = setup_log("decision_service")
    v_in, v_out = load_validator("vacancy"), load_validator("answer")
    consumer, producer = make_consumer(config.GROUP_DECISION), make_producer()
    stop = {"now": False}

    def _on_signal(signum, _frame):
        log.info(f"сигнал {signum}: дорабатываю текущую вакансию и выхожу")
        stop["now"] = True

    signal.signal(signal.SIGINT, _on_signal)
    signal.signal(signal.SIGTERM, _on_signal)

    log.info(f"старт decision_service pid={os.getpid()} group={config.GROUP_DECISION} model={rules.MODEL_NAME}")
    event("decision", event="started", pid=os.getpid(), group=config.GROUP_DECISION, model=rules.MODEL_NAME)
    log_committed_at_start(consumer, log)
    consumer.subscribe([config.TOPIC_VACANCIES])

    processed, first_logged = 0, False
    try:
        while not stop["now"]:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.info(f"ошибка Kafka: {msg.error()}")
                continue
            if not first_logged:
                log.info(f"первое сообщение после старта: partition={msg.partition()} offset={msg.offset()}")
                event("decision", event="first_message", partition=msg.partition(), offset=msg.offset())
                first_logged = True

            try:
                vac = json.loads(msg.value().decode("utf-8"))
                v_in.validate(vac)
            except Exception as exc:
                log.info(f"битое сообщение offset={msg.offset()}: {exc}, пропускаю")
                event("decision", event="bad_message", offset=msg.offset(), error=str(exc))
                consumer.commit(message=msg, asynchronous=False)
                continue

            t0 = time.perf_counter()
            result = rules.decide(vac["name"], vac["description"])
            time.sleep(random.uniform(config.REGEX_SLEEP_MIN, config.REGEX_SLEEP_MAX))
            latency = time.perf_counter() - t0

            answer = {
                "vacancy_id": vac["vacancy_id"],
                "grade": result["grade"],
                "work_format": result["work_format"],
                "model": rules.MODEL_NAME,
                "answered_at": now_iso(),
            }
            v_out.validate(answer)

            failed: list[str] = []
            producer.produce(
                config.TOPIC_ANSWERS,
                key=str(answer["vacancy_id"]),
                value=json.dumps(answer, ensure_ascii=False).encode("utf-8"),
                on_delivery=lambda err, _m: failed.append(str(err)) if err is not None else None,
            )
            if producer.flush(30) != 0 or failed:
                raise RuntimeError(f"ответ по вакансии {vac['vacancy_id']} не доставлен: {failed}")

            consumer.commit(message=msg, asynchronous=False)
            processed += 1
            log.info(
                f"[{processed}] vacancy_id={vac['vacancy_id']} offset={msg.offset()} -> "
                f"{answer['grade']} / {answer['work_format']}  ({latency:.1f} с)"
            )
            event(
                "decision",
                event="processed",
                vacancy_id=vac["vacancy_id"],
                partition=msg.partition(),
                offset=msg.offset(),
                latency_s=round(latency, 3),
                grade=answer["grade"],
                work_format=answer["work_format"],
                model=rules.MODEL_NAME,
            )
    finally:
        consumer.close()
        log.info(f"стоп, обработано в этом запуске: {processed}")
        event("decision", event="stopped", processed=processed)


if __name__ == "__main__":
    main()
