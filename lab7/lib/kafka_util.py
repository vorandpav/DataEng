from __future__ import annotations

from confluent_kafka import Consumer, Producer, TopicPartition

from lib import config


def make_producer(**extra) -> Producer:
    conf = {
        "bootstrap.servers": config.KAFKA,
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
    }
    conf.update(extra)
    return Producer(conf)


def make_consumer(group: str, **extra) -> Consumer:
    conf = {
        "bootstrap.servers": config.KAFKA,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "max.poll.interval.ms": 900_000,
        "session.timeout.ms": 30_000,
    }
    conf.update(extra)
    return Consumer(conf)


def partitions_of(consumer: Consumer, topic: str) -> list[int]:
    info = consumer.list_topics(topic, timeout=10).topics.get(topic)
    return sorted(info.partitions.keys())


def topic_total(consumer: Consumer, topic: str) -> int:
    total = 0
    for p in partitions_of(consumer, topic):
        lo, hi = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        total += hi - lo
    return total


def group_progress(consumer: Consumer, topic: str) -> dict:
    parts = partitions_of(consumer, topic)
    wm = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in parts}
    committed = consumer.committed([TopicPartition(topic, p) for p in parts], timeout=10)
    total = sum(hi - lo for lo, hi in wm.values())
    consumed = 0
    for tp in committed:
        lo, hi = wm[tp.partition]
        if tp.offset >= 0:
            consumed += min(max(tp.offset, lo), hi) - lo
    return {"total": total, "consumed": consumed, "lag": total - consumed}
