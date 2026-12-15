"""Прогон: сервисы + стоп-тест decision на ~75 + ожидание конца."""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from confluent_kafka import Consumer, KafkaException

from lib import config
from lib.kafka_util import group_progress

ROOT = Path(__file__).resolve().parent
PY = sys.executable
STOP_AT = 75
IDLE_SEC = 120
DONE_IDLE = 30


def spawn(name: str, args: list[str]) -> subprocess.Popen:
    log = open(config.LOGS / f"run_{name}.out", "w", encoding="utf-8")
    return subprocess.Popen(
        [PY, *args],
        cwd=str(ROOT),
        stdout=log,
        stderr=subprocess.STDOUT,
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
    )


def kill(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    proc.kill()
    try:
        proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        pass


def decision_consumed() -> int:
    c = Consumer({"bootstrap.servers": config.KAFKA, "group.id": config.GROUP_DECISION, "enable.auto.commit": False})
    try:
        return group_progress(c, config.TOPIC_VACANCIES)["consumed"]
    finally:
        c.close()


def wait_kafka(timeout: float = 60.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        c = Consumer({"bootstrap.servers": config.KAFKA, "group.id": "_ready", "enable.auto.commit": False})
        try:
            group_progress(c, config.TOPIC_VACANCIES)
            return
        except (KafkaException, SystemExit):
            time.sleep(1)
        finally:
            c.close()
    raise SystemExit("Kafka/топики не готовы")


def lag_snapshot(tag: str) -> None:
    out = subprocess.run(
        [
            "docker",
            "exec",
            "lab7-kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--describe",
            "--group",
            config.GROUP_DECISION,
        ],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    path = config.LOGS / f"lag_{tag}.txt"
    path.write_text(out.stdout + out.stderr, encoding="utf-8")
    print(f"лаг {tag}:\n{out.stdout.strip()}")


def main() -> None:
    config.LOGS.mkdir(exist_ok=True)
    if not (config.DATA / "batch.jsonl").exists():
        raise SystemExit("нет data/batch.jsonl: сначала py prepare_batch.py")

    print("сброс...")
    subprocess.run([PY, "reset.py", "--topics", "--table", "--archive-logs"], cwd=str(ROOT), check=True)
    wait_kafka()

    print("старт monitor / sink / decision...")
    monitor = spawn("monitor", ["monitor.py", "--interval", "5"])
    sink = spawn("sink", ["sink.py"])
    decision = spawn("decision", ["decision_service.py"])
    time.sleep(3)

    print("producer...")
    producer = spawn("producer", ["producer.py"])
    if producer.wait() != 0:
        kill(decision)
        kill(sink)
        kill(monitor)
        raise SystemExit("producer упал")

    print(f"жду consumed >= {STOP_AT}...")
    while True:
        n = decision_consumed()
        print(f"  consumed={n}")
        if n >= STOP_AT:
            break
        if decision.poll() is not None:
            raise SystemExit("decision умер до стоп-теста")
        if monitor.poll() is not None:
            raise SystemExit("monitor упал — смотри logs/run_monitor.out")
        time.sleep(3)

    print(f"kill decision pid={decision.pid}")
    lag_snapshot("before_kill")
    decision.kill()
    decision.wait(timeout=15)
    print(f"простой {IDLE_SEC} с...")
    time.sleep(IDLE_SEC)
    lag_snapshot("during_idle")

    print("рестарт decision...")
    decision = spawn("decision", ["decision_service.py"])
    time.sleep(2)
    lag_snapshot("after_restart")

    quiet = 0
    while quiet < DONE_IDLE:
        c = Consumer(
            {"bootstrap.servers": config.KAFKA, "group.id": config.GROUP_DECISION, "enable.auto.commit": False}
        )
        try:
            prog = group_progress(c, config.TOPIC_VACANCIES)
        finally:
            c.close()
        print(f"  total={prog['total']} consumed={prog['consumed']} lag={prog['lag']}")
        if prog["total"] > 0 and prog["lag"] == 0:
            quiet += 5
        else:
            quiet = 0
        if decision.poll() is not None and prog["lag"] > 0:
            raise SystemExit("decision умер, лаг ещё есть")
        time.sleep(5)

    time.sleep(15)
    lag_snapshot("end")
    kill(decision)
    kill(sink)
    kill(monitor)
    print("готово: py verify.py && py summarize.py")


if __name__ == "__main__":
    main()
