"""Скорость, рестарты и лаг из журналов."""
from __future__ import annotations

import csv
import json
from datetime import datetime

from lib import config


def read_events(name: str) -> list[dict]:
    path = config.LOGS / f"{name}_events.jsonl"
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def ts(e: dict) -> datetime:
    return datetime.fromisoformat(e["ts"])


def main() -> None:
    events = read_events("decision")
    processed = [e for e in events if e["event"] == "processed"]
    if not processed:
        raise SystemExit("в logs/decision_events.jsonl нет обработанных вакансий")

    first, last = ts(processed[0]), ts(processed[-1])
    wall_min = (last - first).total_seconds() / 60
    busy_min = sum(e["latency_s"] for e in processed) / 60
    lat = sorted(e["latency_s"] for e in processed)

    print("== скорость ==")
    print(f"обработано (событий processed): {len(processed)}, уникальных vacancy_id: {len({e['vacancy_id'] for e in processed})}")
    print(f"первое / последнее: {first:%H:%M:%S} .. {last:%H:%M:%S} (по часам {wall_min:.1f} мин, с простоем при остановке)")
    if wall_min > 0:
        print(f"скорость по часам:         {len(processed) / wall_min:.2f} вакансий/мин")
    print(f"скорость чистой обработки: {len(processed) / busy_min:.2f} вакансий/мин (сумма latency_s)")
    print(f"время на вакансию: медиана {lat[len(lat) // 2]:.1f} с, максимум {lat[-1]:.1f} с")

    print("\n== запуски и продолжение после остановки ==")
    starts = [e for e in events if e["event"] == "started"]
    for i, s in enumerate(starts, 1):
        nxt = starts[i] if i < len(starts) else None
        run = [e for e in processed if ts(e) >= ts(s) and (nxt is None or ts(e) < ts(nxt))]
        committed = next(
            (
                e
                for e in events
                if e["event"] == "committed_at_start"
                and ts(e) >= ts(s)
                and (nxt is None or ts(e) < ts(nxt))
            ),
            None,
        )
        print(f"запуск {i}: pid={s['pid']} старт {ts(s):%H:%M:%S}, обработано {len(run)}, "
              f"закоммичено на старте: {committed['offsets'] if committed else '?'}")
        if run:
            print(f"   offset'ы: {run[0]['offset']} .. {run[-1]['offset']}")
    for a, b in zip(starts, starts[1:]):
        before = [e for e in processed if ts(e) < ts(b)]
        after = [e for e in processed if ts(e) >= ts(b)]
        if before and after:
            lo, hi = before[-1]["offset"], after[0]["offset"]
            if hi == lo + 1:
                verdict = "продолжил с нужного места (следующий offset)"
            elif hi <= lo:
                verdict = "повторно обработал уже сделанную вакансию (at-least-once)"
            else:
                verdict = "ПРОПУСК offset'ов, разберитесь"
            print(f"перерыв {ts(after[0]) - ts(before[-1])}: последний offset до остановки {lo}, "
                  f"первый после запуска {hi} -> {verdict}")

    sink = [e for e in read_events("sink") if e["event"] == "flushed"]
    if sink:
        print(f"\n== sink ==\nappend'ов в Iceberg: {len(sink)}, записано: {sum(e['written'] for e in sink)}, "
              f"дублей пропущено: {sum(e['duplicates_skipped'] for e in sink)}")

    metrics = config.LOGS / "metrics.csv"
    print("\n== лаг (logs/metrics.csv) ==")
    if metrics.exists():
        with open(metrics, encoding="utf-8") as f:
            rows = list(csv.DictReader(f))
        lags = [int(r["lag_decision"]) for r in rows if r["lag_decision"] != ""]
        pend = [int(r["pending_iceberg"]) for r in rows if r.get("pending_iceberg", "") != ""]
        if lags:
            print(f"lag_decision: максимум {max(lags)}, в конце {lags[-1]}, замеров {len(lags)}")
        if pend:
            print(f"pending_iceberg: максимум {max(pend)}, в конце {pend[-1]}")
    else:
        print("metrics.csv нет: на время прогона запустите py monitor.py")


if __name__ == "__main__":
    main()
