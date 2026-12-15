"""Батч из silver: новые→старые, дедуп description из bronze, первые N."""
from __future__ import annotations

import argparse
import json
from datetime import date

from pyiceberg.expressions import In

from lib import config


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=config.BATCH_SIZE)
    ap.add_argument("--out", default=str(config.DATA / "batch.jsonl"))
    args = ap.parse_args()

    cat = config.catalog()
    silver = (
        cat.load_table(config.SILVER_TABLE)
        .scan(selected_fields=("vacancy_id", "name", "published_at"))
        .to_arrow()
        .to_pylist()
    )
    print(f"silver строк (вариант Frontend): {len(silver)}")

    rows, bad_id = [], 0
    for r in silver:
        raw = (r["vacancy_id"] or "").strip()
        if not raw.isdigit():
            bad_id += 1
            continue
        r["raw_id"], r["vacancy_id"] = raw, int(raw)
        rows.append(r)
    print(f"vacancy_id не число (отброшено): {bad_id}")

    rows.sort(key=lambda r: (r["published_at"].date() if r["published_at"] else date.min, r["vacancy_id"]), reverse=True)

    bronze = cat.load_table(config.BRONZE_TABLE)
    cols = [f.name for f in bronze.schema().fields]
    if config.DESC_COLUMN not in cols:
        raise SystemExit(f"в {config.BRONZE_TABLE} нет колонки {config.DESC_COLUMN!r}; есть: {cols}")
    ids = sorted({r["raw_id"] for r in rows})
    found = (
        bronze.scan(row_filter=In("vacancy_id", ids), selected_fields=("vacancy_id", config.DESC_COLUMN, "snapshot_date"))
        .to_arrow()
        .to_pylist()
    )
    found.sort(key=lambda b: b["snapshot_date"] or "")
    desc = {(b["vacancy_id"] or "").strip(): b[config.DESC_COLUMN] for b in found}

    no_desc = 0
    seen_desc: set[str] = set()
    seen_id: set[int] = set()
    dup_desc = dup_id = 0
    batch = []
    for r in rows:
        text = desc.get(r["raw_id"])
        if not text or not text.strip():
            no_desc += 1
            continue
        if text in seen_desc:
            dup_desc += 1
            continue
        if r["vacancy_id"] in seen_id:
            dup_id += 1
            continue
        seen_desc.add(text)
        seen_id.add(r["vacancy_id"])
        batch.append({**r, "description": text})
    print(f"нет описания в bronze (отброшено): {no_desc}")
    print(f"дубли по description (отброшено): {dup_desc}")
    print(f"повтор vacancy_id с другим описанием (отброшено): {dup_id}")

    batch = batch[: args.limit]
    with open(args.out, "w", encoding="utf-8") as f:
        for r in batch:
            f.write(
                json.dumps(
                    {
                        "vacancy_id": r["vacancy_id"],
                        "name": r["name"],
                        "description": r["description"],
                        "published_at": str(r["published_at"]),
                    },
                    ensure_ascii=False,
                )
                + "\n"
            )
    print(f"в батче: {len(batch)} -> {args.out}")
    if batch:
        print(f"даты публикации: {batch[0]['published_at']} ... {batch[-1]['published_at']}")
    if len(batch) < 150:
        print("ВНИМАНИЕ: меньше 150 вакансий, это минус балл")
    cat.engine.dispose()


if __name__ == "__main__":
    main()
