"""Проверка stream.answers и выгрузка data/answers.csv."""
from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter

from lib import config
from lib.answers import ANSWER_FIELDS
from lib.rules import FORMATS, GRADES, MODEL_NAME


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--batch", default=str(config.DATA / "batch.jsonl"))
    ap.add_argument("--out", default=str(config.DATA / "answers.csv"))
    args = ap.parse_args()

    cat = config.catalog()
    rows = cat.load_table(config.ANSWERS_TABLE).scan().to_arrow().to_pylist()
    cat.engine.dispose()

    with open(args.batch, encoding="utf-8") as f:
        sent = {json.loads(line)["vacancy_id"] for line in f if line.strip()}
    ids = Counter(r["vacancy_id"] for r in rows)
    got = set(ids)

    missing, extra = sorted(sent - got), sorted(got - sent)
    dups = sorted(i for i, c in ids.items() if c > 1)
    ok_grades = set(GRADES) | {"unknown"}
    bad_grade = [r for r in rows if r["grade"] not in ok_grades]
    bad_format = [r for r in rows if r["work_format"] not in FORMATS]

    print(f"отправлено (в батче):        {len(sent)}")
    print(f"строк в {config.ANSWERS_TABLE}: {len(rows)} (уникальных vacancy_id: {len(got)})")
    print(f"потеряно:                    {len(missing)} {missing[:20]}")
    print(f"лишних (нет в батче):        {len(extra)} {extra[:20]}")
    print(f"задвоено по vacancy_id:      {len(dups)} {dups[:20]}")
    print(f"недопустимый grade:          {len(bad_grade)}")
    print(f"недопустимый work_format:    {len(bad_format)}")
    print("model:       " + ", ".join(f"{k}={v}" for k, v in Counter(r["model"] for r in rows).most_common()))
    print("grade:       " + ", ".join(f"{k}={v}" for k, v in Counter(r["grade"] for r in rows).most_common()))
    print("work_format: " + ", ".join(f"{k}={v}" for k, v in Counter(r["work_format"] for r in rows).most_common()))

    rows.sort(key=lambda r: (r["answered_at"], r["vacancy_id"]))
    with open(args.out, "w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(ANSWER_FIELDS)
        for r in rows:
            w.writerow([r[c] for c in ANSWER_FIELDS])
    print(f"\nтаблица выгружена: {args.out}")

    ok = not (missing or extra or dups or bad_grade or bad_format) and all(r["model"] == MODEL_NAME for r in rows)
    print("ИТОГ: " + ("потерь и дублей нет" if ok else "ЕСТЬ ПРОБЛЕМЫ"))
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
