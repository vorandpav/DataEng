from __future__ import annotations

import csv
from collections import defaultdict
from itertools import combinations
from pathlib import Path
from statistics import median

import pyarrow.compute as pc

from lib import config
from lib.variant import is_frontend, parse_skills


def top10_from_skills_csv(path: Path) -> list[tuple[str, int]]:
    rows = list(csv.DictReader(path.open(encoding="utf-8")))
    rows.sort(key=lambda r: (-int(r["count"]), r["key"]))
    return [(r["key"], int(r["count"])) for r in rows[:10]]


def top10_from_gold(size: int) -> list[tuple[str, int]]:
    table = config.catalog().load_table(config.GOLD_TABLE).scan().to_arrow()
    sub = table.filter(pc.equal(table.column("stack_size"), size))
    idx = pc.sort_indices(sub, sort_keys=[("vacancies", "descending"), ("skills", "ascending")])
    top = sub.take(idx.slice(0, 10))
    return [
        (s, int(v))
        for s, v in zip(top.column("skills").to_pylist(), top.column("vacancies").to_pylist())
    ]


def compare_counts() -> bool:
    ok = True
    for size, name in [(1, "skills_1.csv"), (2, "skills_2.csv"), (3, "skills_3.csv")]:
        ref = top10_from_skills_csv(config.LAB3_RESULTS / name)
        got = top10_from_gold(size)
        print(f"\n=== stack_size={size} vs lab3/{name} ===")
        print("lab3:")
        for i, (k, c) in enumerate(ref, 1):
            print(f"  {i:2d}. {c:4d}  {k}")
        print("gold:")
        for i, (k, c) in enumerate(got, 1):
            print(f"  {i:2d}. {c:4d}  {k}")
        if got == ref:
            print("MATCH: топ-10 по числу вакансий совпал")
        elif [k for k, _ in ref] == [k for k, _ in got]:
            ok = False
            print("СОСТАВ топ-10 совпал, COUNTS ниже (silver отбрасывает published_at > snapshot_date)")
            for i, (a, b) in enumerate(zip(ref, got), 1):
                if a != b:
                    print(f"  pos {i}: lab3={a}  gold={b}  delta={b[1] - a[1]}")
        else:
            ok = False
            print("MISMATCH")
            for i, (a, b) in enumerate(zip(ref, got), 1):
                if a != b:
                    print(f"  pos {i}: lab3={a}  gold={b}")
    print(
        "\nВ lab3 не было отбраковки published_at > snapshot_date, "
        "поэтому vacancies в gold меньше. Порядок топ-навыков обычно тот же."
    )
    return ok


def _num(value) -> float | None:
    if value is None or str(value).strip() == "":
        return None
    try:
        return float(value)
    except ValueError:
        return None


def _mid(salary_from, salary_to) -> float | None:
    if salary_from is None and salary_to is None:
        return None
    if salary_from is not None and salary_to is not None:
        return (salary_from + salary_to) / 2.0
    if salary_from is not None:
        return float(salary_from)
    return float(salary_to)


def control_median_no_ndfl() -> None:
    print("\n=== контрольная медиана без 0.87 (формула lab3) ===")
    vacancies = []
    with config.CSV_PATH.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        n_csv = 0
        for row in reader:
            n_csv += 1
            if not is_frontend(row.get("role"), row.get("name")):
                continue
            if str(row.get("currency") or "").strip() != "RUR":
                continue
            skills = parse_skills(row.get("key_skills"))
            if not skills:
                continue
            sal = _mid(_num(row.get("salary_from")), _num(row.get("salary_to")))
            if sal is None:
                continue
            vacancies.append((skills, sal))
    print(f"CSV rows: {n_csv}")
    print(f"Frontend + RUR + salary: {len(vacancies)}")

    pair_sals: dict[str, list[float]] = defaultdict(list)
    triple_sals: dict[str, list[float]] = defaultdict(list)
    for skills, sal in vacancies:
        for pair in combinations(skills, 2):
            pair_sals["|".join(sorted(pair))].append(sal)
        for triple in combinations(skills, 3):
            triple_sals["|".join(sorted(triple))].append(sal)

    def check_file(path: Path, store: dict[str, list[float]]) -> tuple[int, int]:
        rows = list(csv.DictReader(path.open(encoding="utf-8")))
        match = 0
        for r in rows:
            vals = store.get(r["skills"], [])
            if len(vals) < config.SALARY_SUPPORT_HW3:
                print(f"  SKIP {r['skills']}: support={len(vals)} < 30")
                continue
            got = float(median(vals))
            expected = float(r["set_median"])
            if abs(got - expected) < 1.0 or abs(round(got) - round(expected)) < 1:
                match += 1
            else:
                print(f"  DIFF {r['skills']}: control={got:.1f} lab3={expected:.1f} n={len(vals)}")
        return match, len(rows)

    print("\nпары (salary_pairs_up/down):")
    m1, t1 = check_file(config.LAB3_RESULTS / "salary_pairs_up.csv", pair_sals)
    m2, t2 = check_file(config.LAB3_RESULTS / "salary_pairs_down.csv", pair_sals)
    print(f"  совпало set_median: {m1 + m2} / {t1 + t2}")
    print("\nтройки (salary_triples_up/down):")
    m3, t3 = check_file(config.LAB3_RESULTS / "salary_triples_up.csv", triple_sals)
    m4, t4 = check_file(config.LAB3_RESULTS / "salary_triples_down.csv", triple_sals)
    print(f"  совпало set_median: {m3 + m4} / {t3 + t4}")
    print("\nВ ДЗ 3 зарплата — середина вилки, без перевода gross в сумму на руки.")
    print("В lab6 при gross=true сумма умножается на 0.87, поэтому медиана витрины другая.")


def main() -> None:
    print("сверка топ-10 счётчиков с lab3/results/skills_*.csv")
    counts_ok = compare_counts()
    control_median_no_ndfl()
    print("\n=== итог сверки счётчиков ===")
    print("MATCH" if counts_ok else "MISMATCH по топ-10 counts")


if __name__ == "__main__":
    main()
