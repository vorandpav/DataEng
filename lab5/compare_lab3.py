"""Сверка топ-10 пар с lab3/results/skills_2.csv."""
from __future__ import annotations

import csv
import sys
from pathlib import Path

LAB3 = Path(__file__).resolve().parents[1] / "lab3" / "results" / "skills_2.csv"
OUT = Path(__file__).resolve().parent / "results" / "skills_2.csv"


def top10(path: Path) -> list[tuple[str, int]]:
    rows = list(csv.DictReader(path.open(encoding="utf-8")))
    rows.sort(key=lambda r: (-int(r["count"]), r["key"]))
    return [(r["key"], int(r["count"])) for r in rows[:10]]


def main() -> int:
    if not LAB3.exists():
        print(f"missing {LAB3}")
        return 1
    ref = top10(LAB3)
    print("lab3 top-10:")
    for i, (k, c) in enumerate(ref, 1):
        print(f"  {i}. {c}\t{k}")

    if not OUT.exists():
        print(f"\nlab5 result not found yet: {OUT}")
        print("OK (reference printed)")
        return 0

    got = top10(OUT)
    print("\nlab5 top-10:")
    for i, (k, c) in enumerate(got, 1):
        print(f"  {i}. {c}\t{k}")

    if got == ref:
        print("\nMATCH: top-10 identical to lab3")
        return 0
    print("\nMISMATCH")
    return 2


if __name__ == "__main__":
    sys.exit(main())
