from __future__ import annotations

import re

MODEL_NAME = "regex-v1"
GRADES = ["junior", "middle", "senior", "lead"]
FORMATS = ["офис", "гибрид", "удалённо", "не указано"]

GRADE_PATTERNS = {
    "lead": r"(?<!\w)(?:team\s*lead|tech\s*lead|тим[\s-]?лид\w*|тех[\s-]?лид\w*|lead(?:er)?|"
            r"лид(?:ер\w*|а|у|ом)?|руководител\w+\s+(?:команд|групп|отдел|направлен)\w*)(?!\w)",
    "senior": r"(?<!\w)(?:senior|сеньор\w*|синьор\w*|сениор\w*|"
              r"старш\w+\s+(?:разработчик|аналитик|инженер|специалист|программист)\w*)(?!\w)",
    "middle": r"(?<!\w)(?:middle|миддл\w*|мидл\w*|mid[\s-]?level)(?!\w)",
    "junior": r"(?<!\w)(?:junior|джуниор\w*|джун\w*|начинающ\w+|стаж[её]р\w*|intern(?:ship)?|trainee)(?!\w)",
}
GRADE_PRIORITY = {"lead": 4, "senior": 3, "middle": 2, "junior": 1}
GRADE_RE = {g: re.compile(p, re.IGNORECASE) for g, p in GRADE_PATTERNS.items()}

FORMAT_PATTERNS = {
    "гибрид": r"гибрид\w*|hybrid",
    "удалённо": r"удал[её]нн\w*|remote|дистанцион\w*|из\s+дома|на\s+дому|из\s+любой\s+точки",
    "офис": r"офис\w*|office|на\s+территории\s+(?:работодателя|заказчика|компании)",
}
FORMAT_ORDER = ["гибрид", "удалённо", "офис"]
FORMAT_RE = {f: re.compile(p, re.IGNORECASE) for f, p in FORMAT_PATTERNS.items()}


def detect_grade(name: str, description: str) -> str:
    for text in (name.lower(), description.lower()):
        found = {g: len(rx.findall(text)) for g, rx in GRADE_RE.items()}
        found = {g: c for g, c in found.items() if c}
        if found:
            return max(found, key=lambda g: (found[g], GRADE_PRIORITY[g]))
    return "unknown"


def detect_format(name: str, description: str) -> str:
    text = f"{name}\n{description}".lower()
    for fmt in FORMAT_ORDER:
        if FORMAT_RE[fmt].search(text):
            return fmt
    return "не указано"


def decide(name: str, description: str) -> dict:
    return {
        "grade": detect_grade(name, description),
        "work_format": detect_format(name, description),
        "n_chunks": 1,
        "n_calls": 0,
    }
