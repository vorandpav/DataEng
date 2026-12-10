import re

ROLE_TARGET = "Программист, разработчик"

NAME_REGEX = re.compile(
    r"(Frontend|Front-end|Front end|фронтенд|фронт-енд)",
    re.IGNORECASE,
)

NAME_PATTERN = r"(?i)(Frontend|Front-end|Front end|фронтенд|фронт-енд)"


def is_frontend(role: str | None, name: str | None) -> bool:
    if role != ROLE_TARGET or not name:
        return False
    return bool(NAME_REGEX.search(name))


def parse_skills(raw: str | None) -> list[str]:
    if not raw:
        return []
    seen: set[str] = set()
    out: list[str] = []
    for part in raw.split(";"):
        skill = part.strip()
        if skill and skill not in seen:
            seen.add(skill)
            out.append(skill)
    return out
