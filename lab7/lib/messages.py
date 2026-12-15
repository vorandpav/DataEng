from __future__ import annotations

import json
from datetime import datetime

from jsonschema import Draft202012Validator

from lib import config


def load_validator(name: str) -> Draft202012Validator:
    schema = json.loads((config.SCHEMAS / f"{name}.schema.json").read_text(encoding="utf-8"))
    return Draft202012Validator(schema)


def now_iso() -> str:
    return datetime.now().isoformat(timespec="seconds")
