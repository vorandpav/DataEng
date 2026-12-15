"""Чистый перезапуск: пересоздать топики, удалить таблицу stream.answers, убрать старые журналы."""
from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
from datetime import datetime

from lib import config


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--topics", action="store_true", help="пересоздать топики (offset'ы групп сбросятся)")
    ap.add_argument("--table", action="store_true", help="удалить таблицу stream.answers")
    ap.add_argument("--archive-logs", action="store_true", help="перенести журналы в logs/archive/<время>/")
    args = ap.parse_args()

    if args.topics:
        subprocess.run([sys.executable, "create_topics.py", "--recreate"], check=True, cwd=str(config.ROOT))
    if args.table:
        cat = config.catalog()
        if cat.table_exists(config.ANSWERS_TABLE):
            cat.drop_table(config.ANSWERS_TABLE)
            print(f"таблица {config.ANSWERS_TABLE} удалена")
        else:
            print(f"таблицы {config.ANSWERS_TABLE} нет")
        cat.engine.dispose()
    if args.archive_logs:
        dst = config.LOGS / "archive" / datetime.now().strftime("%Y%m%d_%H%M%S")
        dst.mkdir(parents=True)
        for pattern in ("*.log", "*.jsonl", "*.csv", "*.txt"):
            for f in config.LOGS.glob(pattern):
                shutil.move(str(f), dst / f.name)
        print(f"журналы перенесены в {dst}")


if __name__ == "__main__":
    main()
