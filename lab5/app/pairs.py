from __future__ import annotations

import csv
import io
import os
import time
from collections import Counter
from pathlib import Path

import boto3
from botocore.client import Config

from lib.variant import emit_pairs, is_frontend, parse_skills

CHUNK = int(os.environ.get("CHUNK_SIZE", str(16 * 1024 * 1024)))
TOP_N = int(os.environ.get("TOP_N", "10"))


def env(name: str, default: str | None = None) -> str:
    v = os.environ.get(name, default)
    if v is None or v == "":
        raise SystemExit(f"missing env {name}")
    return v


def s3():
    return boto3.client(
        "s3",
        endpoint_url=env("S3_ENDPOINT"),
        aws_access_key_id=env("S3_ACCESS_KEY", "hhadmin"),
        aws_secret_access_key=env("S3_SECRET_KEY", "hhadmin-secret"),
        config=Config(signature_version="s3v4"),
        region_name=os.environ.get("S3_REGION", "us-east-1"),
    )


def object_size(client) -> int:
    return client.head_object(
        Bucket=env("S3_BUCKET", "hh-lake"),
        Key=env("S3_KEY", "raw/it_vacancies_2024.csv"),
    )["ContentLength"]


def read_range_s3(client, start: int, end: int) -> bytes:
    bucket = env("S3_BUCKET", "hh-lake")
    key = env("S3_KEY", "raw/it_vacancies_2024.csv")
    rng = f"bytes={start}-{end}"
    try:
        return client.get_object(Bucket=bucket, Key=key, Range=rng)["Body"].read()
    except Exception:
        return client.get_object(Bucket=bucket, Key=key, Range=rng)["Body"].read()


def read_range_local(path: Path, start: int, end: int) -> bytes:
    with path.open("rb") as f:
        f.seek(start)
        return f.read(end - start + 1)


def load_header(reader, size: int) -> dict[str, int]:
    head = reader(0, min(8191, size - 1)).decode("utf-8", errors="replace")
    line = head.split("\n", 1)[0]
    cols = next(csv.reader(io.StringIO(line)))
    return {name: i for i, name in enumerate(cols)}


def process_range(reader, size: int, start: int, end: int) -> tuple[Counter, int]:
    c2: Counter = Counter()
    matched = 0
    header = load_header(reader, size)
    idx_role = header["role"]
    idx_name = header["name"]
    idx_skills = header["key_skills"]
    need = max(idx_role, idx_name, idx_skills)

    carry = ""
    pos = start
    if start > 0:
        back = max(0, start - 64 * 1024)
        prefix = reader(back, start - 1).decode("utf-8", errors="replace")
        nl = prefix.rfind("\n")
        carry = prefix[nl + 1 :] if nl != -1 else prefix

    t0 = time.perf_counter()
    while pos <= end:
        chunk_end = min(pos + CHUNK - 1, end)
        text = carry + reader(pos, chunk_end).decode("utf-8", errors="replace")

        if chunk_end < end:
            cut = text.rfind("\n")
            if cut == -1:
                carry = text
                pos = chunk_end + 1
                continue
            carry, text = text[cut + 1 :], text[:cut]
        else:
            if end < size - 1:
                cut = text.rfind("\n")
                if cut != -1:
                    text = text[:cut]
            carry = ""

        buf = io.StringIO(text)
        if start == 0 and pos == 0:
            # пропустить CSV-заголовок один раз
            try:
                next(csv.reader(buf))
            except StopIteration:
                pos = chunk_end + 1
                continue

        for row in csv.reader(buf):
            if len(row) <= need:
                continue
            if not is_frontend(row[idx_role], row[idx_name]):
                continue
            skills = parse_skills(row[idx_skills])
            if not skills:
                continue
            matched += 1
            emit_pairs(skills, c2)

        pos = chunk_end + 1
        done = min(chunk_end + 1, end + 1) - start
        total = max(1, end - start + 1)
        print(f"  read {done}/{total} ({100 * done / total:.1f}% of part)", flush=True)

    print(
        f"part matched={matched} unique_pairs={len(c2)} "
        f"elapsed={time.perf_counter() - t0:.1f}s"
    )
    return c2, matched


def print_top(counter: Counter, title: str, n: int = TOP_N) -> None:
    print(title)
    for key, count in counter.most_common(n):
        print(f"  {count}\t{key}")


def write_counts_local(path: Path, counter: Counter) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["key", "count"])
        for key, count in sorted(counter.items()):
            w.writerow([key, count])


def upload_counts(client, counter: Counter, key: str) -> None:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(["key", "count"])
    for k, c in sorted(counter.items()):
        w.writerow([k, c])
    body = buf.getvalue().encode("utf-8")
    client.put_object(
        Bucket=env("S3_BUCKET", "hh-lake"),
        Key=key,
        Body=body,
        ContentType="text/csv",
    )
    print(f"uploaded s3://{env('S3_BUCKET', 'hh-lake')}/{key} bytes={len(body)}")


def mode_count() -> None:
    input_mode = os.environ.get("INPUT", "local").lower()
    start = int(os.environ.get("BYTE_START", "0"))
    end_env = os.environ.get("BYTE_END", "")
    part_id = os.environ.get("PART_ID", "full")

    if input_mode == "s3":
        client = s3()
        size = object_size(client)
        end = int(end_env) if end_env else size - 1
        print(f"S3 size={size} range={start}-{end} part={part_id}")
        reader = lambda a, b: read_range_s3(client, a, b)
        c2, matched = process_range(reader, size, start, end)
        out_key = os.environ.get(
            "OUT_KEY",
            f"{os.environ.get('OUT_PREFIX', 'results/frontend')}/parts/{part_id}.csv",
        )
        upload_counts(client, c2, out_key)
        if part_id == "full" or os.environ.get("WRITE_FINAL", "0") == "1":
            upload_counts(
                client,
                c2,
                os.environ.get(
                    "FINAL_KEY",
                    f"{os.environ.get('OUT_PREFIX', 'results/frontend')}/skills_2.csv",
                ),
            )
    else:
        path = Path(os.environ.get("LOCAL_PATH", "/data/it_vacancies_2024.csv"))
        size = path.stat().st_size
        end = int(end_env) if end_env else size - 1
        print(f"LOCAL {path} size={size} range={start}-{end} part={part_id}")
        reader = lambda a, b: read_range_local(path, a, b)
        c2, matched = process_range(reader, size, start, end)
        out = Path(os.environ.get("OUT_PATH", f"/out/skills_2_{part_id}.csv"))
        write_counts_local(out, c2)
        print(f"wrote {out}")

    print(f"matched vacancies: {matched}")
    print_top(c2, f"top-{TOP_N} pairs:")


def mode_merge() -> None:
    client = s3()
    bucket = env("S3_BUCKET", "hh-lake")
    prefix = os.environ.get(
        "PARTS_PREFIX",
        f"{os.environ.get('OUT_PREFIX', 'results/frontend')}/parts/",
    )
    print(f"merge s3://{bucket}/{prefix}")
    total: Counter = Counter()
    keys: list[str] = []
    token = None
    while True:
        kw: dict = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kw["ContinuationToken"] = token
        resp = client.list_objects_v2(**kw)
        for obj in resp.get("Contents", []):
            if obj["Key"].endswith(".csv"):
                keys.append(obj["Key"])
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")

    if not keys:
        raise SystemExit("no part csv found to merge")

    for key in sorted(keys):
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
        for row in csv.DictReader(io.StringIO(body)):
            total[row["key"]] += int(row["count"])
        print(f"  merged {key} running_unique={len(total)}")

    final_key = os.environ.get(
        "FINAL_KEY",
        f"{os.environ.get('OUT_PREFIX', 'results/frontend')}/skills_2.csv",
    )
    upload_counts(client, total, final_key)
    print(f"matched parts={len(keys)} unique_pairs={len(total)}")
    print_top(total, f"top-{TOP_N} pairs:")


def main() -> None:
    mode = os.environ.get("MODE", "count").lower()
    print(f"lab5 pairs mode={mode}", flush=True)
    if mode == "merge":
        mode_merge()
    else:
        mode_count()


if __name__ == "__main__":
    main()
