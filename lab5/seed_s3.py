from pathlib import Path

import boto3
from botocore.client import Config

CSV = Path(__file__).resolve().parents[1] / "lab3" / "data" / "it_vacancies_2024.csv"


def main() -> None:
    print("file size", CSV.stat().st_size)
    c = boto3.client(
        "s3",
        endpoint_url="http://127.0.0.1:9000",
        aws_access_key_id="hhadmin",
        aws_secret_access_key="hhadmin-secret",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        region_name="us-east-1",
    )
    try:
        c.create_bucket(Bucket="hh-lake")
        print("bucket created")
    except Exception as e:
        print("create_bucket:", type(e).__name__, e)

    print("uploading...")
    c.upload_file(str(CSV), "hh-lake", "raw/it_vacancies_2024.csv")
    head = c.head_object(Bucket="hh-lake", Key="raw/it_vacancies_2024.csv")
    print("uploaded ContentLength=", head["ContentLength"])
    print("SEED_OK")


if __name__ == "__main__":
    main()
