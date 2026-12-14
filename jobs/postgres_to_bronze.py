"""
Extract the RDS Postgres tables and load them into the bronze layer on S3.

    python postgres_to_bronze.py                      # load today's (UTC) partition
    python postgres_to_bronze.py --date 2026-12-13    # (re)load a specific partition
    python postgres_to_bronze.py --tables plan cost   # only some tables

One folder per dataset per load date:

    s3://<BRONZE_BUCKET>/raw/<dataset>/<date_loaded>/<dataset>.csv
    s3://<BRONZE_BUCKET>/raw/<dataset>/<date_loaded>/_manifest.json


  * Runs as `etluser` (SELECT only), against the endpoint the RDS API reports.
  * Safe to rerun: the S3 keys are fixed per (dataset, date), so a second run on the
    same day replaces the files rather than adding to them. Anything else under that
    prefix is removed first and the manifest is written last, so a partition without
    a _manifest.json is an incomplete load and must be ignored downstream.
  * Verified: for every dataset, source COUNT(*) == rows in the extracted file ==
    rows read back from S3 (and the S3 copy is byte-identical, by SHA-256). The script
    exits non-zero if any dataset fails.

Needs: boto3 and psycopg (v3). AWS_ENDPOINT_URL etc. come from the environment, as
they do for generate_load.py.
"""
import argparse
import csv
import hashlib
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg
from botocore.exceptions import ClientError

DB_INSTANCE = "formularynetwork-db"
DB_NAME = "formularynetwork"
USERNAME = "etluser"
PASSWORD = "etlpassword"

BRONZE_BUCKET = os.environ.get("BRONZE_BUCKET", "bronze") #this does not work- need to create bronze bucket somehow
SOURCE_SYSTEM = f"rds-postgres/{DB_INSTANCE}/{DB_NAME}"
TABLES = ["geographic", "plan", "cost", "formulary"]

csv.field_size_limit(sys.maxsize) #????

def log(message):
    print(f"[bronze] {message}", flush=True)


def sha256_of(path): #streaming the files???
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def count_csv_rows(path):
    """Rows in a CSV file, minus the header. Uses a real CSV parser so quoted
    newlines inside a value are not mistaken for row breaks."""
    with open(path, newline="", encoding="utf-8") as f:
        return max(sum(1 for _ in csv.reader(f)) - 1, 0)


def rds_endpoint():
    return boto3.client("rds").describe_db_instances(
        DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]["Endpoint"]


def ensure_bucket(s3):
    try:
        s3.head_bucket(Bucket=BRONZE_BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BRONZE_BUCKET)
        log(f"created s3://{BRONZE_BUCKET}")

# --------------------------------------------------------------------------- extract
def extract_all(tables, workdir):
    """Copies each table to <workdir>/<table>.csv inside a read-only, repeatable-read
    transaction, so every table (and its COUNT) comes from the same snapshot."""
    endpoint = boto3.client("rds").describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]["Endpoint"]
    extracts = {}
    with psycopg.connect(
        host=endpoint["Address"], port=endpoint["Port"], dbname=DB_NAME, user=USERNAME, password=PASSWORD
    ) as conn:
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        with conn.cursor() as cur:
            for table in tables:
                started = datetime.now(timezone.utc)
                cur.execute(f"SELECT count(*) FROM {table}")
                source_count = cur.fetchone()[0]

                path = Path(workdir) / f"{table}.csv"
                with open(path, "wb") as f, cur.copy(
                    f"COPY {table} TO STDOUT WITH (FORMAT csv, HEADER true)"
                ) as copy:
                    for data in copy:
                        f.write(data)
                # make this for each source system
                extracts[table] = {
                    "path": path,
                    "extract_started_at": started,
                    "extract_finished_at": datetime.now(timezone.utc),
                    "source_count": source_count,
                    "extracted_count": count_csv_rows(path),
                }
                log(f"{table}: extracted {extracts[table]['extracted_count']:,} rows "
                    f"(source says {source_count:,})")
    return extracts


# --------------------------------------------------------------------------- load
def clear_prefix(s3, prefix):
    """Delete every object under prefix. Returns how many were removed."""
    removed = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BRONZE_BUCKET, Prefix=prefix):
        keys = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if keys:
            s3.delete_objects(Bucket=BRONZE_BUCKET, Delete={"Objects": keys})
            removed += len(keys)
    return removed

def load_dataset(s3, table, info, load_date, workdir):
    """Replace the dataset's partition, verify it, then write the manifest. Returns the manifest."""
    prefix = f"raw/{table}/{load_date}/"
    data_key = f"{prefix}{table}.csv"
    manifest_key = f"{prefix}_manifest.json"
    local = info["path"]

    removed = clear_prefix(s3, prefix)  # rerun on the same day: start the partition clean
    if removed:
        log(f"{table}: rerun for {load_date}, replaced {removed} existing object(s)")
    s3.upload_file(str(local), BRONZE_BUCKET, data_key)

    # Read it back from S3 and compare with what we extracted.
    check = Path(workdir) / f"{table}.from_s3.csv"
    s3.download_file(BRONZE_BUCKET, data_key, str(check))
    loaded_count = count_csv_rows(check)
    local_sha, s3_sha = sha256_of(local), sha256_of(check)
    size = local.stat().st_size

    counts_match = info["source_count"] == info["extracted_count"] == loaded_count
    bytes_match = local_sha == s3_sha
    manifest = {
        "dataset": table,
        "source_system": SOURCE_SYSTEM,
        "source_object": f"public.{table}",
        "load_date": load_date,
        "extract_started_at": (info["extract_started_at"]).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "extract_finished_at": (info["extract_finished_at"]).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "loaded_at": (datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "format": "csv (header row, comma-delimited, UTF-8, no transformation)",
        "files": [{
            "name": f"{table}.csv",
            "s3_key": data_key,
            "bytes": size,
            "sha256": local_sha,
            "row_count": loaded_count,
        }],
        "row_counts": {
            "source": info["source_count"],
            "extracted": info["extracted_count"],
            "loaded": loaded_count,
        },
        "validation": {"counts_match": counts_match, "s3_copy_identical": bytes_match},
        "status": "SUCCESS" if counts_match and bytes_match else "FAILED",
    }

    if manifest["status"] == "SUCCESS":
        s3.put_object(Bucket=BRONZE_BUCKET, Key=manifest_key,
                      Body=json.dumps(manifest, indent=2).encode(), ContentType="application/json")
        log(f"{table}: OK -> s3://{BRONZE_BUCKET}/{prefix} "
            f"({loaded_count:,} rows, {size:,} bytes)")
    else:
        # No manifest is written, so the partition reads as incomplete.
        log(f"{table}: MISMATCH source={info['source_count']:,} extracted={info['extracted_count']:,} "
            f"loaded={loaded_count:,} bytes_identical={bytes_match}")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--date", default=utc_now().date().isoformat(),
                        help="load date partition, YYYY-MM-DD (default: today, UTC)")
    parser.add_argument("--tables", nargs="+", default=TABLES, choices=TABLES)
    args = parser.parse_args()
    datetime.strptime(args.date, "%Y-%m-%d")  # fail early on a malformed date

    s3 = boto3.client("s3")
    ensure_bucket(s3)

    with tempfile.TemporaryDirectory(prefix="bronze_") as workdir:
        extracts = extract_all(args.tables, workdir)
        manifests = [load_dataset(s3, t, extracts[t], args.date, workdir) for t in args.tables]

    failed = [m["dataset"] for m in manifests if m["status"] != "SUCCESS"]
    log(f"{len(manifests) - len(failed)}/{len(manifests)} datasets loaded for {args.date}")
    if failed:
        log(f"FAILED: {', '.join(failed)}")
        sys.exit(1)


if __name__ == "__main__":
    main()