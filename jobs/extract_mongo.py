import gzip
import json
import os
from datetime import datetime, timezone
from itertools import islice

import boto3
from pymongo import MongoClient

BUCKET = "warehouse"
DATASET = "drug_labels"
DOCS_PER_FILE = 5_000


def main():
    collection = MongoClient(os.environ["MONGO_URI"])["pharma"][DATASET]
    s3 = boto3.client("s3")
    extract_time = datetime.now(timezone.utc)
    prefix = f"raw/{DATASET}/{extract_time:%Y-%m-%d}/"

    source_count = collection.count_documents({})
    if source_count == 0:
        raise SystemExit("MongoDB collection is empty; run mongo-loader first")

    # Same-day rerun: clear today's folder so nothing is duplicated.
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            s3.delete_object(Bucket=BUCKET, Key=obj["Key"])

    files, extracted = [], 0
    cursor = collection.find({}, {"_id": 0})
    while docs := list(islice(cursor, DOCS_PER_FILE)):
        name = f"part-{len(files):05d}.jsonl.gz"
        body = "\n".join(json.dumps(d, ensure_ascii=False) for d in docs) + "\n"
        s3.put_object(Bucket=BUCKET, Key=prefix + name, Body=gzip.compress(body.encode("utf-8")))
        files.append({"file": name, "row_count": len(docs)})
        extracted += len(docs)

    if extracted != source_count:
        raise SystemExit(f"Count mismatch: MongoDB {source_count}, extracted {extracted}")

    manifest = {
        "dataset": DATASET,
        "source_system": "MongoDB (pharma.drug_labels)",
        "extract_time": extract_time.isoformat(),
        "files": files,
        "source_count": source_count,
        "extracted_count": extracted,
    }
    s3.put_object(Bucket=BUCKET, Key=prefix + "_manifest.json", Body=json.dumps(manifest, indent=2).encode())
    print(f"{DATASET}: {extracted} documents -> s3://{BUCKET}/{prefix}")


if __name__ == "__main__":
    main()