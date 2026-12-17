"""Create the three buckets without deleting existing objects."""
from pathlib import Path
import sys
import time
from minio.error import S3Error
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.config import minio_client


def main():
    client = minio_client()
    for attempt in range(30):
        try:
            for bucket in ("bronze", "silver", "gold"):
                if not client.bucket_exists(bucket):
                    try:
                        client.make_bucket(bucket)
                    except S3Error as exc:
                        if exc.code != "BucketAlreadyOwnedByYou":
                            raise
                print(f"Bucket ready: {bucket}", flush=True)
            return
        except Exception:
            if attempt == 29:
                raise
            time.sleep(2)


if __name__ == "__main__":
    main()
