"""Shared MinIO configuration for Python utilities."""
import os
from pathlib import Path
from urllib.parse import urlsplit

from dotenv import load_dotenv
from minio import Minio
from urllib3 import PoolManager
from urllib3.util import Retry, Timeout

load_dotenv(Path(__file__).resolve().parents[1] / ".env")


def minio_client():
    endpoint = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
    url = urlsplit(endpoint if "://" in endpoint else f"http://{endpoint}")
    if url.scheme not in ("http", "https") or not url.netloc or url.path not in ("", "/"):
        raise ValueError("MINIO_ENDPOINT must be an HTTP(S) endpoint without a path")
    return Minio(
        url.netloc,
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=url.scheme == "https",
        http_client=PoolManager(timeout=Timeout(connect=5, read=30), retries=Retry(total=2)),
    )
