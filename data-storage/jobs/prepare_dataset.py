"""Decompress the Intel dataset without replacing an existing source file."""

import gzip
import shutil
from pathlib import Path


def main():
    data_directory = Path(__file__).resolve().parents[2] / "ingestion/mqtt/data"
    archive = data_directory / "data.txt.gz"
    source = data_directory / "data.txt"
    if source.exists():
        print(f"Dataset already prepared: {source}")
        return
    temporary = source.with_suffix(".txt.partial")
    with gzip.open(archive, "rb") as compressed, temporary.open("wb") as extracted:
        shutil.copyfileobj(compressed, extracted)
    temporary.rename(source)
    print(f"Dataset prepared: {source} ({source.stat().st_size:,} bytes)")


if __name__ == "__main__":
    main()
