"""Require a completely verified real-data replay before analytics start."""
import json
import os
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from common.config import minio_client


def main():
    run_id = os.getenv('METEO_DATASET_RUN_ID', 'intel-complete-v1')
    if not re.fullmatch(r'[a-zA-Z0-9_-]{1,80}', run_id):
        raise ValueError('Invalid dataset run ID')
    response = minio_client().get_object('bronze', f'replays/{run_id}/manifest.json')
    try:
        manifest = json.loads(response.read())
    finally:
        response.close()
        response.release_conn()
    if not (manifest.get('payloads_verified') and manifest.get('kafka_offsets_verified')):
        raise RuntimeError('Real-data transport has not been verified')
    if manifest.get('parsed_measurements', 0) < 1:
        raise RuntimeError('No verified measurements')
    print(json.dumps(manifest, indent=2))


if __name__ == '__main__':
    main()
