import json
import os
import sys
import time
from itertools import islice
from pathlib import Path

import paho.mqtt.client as mqtt

sys.path.insert(0, str(Path(__file__).parent / "mqtt"))
from replay import intel_records

DATA_FILE = Path(__file__).parent / "mqtt" / "data" / "data.txt"
LOCS_FILE = Path(__file__).parent / "mqtt" / "data" / "mote_locs.txt"


def main():
    if not DATA_FILE.is_file():
        raise FileNotFoundError(
            f"Dataset Intel Berkeley absent: {DATA_FILE}. "
            "Préparez le fichier réel avant le test."
        )

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(
        os.getenv("MQTT_HOST", "localhost"),
        int(os.getenv("MQTT_PORT", "1883")),
    )
    client.loop_start()
    try:
        for mesure in islice(intel_records(str(DATA_FILE), str(LOCS_FILE)), 20):
            receipt = client.publish(
                f"meteo/stations/{mesure['station_id']}",
                json.dumps(mesure),
                qos=1,
            )
            receipt.wait_for_publish(timeout=30)
            if not receipt.is_published():
                raise TimeoutError("La publication MQTT n'a pas été confirmée.")
            print("publie une mesure Intel Berkeley :", mesure)
            time.sleep(0.1)
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
