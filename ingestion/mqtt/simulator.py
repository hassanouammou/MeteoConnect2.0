"""Rejeu de mesures météo historiques réelles vers MQTT.

Chaque station publie un message JSON sur  <TOPIC_PREFIX>/<station_id>
Contrat de données (à partager avec toute l'équipe) :
  station_id, station_name, latitude, longitude, ts (ISO 8601 UTC),
  temperature (°C), humidity (%), pressure (hPa), wind_speed (km/h), battery_v (V)
Les anomalies observées dans les sources ne sont pas modifiées à l'ingestion.
"""
import json
import os
import signal
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt

from replay import intel_records, noaa_records

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "meteo/stations")

# Sources historiques réelles uniquement : Intel Berkeley ou NOAA ISD-Lite.
MODE = os.getenv("MODE", "intel").lower()
DATA_FILE = os.getenv("DATA_FILE", "")          # noaa : plusieurs fichiers séparés par des virgules
LOCS_FILE = os.getenv("LOCS_FILE", "")          # intel : mote_locs.txt (optionnel)
ISD_HISTORY = os.getenv("ISD_HISTORY", "")      # noaa : isd-history.csv (optionnel, pour lat/lon)
RATE = float(os.getenv("REPLAY_RATE", "20"))    # messages par seconde
LOOP = os.getenv("REPLAY_LOOP", "false").lower() == "true"
MAX_ROWS = int(os.getenv("REPLAY_MAX_ROWS", "0"))  # 0 = tout le fichier


def connect():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"meteo-replay-{os.getpid()}")
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            break
        except OSError as exc:
            print(f"Broker {MQTT_HOST}:{MQTT_PORT} indisponible ({exc}), nouvel essai dans 3 s...")
            time.sleep(3)
    client.loop_start()
    return client


STOP = False


def _stop(*_):
    global STOP
    STOP = True


def run_replay(client):
    files = [f for f in DATA_FILE.split(",") if f]
    missing = [f for f in files if not os.path.exists(f)]
    if not files or missing:
        raise FileNotFoundError(
            f"Fichier(s) de données météo réelles introuvable(s): "
            f"{missing or '(DATA_FILE vide)'}. Aucun jeu synthétique ne sera généré."
        )

    def make():
        if MODE == "intel":
            return intel_records(files[0], LOCS_FILE)
        return noaa_records(files, ISD_HISTORY)

    print(f"Mode {MODE} - rejeu de {files} à {RATE:g} messages/s - topic {TOPIC_PREFIX}/<station_id>")
    delay = 1.0 / RATE
    while not STOP:
        n = 0
        pending = []
        for n, msg in enumerate(make(), 1):
            if STOP or (MAX_ROWS and n > MAX_ROWS):
                break
            msg["ingest_ts"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
            receipt = client.publish(
                f"{TOPIC_PREFIX}/{msg['station_id']}",
                json.dumps(msg),
                qos=1,
            )
            if receipt.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(f"MQTT a refusé la mesure {n} (code {receipt.rc}).")
            pending.append(receipt)
            if n % 500 == 0 or n <= 3:
                print(f"[{n}] station {msg['station_id']} ts={msg['ts']} T={msg['temperature']} H={msg['humidity']}")
            if len(pending) >= 1000:
                for published in pending:
                    published.wait_for_publish(timeout=30)
                    if not published.is_published():
                        raise TimeoutError("Une publication MQTT n'a pas été confirmée.")
                pending.clear()
            time.sleep(delay)
        for published in pending:
            published.wait_for_publish(timeout=30)
            if not published.is_published():
                raise TimeoutError("Une publication MQTT n'a pas été confirmée.")
        if n == 0:
            raise RuntimeError(f"Aucune mesure réelle lisible dans {files}.")
        print(f"Fin du fichier ({n} messages).")
        if not LOOP:
            break


def validate_config():
    if MODE not in ("intel", "noaa"):
        raise ValueError("MODE doit être 'intel' ou 'noaa'; les données synthétiques sont désactivées.")
    if RATE <= 0:
        raise ValueError("REPLAY_RATE doit être supérieur à zéro.")
    if MAX_ROWS < 0:
        raise ValueError("REPLAY_MAX_ROWS ne peut pas être négatif.")
    files = [f for f in DATA_FILE.split(",") if f]
    missing = [f for f in files if not os.path.isfile(f)]
    if not files or missing:
        raise FileNotFoundError(
            f"Fichier(s) de données météo réelles introuvable(s): "
            f"{missing or '(DATA_FILE vide)'}. Aucun jeu synthétique ne sera généré."
        )


def main():
    validate_config()
    client = connect()
    print(f"Connecté à {MQTT_HOST}:{MQTT_PORT}")
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    try:
        run_replay(client)
    finally:
        client.loop_stop()
        client.disconnect()
    print("Simulateur arrêté.")


if __name__ == "__main__":
    main()
