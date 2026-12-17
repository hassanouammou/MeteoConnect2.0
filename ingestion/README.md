# Ingestion : passerelle MQTT vers Kafka

## Rôle
Transporter les mesures des stations météo (MQTT) vers Kafka, sans les modifier.

## Architecture
Simulateur (Intel Berkeley) -> Mosquitto (MQTT) -> bridge.py -> Kafka (topic `meteo`)

## Lancer
```
cd ingestion
docker compose up -d --build
```
Le rejeu complet (environ 2,3 millions de mesures) tourne tout seul.
Pour limiter le volume : `$env:REPLAY_MAX_ROWS="50000"` avant le lancement.

## Adresses du topic `meteo`
- Depuis un PC : `localhost:9094`
- Depuis Docker : `kafka:9092`
- 3 partitions, clé = `station_id`

## Choix techniques
- **Clé = station_id** : les mesures d'une même station restent dans la même partition, donc dans l'ordre.
- **3 partitions** : permet à plusieurs lecteurs (Spark...) de travailler en parallèle.
- **acks=all** : Kafka confirme chaque message écrit.
- **Session MQTT persistante** (client_id fixe, clean_session=False, QoS 1) : pas de perte de messages si la passerelle redémarre.
- **Validation minimale** : seuls les JSON valides avec un `station_id` passent. Les autres sont ignorés et comptés.

## Résultats
- Messages dans Kafka : **2 313 156** (somme des 3 partitions)
- Messages invalides : 0
- Données : Intel Berkeley Lab, 54 capteurs

## Limites
- La passerelle ne nettoie pas les valeurs : `null` (pressure, wind_speed absents du jeu Intel), pannes injectées, `ts` simulé. Le nettoyage se fait dans Spark (Silver).
- Un seul broker Kafka, sans réplication (replication-factor 1).

