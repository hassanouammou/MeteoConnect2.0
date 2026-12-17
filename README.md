# AtmosIQ

AtmosIQ est une plateforme Big Data dédiée à la collecte et à l’analyse de
mesures météorologiques. Le projet réunit l’ingestion de données par MQTT et
Kafka, leur stockage avec MinIO et Apache Hudi, des traitements Spark pour la
qualité et les agrégations, ainsi que des composants d’orchestration et de
visualisation.

## Vue d’ensemble

Le parcours visé pour les données est le suivant :

1. Le rejeu publie sur MQTT des mesures historiques réelles issues du jeu Intel
   Berkeley (ou d'un jeu NOAA ISD-Lite configuré). Il n'invente aucune mesure.
2. Une passerelle relaie les messages vers le topic Kafka `meteo`.
3. Le module Storage archive les messages bruts dans MinIO (zone **Bronze**),
   puis utilise Spark et Hudi pour produire des données validées (**Silver**)
   et des agrégats (**Gold**).
4. Le module Data Processing analyse les données Bronze ou Silver : contrôles
   qualité, détection d’anomalies, statistiques et prévision de température.
   Son traitement streaming surveille également les messages Kafka.
5. Airflow, PostgreSQL et Grafana fournissent les composants d’orchestration et
   de visualisation.

Les données disponibles sont historiques : le projet valide un pipeline de
traitement, pas une connexion à des stations en direct. Le DAG quotidien
retraite le rejeu complet vérifié; il ne collecte pas de nouvelles observations.

## Modules

| Module | Rôle |
|---|---|
| [Ingestion MQTT](./ingestion/mqtt/) | Rejeu de mesures historiques réelles, publication via Mosquitto. |
| [Passerelle MQTT-Kafka](./ingestion/bridge.py) | Transmission des messages MQTT vers Kafka. |
| [Data Storage](./data-storage/) | Stockage Bronze dans MinIO, validation et agrégations avec Spark/Hudi. |
| [Data Processing](./data_processing/) | Contrôles qualité, anomalies, statistiques batch/streaming et prévision MLlib. |
| [Orchestration et dashboard](./orchestration/) | Composants Airflow, PostgreSQL et Grafana. |

## Technologies

- Python et PySpark
- MQTT / Mosquitto et Apache Kafka
- MinIO, stockage compatible S3
- Apache Spark et Apache Hudi
- Apache Airflow, PostgreSQL et Grafana
- Docker Compose pour les environnements de chaque module

## Démarrage

Prérequis : Docker Desktop avec le moteur Linux. Le fichier Intel Berkeley
complet est fourni dans `ingestion/mqtt/data/data.txt.gz`. Pour exécuter le
parcours réel de bout en bout, depuis la racine du dépôt :

```powershell
.\data-storage\storage.ps1 kafka -MaxRows 0 -RunId intel-complete-v1 -Rate 500
docker compose -f orchestration/docker-compose.yml up -d --build
```

Le rejeu complet peut prendre du temps. Il vérifie les messages dans Kafka et
Bronze, puis produit Silver et Gold. Le DAG Airflow `meteo_daily` consomme ce
même identifiant et exige le manifeste d'un rejeu complet; un échantillon ne
permet pas de lancer l'orchestration. Choisissez un `-RunId` inédit lors des
exécutions suivantes et définissez `METEO_DATASET_RUN_ID` avec la même valeur
avant de démarrer Airflow.

Après le démarrage d'Airflow, lancez le DAG dans l'interface ou exécutez
`docker exec atmosiq6.0-airflow airflow dags unpause meteo_daily`. La chaîne
orchestrée complète est actuellement raccordée à Intel Berkeley; le lecteur
NOAA ne fait pas encore partie du rejeu Kafka vérifié.

- Pour les sources prises en charge et le rejeu MQTT, consultez le
  [guide Ingestion](./ingestion/mqtt/README.md).
- Pour importer le dataset complet, lancer MinIO/Spark et consulter les résultats,
  consultez le [guide Data Storage](./data-storage/README.md).
- Pour les traitements Spark, les paramètres, les limites et les tests,
  consultez le [guide Data Processing](./GUIDE_PEDAGOGIQUE.md).
- Pour Airflow et Grafana, consultez le
  [guide Orchestration](./orchestration/README.md).

Les résultats Data Processing sont écrits séparément sous
`gold/data_processing` afin de ne pas remplacer les agrégats existants sous
`gold/meteo`. Vérifiez la disponibilité des connecteurs Spark, Hudi, Kafka et
S3A/MinIO correspondant à l’environnement avant d’exécuter ces traitements.

## Structure du dépôt

```text
ingestion/          Sources météo, MQTT et passerelle Kafka
data-storage/       Consommation Kafka, MinIO et jobs Spark/Hudi
data_processing/    Qualité, analyses, streaming et prévision
orchestration/      DAG Airflow, PostgreSQL et configuration Grafana
GUIDE_PEDAGOGIQUE.md
QUESTIONS_SOUTENANCE.md
```

Le petit jeu CSV fourni sert aux démonstrations et aux tests; il ne représente
pas un historique suffisant pour évaluer la qualité d’un modèle de prévision.

## Résultats

### Data Storage — dataset Intel Berkeley

Le module [`data-storage/`](./data-storage/README.md) archive les données dans
**MinIO**, les valide avec **Spark** et organise les tables avec **Apache Hudi**.
Il accepte les messages Kafka et permet aussi de traiter directement le dataset
Intel Berkeley complet, fourni dans `ingestion/mqtt/data/data.txt.gz`.

```text
Dataset décompressé → Bronze → Silver → Gold → Exports CSV et JSON
```

Résultats vérifiés du traitement complet du dataset :

| Couche | Résultat |
|---|---|
| Bronze | 2 313 156 mesures lisibles archivées en 232 lots, avec le fichier source complet. |
| Silver | 1 903 158 mesures validées enregistrées dans une table Hudi. |
| Gold | Statistiques pour 58 identifiants : température moyenne, humidité moyenne et nombre de mesures. |

Les contrôles Silver rejettent 409 998 mesures. Les lignes rejetées ou illisibles
restent conservées dans Bronze. Les 58 identifiants incluent 5 valeurs absentes
du référentiel des capteurs, signalées dans le rapport.

Consulter les [statistiques CSV](./data-storage/results/station_statistics.csv)
et le [rapport de traitement](./data-storage/results/processing_report.json).
Ce traitement batch lit le dataset directement. Les captures existantes
peuvent représenter un jeu de démonstration; ne chargez pas `seed_fake.sql`
pour le parcours réel.

**Bronze — fichier source, lots de mesures et manifeste d'import.**

![Dataset Intel Berkeley archivé dans Bronze](./data-storage/docs/screenshots/bronze-dataset.png)

**Silver — table Apache Hudi contenant les mesures validées.**

![Table Silver et métadonnées Hudi dans MinIO](./data-storage/docs/screenshots/silver-hudi.png)

**Gold — statistiques et rapport téléchargeables dans MinIO.**

![Exports CSV et JSON des résultats Gold](./data-storage/docs/screenshots/gold-reports.png)

Pour afficher les résultats exportés depuis la racine du dépôt :

```powershell
.\data-storage\storage.ps1 results
```

Pour un essai court du transport, un flux limité est aussi disponible :

```powershell
.\data-storage\storage.ps1 kafka -MaxRows 1000 -Rate 100
.\data-storage\storage.ps1 kafka-results
```

Il relie **dataset Intel → MQTT → Kafka → MinIO Bronze → Silver/Gold**.
La validation enregistrée sur 1 000 mesures réelles a produit **999 mesures Silver et 1 rejet**,
avec contrôle des contenus transportés et des offsets Kafka.
Le [rapport du rejeu](./data-storage/results/kafka/processing_report.json) et les
[instructions du flux](./data-storage/README.md#recevoir-un-flux-kafka) décrivent
le parcours de test rapide.

### Exécution complète réelle vérifiée

Le 17 décembre 2026, le dataset Intel Berkeley complet a été rejoué par
**MQTT → Kafka `meteo` → Bronze**, puis traité par le DAG Airflow `meteo_daily`.
Le manifeste confirme **2 313 156 mesures**, avec payloads et offsets Kafka
vérifiés; les sept tâches du run complet ont réussi.

| Résultat | Valeur |
|---|---:|
| Mesures réelles archivées en Bronze | 2 313 156 |
| Mesures validées en Silver Hudi | 1 903 158 |
| Mesures rejetées par les contrôles de validation | 409 998 |
| Mesures Gold | 1 903 158 sur 58 identifiants |
| Agrégats horaires chargés dans PostgreSQL | 26 892 |
| Capteurs avec coordonnées dans le référentiel | 54 |
| Prévisions futures par station écrites dans PostgreSQL | 56 |
| Période des observations du dataset | 28 février – 5 avril 2004 |

Bronze contient 61 identifiants distincts, mais le référentiel `mote_locs.txt`
ne confirme que 54 capteurs avec coordonnées. Les sept identifiants restants
(`55`, `56`, `57`, `58`, `33117`, `6485`, `65407`) sont conservés pour audit,
mais exclus de la carte et du statut des capteurs.

Le premier indicateur « défaillant » était trompeur : une ancienne règle
marquait toute station ayant seulement trois anomalies, ce qui signalait
59 identifiants sur 61, y compris des capteurs sans coordonnées. Le dashboard
utilise maintenant un seuil documenté d'au moins cinq mesures et 20 %
d'anomalies, et affiche **« à vérifier »** plutôt que « défaillant ».
Parmi les 54 capteurs référencés, l'exécution classe 22 `A_VERIFIER`,
31 `SOUS_SEUIL` et 1 `SANS_DONNEE` (station 5). `SOUS_SEUIL` ne veut pas
dire « sans anomalie » : les 31 ont des anomalies, mais restent sous la règle
arbitraire de 20 %. La station 5 n'a aucune mesure valide. Ces statuts sont
des indicateurs heuristiques sur le dataset Intel historique, pas des pannes
matérielles confirmées.

Les 56 prévisions comprennent 53 identifiants avec coordonnées et trois sans
référencement de position (`55`, `56`, `58`); ces trois prévisions ne sont pas
cartographiées. La prévision reste historique et n'est pas une prévision météo
actuelle.

Le [dashboard Grafana](http://localhost:3000/d/ag5enlkzgcu80b/atmosiq-meteo)
lit désormais les vues PostgreSQL réelles `stations`, `gold_mesures_horaires`,
`gold_previsions` et `gold_capteurs_statut`. Grafana répond sur
`http://localhost:3000`; utilisez les identifiants Grafana déjà configurés sur
votre instance.

La carte montre les capteurs Intel Berkeley référencés dans le laboratoire
de Berkeley (pas des stations météo marocaines ou des positions GPS actuelles).
Le graphique horaire exclut les identifiants sans position de référence.
L'indicateur de température est une moyenne pondérée par le nombre de mesures,
sur tout l'historique valide des capteurs référencés; il ne représente pas une
moyenne récente. L'ancien indicateur calculait seulement les dernières
24 heures du jeu entier, alors que la majorité des capteurs référencés
n'observent pas jusqu'à cette date; il n'était donc pas représentatif du
réseau cartographié. La prévision affiche uniquement l'estimation de la prochaine
mesure : il n'existe pas de température réelle future dans cette table pour
faire une comparaison « prévue vs réelle ».

### Orchestration Airflow
Le DAG `meteo_daily` (@daily) vérifie un rejeu complet puis exécute Bronze → Silver → Gold, les contrôles qualité, les prévisions MLlib et le chargement PostgreSQL. Il échoue explicitement si la prévision n'a pas été entraînée ou si une couche attendue manque.

![Airflow DAG meteo_daily](docs/screenshots/airflow_dag_graph.png)

### Dashboard Grafana
Le dashboard est alimenté par les tables PostgreSQL chargées depuis les sorties
Spark; les prévisions affichées sont les valeurs futures calculées par MLlib.

Les captures de dashboard conservées dans `docs/screenshots/` proviennent
d'une ancienne démonstration et ne représentent pas cette exécution réelle.
Consultez le dashboard en direct via le lien ci-dessus.

### Métriques du modèle de prévision (MLlib)

Mesures du run Intel complet, sur une séparation chronologique des observations
validées :

| Métrique | MLlib | Baseline « dernière valeur » |
|----------|------:|-----------------------------:|
| MAE      | 0,0593 °C | 0,0581 °C |
| RMSE     | 0,5387 °C | 0,5386 °C |
| R²       | 0,9934 | — |

Sur ce test, le modèle n'améliore pas la baseline (légèrement moins bonne MAE
et RMSE). Ces scores concernent les observations Intel historiques et ne
démontrent pas une prévision météo locale actuelle.
