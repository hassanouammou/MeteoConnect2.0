# AtmosIQ — Stockage des données

Cette partie reçoit et conserve les mesures dans **MinIO**, valide les données
avec **Spark**, puis écrit les tables **Silver** et **Gold** avec **Apache Hudi**.

Le dataset Intel Berkeley complet a été traité : **2 313 156 mesures dans Bronze**,
**1 903 158 mesures dans Silver** et **58 identifiants distincts dans Gold**.

## Voir les résultats

- [station_statistics.csv](results/station_statistics.csv) : une ligne par identifiant, avec les moyennes et le nombre de mesures.
- [processing_report.json](results/processing_report.json) : origine du dataset, empreinte du fichier, compteurs et vérifications.
- [Console MinIO](http://localhost:9001) : fichiers et tables enregistrés, avec les identifiants de `data-storage/.env`.

Pour afficher les derniers résultats exportés dans le terminal :

```powershell
.\data-storage\storage.ps1 results
```

Ces exports proviennent des tables Hudi relues après leur écriture.
Les anciennes données de démonstration ont été supprimées de MinIO.

## Organisation

```text
data-storage/
├── README.md                  Guide de la partie stockage
├── storage.ps1                Commandes simples pour Windows
├── docker-compose.yml         Services MinIO et Spark
├── docker-compose.kafka.yml   Flux MQTT, Kafka, passerelle et rejeu du dataset
├── requirements.txt           Dépendances Python
├── .env.example               Exemple de configuration
├── docs/screenshots/          Captures de la console MinIO
├── common/
│   ├── config.py              Connexion MinIO et chargement du .env
│   └── spark.py               Configuration Spark, validation Silver, options Hudi
├── jobs/
│   ├── create_buckets.py      Créer les buckets Bronze, Silver et Gold
│   ├── prepare_dataset.py     Décompresser le dataset
│   ├── import_dataset.py      Archiver le dataset complet dans Bronze
│   ├── replay_dataset.py      Envoyer le dataset via MQTT et vérifier Kafka/Bronze
│   ├── process_dataset.py     Produire Silver, Gold et les exports
│   ├── kafka_to_bronze.py     Archiver les messages Kafka
│   ├── bronze_to_silver.py    Valider les messages Bronze
│   └── silver_to_gold.py      Calculer les statistiques par station
├── docker/
│   ├── Dockerfile.consumer    Image Python pour MinIO et Kafka
│   └── Dockerfile.spark       Image Spark et connecteurs Hudi/S3A
├── results/
│   ├── kafka/                 Rapport et statistiques du dernier rejeu Kafka
│   ├── station_statistics.csv Résultats du dataset réel
│   └── processing_report.json Rapport de la dernière exécution
└── tests/
    ├── test_kafka_to_bronze.py Tests des écritures et des offsets Kafka
    ├── test_dataset_import.py  Tests du réimport et de la séparation des lots
    ├── test_mqtt_bridge.py    Confirmation MQTT après livraison Kafka
    ├── test_replay_dataset.py Vérification des contenus transportés
    ├── check_pipeline.py      Vérification MinIO → Silver → Gold
    └── check_kafka.py         Vérification avec un broker réservé aux tests
```

Les noms Python sont en anglais, en `snake_case`. Les scripts décrivent une action
(`prepare_dataset`) ou le passage entre deux couches (`bronze_to_silver`).
Le DAG Airflow appelle directement les traitements dans `jobs/`.

## Lancer le dataset complet

Toutes les commandes ci-dessous se lancent depuis la racine du dépôt.
Prérequis : Docker Desktop avec le moteur Linux et Python pour la décompression.
La première construction des images nécessite Internet.

Si `data-storage/.env` n'existe pas, copier le modèle puis choisir les identifiants MinIO :

```powershell
Copy-Item data-storage/.env.example data-storage/.env
```

Conserver le `.env` existant lorsqu'il est déjà configuré. Il n'est pas versionné.

```powershell
.\data-storage\storage.ps1 start
.\data-storage\storage.ps1 prepare
.\data-storage\storage.ps1 import
.\data-storage\storage.ps1 process
.\data-storage\storage.ps1 results
```

| Commande | Résultat |
|---|---|
| `start` | Démarre MinIO, crée les buckets manquants et démarre Spark. |
| `prepare` | Décompresse `ingestion/mqtt/data/data.txt.gz` ; conserve le fichier s'il existe déjà. |
| `import` | Archive le fichier source complet et les mesures lisibles dans Bronze. |
| `process` | Valide les mesures, écrit Silver et Gold, vérifie les totaux et copie les exports dans `results/`. |
| `results` | Affiche les statistiques de la dernière exécution exportée. |
| `kafka` | Rejoue 1 000 mesures réelles via MQTT/Kafka, vérifie Bronze et produit Silver/Gold. |
| `kafka-results` | Affiche le dernier rapport et les statistiques du rejeu Kafka. |
| `test` | Exécute les 17 tests du stockage, du réimport et de la passerelle MQTT/Kafka. |
| `build` | Reconstruit les images après une modification du code ou des dépendances. |
| `stop` | Arrête les services en conservant leurs données. |

La commande `kafka` utilise un échantillon de 1 000 lignes par défaut, adapté
à une vérification courte. Pour créer le rejeu complet requis par le DAG
Airflow, utiliser un identifiant inédit (le DAG lit le même identifiant) :

```powershell
.\data-storage\storage.ps1 kafka -MaxRows 0 -RunId intel-complete-v1 -Rate 500
```

Le manifeste confirme le transport des mesures réelles par MQTT, Kafka et
Bronze. Un rejeu limité ne satisfait volontairement pas la validation du DAG.

Après une modification des fichiers Docker ou du code du consommateur :

```powershell
.\data-storage\storage.ps1 build
.\data-storage\storage.ps1 start
```

Le script PowerShell appelle les traitements dans `jobs/`. Les commandes directes
restent possibles, par exemple :

```powershell
docker exec atmosiq6.0-spark /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 3g /opt/atmosiq/data-storage/jobs/process_dataset.py
```

## Comprendre les trois couches

Le dataset suit ce parcours batch :

```text
data.txt.gz → data.txt → Bronze → Silver → Gold → CSV et rapport JSON
```

| Couche | Rôle | Emplacement dans MinIO |
|---|---|---|
| Bronze | Fichier original complet | `bronze/datasets/intel-berkeley/source/data.txt` |
| Bronze | Mesures préparées, par lots de 10 000 | `bronze/datasets/intel-berkeley/measurements/` |
| Bronze | Empreinte SHA-256 et compteurs de l'import | `bronze/datasets/intel-berkeley/manifest.json` |
| Silver | Mesures validées, au format Hudi | `silver/datasets/intel-berkeley/meteo/` |
| Gold | Moyennes et nombre de mesures par identifiant, au format Hudi | `gold/datasets/intel-berkeley/meteo/` |
| Gold | Exports téléchargeables | `gold/datasets/intel-berkeley/reports/` |

Silver accepte `ts` et `timestamp`. Il exige un identifiant non vide, une date valide,
une température entre −40 et 60 °C et une humidité entre 0 et 100 %. Les métadonnées
optionnelles sont conservées. Les mesures rejetées restent disponibles dans Bronze.

Hudi utilise la station et le texte de l'horodatage pour identifier une mesure.
Dans le traitement du dataset, les doublons sont départagés de façon déterministe
selon l'ordre lexical de la ligne JSON normalisée. Le rapport compte les doublons.
Gold est calculé à partir du snapshot Silver, puis relu pour vérifier que la somme
de ses compteurs correspond au nombre de mesures Silver.

## Résultats du dataset réel

| Étape | Nombre |
|---|---:|
| Lignes du fichier source | 2 313 682 |
| Mesures lisibles chargées dans Bronze | 2 313 156 |
| Lignes non interprétables, conservées dans le fichier original | 526 |
| Mesures rejetées par les contrôles Silver | 409 998 |
| Mesures enregistrées dans Silver | 1 903 158 |
| Identifiants distincts dans Gold | 58 |

Exemple : l'identifiant `1` regroupe **36 911 mesures**, avec une température
moyenne de **22,48 °C** et une humidité moyenne de **38,57 %**.

Les 58 identifiants ne sont pas tous des capteurs confirmés. Le référentiel
`mote_locs.txt` contient 54 identifiants. Les valeurs `55`, `56`, `57`, `58`
et `33117` sont aussi présentes dans les mesures validées : elles représentent
9 862 mesures et sont signalées dans le rapport. L'identifiant `5` n'a aucune
mesure conforme aux contrôles actuels.

## Captures du stockage réel

Captures prises dans la console MinIO le 16 décembre 2026, après le traitement
du dataset Intel Berkeley complet.

**Bronze — dataset archivé.** Le dossier `source/` conserve le fichier original,
`measurements/` contient les 232 lots de mesures et `manifest.json` décrit l'import.

![Dataset Intel Berkeley dans Bronze : source, mesures et manifeste](docs/screenshots/bronze-dataset.png)

**Silver — table Hudi.** Les fichiers de données et le dossier de métadonnées
`.hoodie/` constituent la table des **1 903 158 mesures validées**.

![Table Silver dans MinIO avec les données et les métadonnées Apache Hudi](docs/screenshots/silver-hudi.png)

**Gold — résultats exportés.** Télécharger `station_statistics.csv` pour consulter
les statistiques des **58 identifiants**, ou `processing_report.json` pour vérifier
les compteurs du traitement. Ces fichiers sont aussi disponibles dans [`results/`](results/).

![Exports Gold dans MinIO : statistiques CSV et rapport JSON](docs/screenshots/gold-reports.png)

Le compteur « Objects » de MinIO compte les fichiers, y compris les métadonnées
et l'historique Hudi ; le nombre de mesures figure dans le rapport de traitement.

## Recevoir un flux Kafka

Le flux intégré utilise le vrai dataset Intel comme source :

```text
Dataset Intel → Rejeu Python → MQTT → Passerelle → Kafka (meteo)
                                                    ↓
                                            Consommateur stockage
                                                    ↓
                                           Bronze → Silver → Gold
```

Depuis la racine, avec Docker Desktop démarré :

```powershell
.\data-storage\storage.ps1 kafka
.\data-storage\storage.ps1 kafka-results
```

La commande décompresse le dataset si nécessaire, construit les petites images
Python, démarre MQTT, Kafka et les services de stockage sur `atmosiq-net`, puis
attend que la passerelle soit abonnée avant d'envoyer les mesures.
Elle attend ensuite leur arrivée dans Bronze avant de lancer Spark.
Les conteneurs du flux sont nommés `atmosiq6.0-kafka`, `atmosiq6.0-mqtt` et `atmosiq6.0-bridge`.
Les ports hôte 1883 et 9094 doivent être disponibles ; ne pas démarrer simultanément
les autres Compose d'ingestion sur ces mêmes ports.

Par défaut, le rejeu envoie les **1 000 premières mesures interprétables du vrai
dataset**, dans l'ordre du fichier, à 100 messages/s. Il ne génère pas de données
fictives. Ce début du fichier concerne l'identifiant `1` : le résultat peut donc
contenir une seule station avec de nombreuses mesures.

```powershell
# Choisir le volume et la cadence
.\data-storage\storage.ps1 kafka -MaxRows 10000 -Rate 200

# Parcourir tout le dataset (exécution longue, non effectuée pour la validation)
.\data-storage\storage.ps1 kafka -MaxRows 0 -Rate 200
```

Chaque exécution crée un identifiant unique et stocke ses données sous
`bronze/replays/<identifiant>/meteo/`, puis dans les chemins correspondants des
buckets Silver et Gold. Les résultats locaux sont dans [`results/kafka/`](results/kafka/).
Les résultats de l'import direct complet restent dans leurs propres chemins.

Validation du 17 décembre 2026 : **1 000 mesures reçues dans Bronze, 999 mesures
Silver, 1 rejet et 1 identifiant Gold**. Le [rapport Kafka](results/kafka/processing_report.json)
contient les chemins, les offsets et les preuves de vérification du transport.
Ces compteurs concernent ce rejeu limité ; les 2 313 156 mesures de l'import direct
n'ont pas encore toutes été rejouées dans Kafka.

La vérification compare le nombre de messages et la somme modulo 2²⁵⁶ des empreintes
SHA-256 des contenus envoyés et archivés. Un contenu manquant, modifié ou dupliqué
fait échouer la vérification. Les noms d'objets conservent les partitions et offsets
Kafka ; la commande vérifie aussi les offsets confirmés du groupe de stockage.

La passerelle confirme les messages MQTT après livraison Kafka. Le consommateur
confirme les offsets Kafka après écriture MinIO. Le broker Kafka utilise un volume
persistant. MQTT reste configuré pour le développement, sans persistance disque ;
le flux ne constitue pas une garantie de livraison unique de bout en bout.

Pour observer les services :

```powershell
docker compose -f data-storage/docker-compose.yml -f data-storage/docker-compose.kafka.yml --profile ingestion logs -f bridge consumer
```

Le rejeu utilise `kafka:9092`, le topic `meteo` et le groupe `atmosiq-storage-v1`.
La réception et l'archivage sont continus ; Silver et Gold sont calculés en batch
après le rejeu. Cette commande n'intègre pas encore Airflow, PostgreSQL ou Grafana.

Pour un broker externe déjà disponible sur `atmosiq-net`, le consommateur seul reste
configurable avec `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC` et `KAFKA_GROUP_ID` dans `.env`.

Le message original est écrit avant son commit Kafka. Une erreur arrête le
consommateur avant les messages suivants. Le nom topic/partition/offset permet
une reprise dans le même historique Kafka sans créer un second objet.
Les messages invalides sont archivés sous `bronze/rejected/invalid/`.

Les messages sans `replay_id` restent sous `bronze/meteo/<station>/`.
Pour traiter cette entrée, les jobs `bronze_to_silver.py` et `silver_to_gold.py`
utilisent par défaut les chemins `meteo/`. Les variables `BRONZE_PATH`,
`SILVER_PATH` et `GOLD_HUDI_PATH` permettent de les configurer. Le traitement complet
du dataset possède ses propres chemins, présentés plus haut.

## Vérifications et environnement

```powershell
.\data-storage\storage.ps1 test
docker exec atmosiq6.0-spark /opt/spark/bin/spark-submit --master "local[2]" /opt/atmosiq/data-storage/tests/check_pipeline.py
```

Le test d'intégration utilise des données temporaires isolées, vérifie les rejets,
les moyennes et le rejeu Hudi, puis supprime uniquement ses propres objets.
`tests/check_kafka.py` attend un broker réservé aux tests, configuré avec
`KAFKA_SMOKE_BOOTSTRAP`.

L'environnement utilise Python 3.11, Java 17, Spark 3.5.3, Hudi 1.0.2,
Hadoop AWS 3.3.4 et AWS SDK 1.12.262. Les Dockerfiles fixent les versions Spark
et les connecteurs. Un miroir Maven peut être fourni avec l'argument de build
`MAVEN_REPOSITORY`. Le volume `atmosiq-storage_minio_data` conserve les données.

Les traitements relisent leur source complète. Les upserts ne suppriment pas les
anciennes lignes si le périmètre source ou les règles de validation changent.
Le contrôle des identifiants de station reste limité à leur présence ; leur
conformité au référentiel est signalée dans le rapport.
