# AtmosIQ — notes des intervenants

Présentation de 15 diapositives · durée indicative : 15 à 20 minutes.

Remplacer Membre 1 à Membre 5 par les noms de votre équipe.

## 1. AtmosIQ

Présenter les cinq membres en remplaçant les libellés par vos noms. Annoncer le fil conducteur : suivre une mesure depuis sa production jusqu’à sa restitution. Durée totale visée : 15 à 20 minutes.

## 2. Pourquoi centraliser les mesures ?

Expliquer le problème avant de citer les technologies. Un grand volume de mesures ne suffit pas : la date, l’identifiant et les valeurs doivent être interprétables. Les alertes de qualité aident à examiner les capteurs suspects.

## 3. Une architecture, cinq contributions

Répartir la parole entre les cinq membres. Les flèches représentent l’architecture cible. Le stockage batch Intel a été vérifié séparément ; toute cette chaîne n’a pas été validée sur le dataset complet. Les branches utilisées n’ont pas de préfixe feature/.

## 4. Les données : Intel Berkeley

Intel Berkeley est un jeu de capteurs de laboratoire et non un réseau extérieur de prévision météorologique. Distinguer les 2 313 682 lignes source des 2 313 156 mesures interprétables. Le lecteur accepte aussi NOAA, mais aucun traitement NOAA complet n’est revendiqué ici.

## 5. Membre 1 · Simuler et rejouer les stations

Membre 1 : montrer qu’un même contrat JSON relie les sources. ts conserve la date de mesure et ingest_ts indique le moment de publication. MQTT utilise le topic meteo/stations/<station_id> avec QoS 1. Le mode synthétique peut injecter des anomalies ; ce mode est distinct des données réelles Intel.

## 6. Membre 2 · Transporter les messages

Membre 2 : la passerelle se contente de contrôler le JSON et l’identifiant, puis transmet les octets au producteur Kafka. La clé est la station. Le consommateur de stockage archive avant son commit Kafka ; un rejeu du même topic/partition/offset utilise la même clé d’objet.

## 7. Membre 3 · Bronze, Silver et Gold

Membre 3 : MinIO stocke les objets, Spark calcule et Hudi gère les tables et les upserts. Les bornes −40 à 60 °C et 0 à 100 % sont les règles actuelles du projet. Le batch Intel importe le fichier directement dans Bronze ; le flux Kafka constitue une autre entrée.

## 8. Le dataset complet, réellement traité

Présenter les compteurs du rapport réel : 2 313 156 = 1 903 158 + 409 998. Il y a 526 lignes non interprétables, conservées dans la source. Les 58 identifiants Gold ne correspondent pas à 58 capteurs confirmés : cinq sont absents du référentiel de 54 identifiants. Les doublons station/horodatage sont nuls dans cette exécution. Le compteur Objects de MinIO désigne des fichiers, pas des lignes.

## 9. Membre 4 · Contrôler la qualité

Membre 4 : séparer qualité et anomalie temporelle. Le code signale les types invalides, données absentes, valeurs hors limites, doublons, sauts et séries figées. Une anomalie signale une suspicion et ne constitue pas à elle seule un diagnostic matériel.

## 10. Membre 4 · Prévoir la température

Membre 4 : le modèle prédit la prochaine température observée par station, pas une échéance météorologique fixe. Il utilise une régression linéaire et un découpage chronologique. La baseline reprend la température courante. Le code exige au moins dix exemples exploitables par défaut et contrôle les tailles train/test. Les anciens chiffres de démonstration sur quatre mesures ne sont pas une évaluation robuste du code actuel.

## 11. Membre 5 · Orchestrer avec Airflow

Membre 5 : le DAG actuel contient sept tâches Bash, une planification quotidienne et une relance automatique. Il cible bronze/meteo/ alors que le batch complet utilise datasets/intel-berkeley/. La tâche de prévision peut ignorer une erreur ; un DAG vert ne garantit donc pas qu’un modèle a été entraîné. La capture est un résultat de démonstration du dépôt.

## 12. Membre 5 · Rendre les résultats lisibles

Membre 5 : expliquer le rôle de PostgreSQL entre Spark et Grafana. La capture du dépôt contient trois stations et quatre mesures de démonstration. Ne pas la présenter comme une visualisation du traitement des 2,3 millions de mesures. La carte et les prévisions restent tributaires des coordonnées et des sorties réellement disponibles.

## 13. Démonstration : trois preuves concrètes

Démonstration courte : ouvrir MinIO, puis les exports CSV/JSON, puis lancer .\data-storage\storage.ps1 results. Montrer la somme des comptes Gold égale au total Silver. Huit tests unitaires du stockage passent ; des vérifications séparées MinIO/Spark/Hudi et Kafka ont aussi été effectuées. Il ne s’agit pas d’un test de bout en bout de toute l’équipe sur le dataset complet.

## 14. Limites et prochaines étapes

Présenter ces travaux comme la prochaine étape technique : aligner les chemins Airflow, charger les résultats Intel dans PostgreSQL, puis vérifier la restitution Grafana. Examiner les rejets avant de modifier les seuils. Évaluer la prévision sur un jeu temporel assez grand. Automatiser et observer le pipeline complet.

## 15. AtmosIQ · Centraliser, fiabiliser, exploiter

Conclure avec les trois objectifs : centraliser, fiabiliser, exploiter. Souligner le partage des responsabilités et le résultat de stockage vérifié. Inviter le jury à poser des questions et préparer une démonstration du CSV, du rapport et de MinIO.

## Sources

- Code : https://github.com/hassanouammou/AtmosIQ
- Rapport : ../../data-storage/results/processing_report.json
- Intel Berkeley : https://db.csail.mit.edu/labdata/labdata.html
- NOAA ISD : https://www.ncei.noaa.gov/products/land-based-station/integrated-surface-database
