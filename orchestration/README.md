# Orchestration & Dashboard (Airflow + Grafana)

| Service    | URL                    | Identifiants   |
|------------|------------------------|----------------|
| Airflow    | http://localhost:8081  | admin / admin  |
| Grafana    | http://localhost:3000  | admin / admin  |
| PostgreSQL | localhost:5432         | atmos / atmos (base `meteo`) |

## Lancer
    cd orchestration
    docker compose up -d

Premier demarrage : attendre 1 a 2 minutes qu'Airflow soit pret.

## Parcours réel
Depuis la racine du dépôt, effectuer d'abord le rejeu complet et vérifié :

    .\data-storage\storage.ps1 kafka -MaxRows 0 -RunId intel-complete-v1 -Rate 500

Puis démarrer Airflow et Grafana avec `docker compose up -d` depuis ce dossier.
Activer le DAG avec `docker exec atmosiq6.0-airflow airflow dags unpause meteo_daily`.
Il attend un manifeste de rejeu
complet; il n'utilise pas les exemples du fichier `sql/seed_fake.sql`.

## Contenu
- `dags/meteo_daily.py` : DAG quotidien pour la chaîne réelle vérifiée
- `sql/init.sql` : schéma PostgreSQL initial
- `sql/seed_fake.sql` : données fictives de développement uniquement; ne pas lancer pour les résultats réels
- `grafana/provisioning/` : source de donnees Grafana (Postgres)

## Arreter
    docker compose down        # garde les donnees
    docker compose down -v     # supprime aussi les volumes