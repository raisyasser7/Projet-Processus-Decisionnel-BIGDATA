# Prévision de la demande de taxis : plateforme décisionnelle Big Data

Plateforme de bout en bout qui prévoit, zone par zone, le nombre de courses de l'heure suivante, et le compare aux chauffeurs disponibles.
Architecture **Lambda** en médaillon (Bronze, Silver, Gold) sur **Delta Lake**, entièrement en Docker Compose.

```
Parquet TLC (janv.-mars) ──────────── batch ──> Bronze ─[Great Expectations]─> Silver ─> Gold (demand_batch) ─┐
                                                                                                              ├─> gold.demand ─> cube, MLlib,
PostgreSQL ─> Debezium ─> Kafka ─> Spark Streaming ─> Bronze ────────────────> Silver ─> Gold (demand_speed) ─┘   Superset, Grafana
(courses d'avril rejouées, chauffeurs)
```

La logique métier est écrite **une seule fois**, dans `src/transform.py`, et importée par les deux chemins.

## Prérequis

- Docker Desktop avec environ 8 Go de mémoire allouée, et 15 Go de disque
- Python 3 sur la machine hôte (bibliothèque standard uniquement)

## Démarrage

```bash
python scripts/init_env.py        # crée .env avec des secrets aléatoires
python scripts/download_data.py   # environ 260 Mo de données publiques
docker compose build airflow superset
docker compose up -d
```

**1. Temps réel** : rejouer 7 jours de courses (environ 6 minutes), à suivre dans Grafana.

```bash
docker compose run --rm replay --days 7 --rate 2500
```

Rejouer des jours déjà traités ne change aucun résultat : tout est reconnu comme doublon. Pour une démonstration en direct, prendre les jours suivants, dans l'ordre :

```bash
docker compose run --rm replay --start-day 8 --days 1 --rate 1500
```

**2. Chaîne batch et ML** (environ 7 minutes) :

```bash
docker compose exec airflow airflow dags unpause taxi_decision_pipeline
```

Activer le DAG lance aussitôt une exécution. Pour en relancer une : `airflow dags trigger taxi_decision_pipeline`.

**3. Dashboard métier** (après le DAG) :

```bash
docker compose exec superset python /app/bootstrap.py
```

Pour arrêter et reprendre plus tard sans rien perdre : `docker compose stop`, puis `docker compose up -d`.

Pour repartir de zéro, `docker compose down -v` supprime **toutes** les données du projet.

## Interfaces

| Outil | Adresse | Compte |
|---|---|---|
| Airflow | http://localhost:18080 | `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| Superset | http://localhost:18088/superset/dashboard/taxi/ | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Grafana | http://localhost:13000/d/taxi-rt | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| MLflow | http://localhost:15000 | aucun (accès local seulement) |

Les mots de passe sont dans `.env`, qui n'est jamais versionné.

## Autres commandes

```bash
# Tests unitaires
docker compose run --rm --no-deps --entrypoint /opt/venv/bin/python replay -m pytest -q -p no:cacheprovider /opt/project/tests

# Droit à l'effacement d'un chauffeur (source, Silver et Bronze)
docker compose run --rm --no-deps --entrypoint /opt/venv/bin/python replay /opt/project/src/gdpr_forget.py 124
```

Sous Git Bash, exécuter d'abord `export MSYS_NO_PATHCONV=1`. PowerShell n'en a pas besoin.

## Organisation

| Dossier | Contenu |
|---|---|
| `src/` | Étapes de la chaîne : `bronze`, `quality`, `silver`, `gold`, `train`, `score`, `reconcile`, `catalog`, `streaming`, `replay`, `gdpr_forget` |
| `dags/` | DAG Airflow |
| `docker/` | Images, initialisation PostgreSQL, connecteur Debezium, dashboards |
| `scripts/` | Secrets, téléchargement des données, génération du dashboard Grafana |
| `tests/` | Tests de la logique partagée |
| `docs/` | Rapport, présentation, fiches, catalogue de données, captures |

## Données

- **Courses et zones** : données réelles, [NYC Taxi & Limousine Commission](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
- **Chauffeurs** : **entièrement fictifs**, générés dans `docker/postgres/init.sh`. La TLC ne publie aucune donnée de chauffeur.
