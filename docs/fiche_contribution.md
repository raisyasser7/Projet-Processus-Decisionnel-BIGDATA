# Fiche de contribution individuelle

Projet encadré par Soukaina Gouraguine. Binôme : les trois rôles du cahier des charges sont répartis entre deux membres.

| Membre | Rôle | Contribution | Fichiers |
|---|---|---|---|
| Yasser Rais | Ingestion, lakehouse et qualité ; gouvernance | Capture CDC avec Debezium et Kafka, couches Bronze et Silver, chemin temps réel, contrôles Great Expectations, sécurité, catalogue et RGPD | `docker/connect`, `docker/postgres`, `src/bronze.py`, `src/quality.py`, `src/silver.py`, `src/streaming.py`, `src/replay.py`, `src/catalog.py`, `src/gdpr_forget.py` |
| Mohamed Amine Farih | Analytique et ML ; orchestration et visualisation | Cube Spark SQL, réconciliation, variables et modèles MLlib, suivi MLflow, DAG Airflow, dashboards Superset et Grafana | `src/gold.py`, `src/reconcile.py`, `src/features.py`, `src/train.py`, `src/score.py`, `dags/`, `docker/superset`, `docker/grafana` |
| Les deux | Travail commun | Choix du sujet et de l'architecture, logique partagée, tests, rapport et présentation | `src/transform.py`, `src/common.py`, `tests/`, `docs/` |
