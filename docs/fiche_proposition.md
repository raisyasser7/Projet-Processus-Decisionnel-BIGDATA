# Fiche de proposition

Yasser Rais, Mohamed Amine Farih. Encadrement : Soukaina Gouraguine.

**1. Titre et problème métier.** Prévision de la demande de taxis par zone et par heure, et tension offre/demande. Un exploitant de flotte doit savoir, une heure à l'avance, où envoyer ses chauffeurs disponibles.

**2. Sources de données.**

| Source | Nature | Volume | Accès |
|---|---|---|---|
| Courses Yellow Taxi, janvier à mars 2025 | Réelle (NYC TLC) | environ 11 M de lignes | Fichiers Parquet |
| Courses du 1er au 7 avril 2025 | Réelle, rejouée en direct | environ 930 000 événements | CDC PostgreSQL, Debezium, Kafka |
| Chauffeurs | **Fictive** (générée) | 4 000 lignes + mises à jour | CDC PostgreSQL, Debezium, Kafka |
| Zones de taxi | Réelle (NYC TLC) | 265 lignes | Fichier CSV |

**3. Architecture.** Lambda : l'historique officiel arrive en gros fichiers mensuels, alors que le pilotage de la flotte demande une vue à moins d'une minute.

**4. Question prédictive et indicateurs.** Combien de prises en charge dans chaque zone pendant l'heure suivante ? Indicateurs : demande prévue, tension (courses prévues / chauffeurs disponibles), revenu, ticket moyen, erreur WAPE.

**5. Données personnelles et RGPD.** Table des chauffeurs (nom, e-mail, téléphone, licence, année de naissance). Mesures : minimisation, pseudonymisation à clé secrète, accès restreint, rétention Kafka de 24 h, procédure d'effacement.

**6. Rôles et stack.** Yasser Rais : ingestion, lakehouse, qualité et gouvernance. Mohamed Amine Farih : analytics, ML, orchestration et visualisation. Stack : PostgreSQL, Debezium, Kafka, Spark, Delta Lake, Great Expectations, MLlib, MLflow, Airflow, Superset, Grafana, Docker Compose.
