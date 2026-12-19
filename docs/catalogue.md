# Catalogue de données

Généré par `src/catalog.py`.

| Table | Description | Amont | Rôle | Sensibilité | Lignes | Mo |
|---|---|---|---|---|---:|---:|
| bronze.trips_batch | Courses TLC brutes | fichiers Parquet TLC | Ingestion | Interne | 11198026 | 233.82 |
| bronze.trips_stream | Événements CDC bruts des courses | Kafka taxi.ops.trips_live | Ingestion | Interne | 936489 | 55.19 |
| bronze.drivers_cdc | Événements CDC bruts des chauffeurs | Kafka taxi.ops.drivers | Ingestion | PERSONNEL | 5874 | 0.52 |
| bronze.zones | Référentiel des zones | taxi_zone_lookup.csv | Ingestion | Public | 265 | 0.01 |
| silver.trips_batch | Courses conformes et dédoublonnées (batch) | bronze.trips_batch | Lakehouse | Interne | 10674375 | 644.35 |
| silver.trips_quarantine | Courses rejetées avec motif | bronze.trips_batch | Lakehouse | Interne | 523651 | 31.05 |
| silver.trips_stream | Courses conformes et dédoublonnées (flux) | bronze.trips_stream | Lakehouse | Interne | 888421 | 49.35 |
| silver.dim_driver | Chauffeurs pseudonymisés | bronze.drivers_cdc | Gouvernance | PSEUDONYMISÉ | 3999 | 0.27 |
| silver.dim_zone | Dimension zone | bronze.zones | Lakehouse | Public | 265 | 0.01 |
| gold.demand_batch | Demande zone x heure, vue batch | silver.trips_batch | Analytics | Interne | 310277 | 4.58 |
| gold.demand_speed | Demande zone x heure, vue temps réel | silver.trips_stream | Analytics | Interne | 26071 | 0.36 |
| gold.demand | Demande fusionnée Lambda | gold.demand_batch + gold.demand_speed | Analytics | Interne | 336348 | 4.93 |
| gold.cube_trips | Cube OLAP à 5 dimensions | silver.trips_batch + silver.dim_zone | Analytics | Interne | 2279 | 0.1 |
| gold.features | Variables du modèle | gold.demand_batch | ML | Interne | 238944 | 3.5 |
| gold.model_metrics | Métriques des modèles | gold.features | ML | Interne | 8 | 0.01 |
| gold.forecast | Prévisions par zone et heure | gold.demand + modèle champion | ML | Interne | 22139 | 0.13 |
| gold.tension | Tension offre/demande | gold.forecast + silver.dim_driver | ML | Interne | 4 | 0.0 |
| gold.reconciliation | Écarts batch / temps réel | gold.demand_speed + fichier TLC | Analytics | Interne | 7 | 0.0 |
| gold.quality_results | Résultats Great Expectations | bronze.trips_batch | Lakehouse | Interne | 10 | 0.01 |
