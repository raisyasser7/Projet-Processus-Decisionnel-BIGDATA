"""Catalogue de métadonnées : description, lignage, responsable, sensibilité + métadonnées techniques Delta."""
import os
from common import exists, path, publish, read, spark_session

T = {  # (couche, table): (description, amont, rôle responsable, sensibilité)
    ("bronze", "trips_batch"): ("Courses TLC brutes", "fichiers Parquet TLC", "Ingestion", "Interne"),
    ("bronze", "trips_stream"): ("Événements CDC bruts des courses", "Kafka taxi.ops.trips_live", "Ingestion", "Interne"),
    ("bronze", "drivers_cdc"): ("Événements CDC bruts des chauffeurs", "Kafka taxi.ops.drivers", "Ingestion", "PERSONNEL"),
    ("bronze", "zones"): ("Référentiel des zones", "taxi_zone_lookup.csv", "Ingestion", "Public"),
    ("silver", "trips_batch"): ("Courses conformes et dédoublonnées (batch)", "bronze.trips_batch", "Lakehouse", "Interne"),
    ("silver", "trips_quarantine"): ("Courses rejetées avec motif", "bronze.trips_batch", "Lakehouse", "Interne"),
    ("silver", "trips_stream"): ("Courses conformes et dédoublonnées (flux)", "bronze.trips_stream", "Lakehouse", "Interne"),
    ("silver", "dim_driver"): ("Chauffeurs pseudonymisés", "bronze.drivers_cdc", "Gouvernance", "PSEUDONYMISÉ"),
    ("silver", "dim_zone"): ("Dimension zone", "bronze.zones", "Lakehouse", "Public"),
    ("gold", "demand_batch"): ("Demande zone x heure, vue batch", "silver.trips_batch", "Analytics", "Interne"),
    ("gold", "demand_speed"): ("Demande zone x heure, vue temps réel", "silver.trips_stream", "Analytics", "Interne"),
    ("gold", "demand"): ("Demande fusionnée Lambda", "gold.demand_batch + gold.demand_speed", "Analytics", "Interne"),
    ("gold", "cube_trips"): ("Cube OLAP à 5 dimensions", "silver.trips_batch + silver.dim_zone", "Analytics", "Interne"),
    ("gold", "features"): ("Variables du modèle", "gold.demand_batch", "ML", "Interne"),
    ("gold", "model_metrics"): ("Métriques des modèles", "gold.features", "ML", "Interne"),
    ("gold", "forecast"): ("Prévisions par zone et heure", "gold.demand + modèle champion", "ML", "Interne"),
    ("gold", "tension"): ("Tension offre/demande", "gold.forecast + silver.dim_driver", "ML", "Interne"),
    ("gold", "reconciliation"): ("Écarts batch / temps réel", "gold.demand_speed + fichier TLC", "Analytics", "Interne"),
    ("gold", "quality_results"): ("Résultats Great Expectations", "bronze.trips_batch", "Lakehouse", "Interne"),
}
spark = spark_session("catalog")
rows = []
for (layer, t), (desc, up, owner, pii) in T.items():
    if not exists(spark, layer, t):
        continue
    d = spark.sql(f"DESCRIBE DETAIL delta.`{path(layer, t)}`").first()
    h = spark.sql(f"DESCRIBE HISTORY delta.`{path(layer, t)}` LIMIT 1").first()
    df = read(spark, layer, t)
    rows.append((layer, t, desc, up, owner, pii, df.count(), round(d["sizeInBytes"] / 1e6, 2), int(h["version"]),
                 h["timestamp"], ", ".join(f"{f.name}:{f.dataType.simpleString()}" for f in df.schema)))
out = spark.createDataFrame(rows, "layer string, table_name string, description string, upstream string, owner string, "
                                  "sensitivity string, row_count long, size_mb double, version int, updated_at timestamp, columns string")
publish(out, "catalog")
with open(os.getenv("CATALOG_MD", "/lakehouse/catalogue.md"), "w", encoding="utf-8") as f:
    f.write("# Catalogue de données\n\nGénéré par `src/catalog.py`.\n\n"
            "| Table | Description | Amont | Rôle | Sensibilité | Lignes | Mo |\n|---|---|---|---|---|---:|---:|\n")
    for r in rows:
        f.write(f"| {r[0]}.{r[1]} | {r[2]} | {r[3]} | {r[4]} | {r[5]} | {r[6]} | {r[7]} |\n")
out.select("layer", "table_name", "row_count", "size_mb", "sensitivity").show(50, False)
