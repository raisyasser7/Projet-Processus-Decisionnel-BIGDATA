"""Feature engineering partagé par l'entraînement et le scoring.

Cible : nombre de prises en charge dans la zone pendant l'heure h.
Toutes les variables sont connues à la fin de l'heure h-1 (aucune fuite du futur).
"""
from pyspark.sql import Window, functions as F

NUM = ["lag_1", "lag_2", "lag_3", "lag_24", "lag_168", "lag_169", "lag_336", "seasonal_adj", "roll_24", "roll_168",
       "hour_sin", "hour_cos", "dow_sin", "dow_cos", "is_weekend"]
CAT = "borough"


def grid(demand, zones, zone_ids, start, end):
    """Grille complète zone x heure : une heure sans course vaut 0, elle ne doit pas disparaître."""
    spark = demand.sparkSession
    hours = spark.sql(f"SELECT explode(sequence(timestamp'{start}', timestamp'{end}', interval 1 hour)) pickup_hour")
    z = zones.where(F.col("zone_id").isin(zone_ids)).select("zone_id", "zone_name", "borough")
    return (F.broadcast(z).crossJoin(hours)
            .join(demand.select("zone_id", "pickup_hour", "trips"), ["zone_id", "pickup_hour"], "left")
            .withColumn("y", F.coalesce("trips", F.lit(0)).cast("double")).drop("trips"))


def add_features(g):
    w = Window.partitionBy("zone_id").orderBy("pickup_hour")
    for k in (1, 2, 3, 24, 168, 169, 336):
        g = g.withColumn(f"lag_{k}", F.lag("y", k).over(w))
    # Même heure la semaine passée, corrigée de l'écart observé sur la dernière heure connue
    g = g.withColumn("seasonal_adj", F.col("lag_168") + F.col("lag_1") - F.col("lag_169"))
    for k in (24, 168):
        g = g.withColumn(f"roll_{k}", F.avg("y").over(w.rowsBetween(-k, -1)))
    h, d = F.hour("pickup_hour"), F.dayofweek("pickup_hour")
    tau = 2 * 3.141592653589793
    return (g.withColumn("hour_sin", F.sin(h * tau / 24)).withColumn("hour_cos", F.cos(h * tau / 24))
             .withColumn("dow_sin", F.sin(d * tau / 7)).withColumn("dow_cos", F.cos(d * tau / 7))
             .withColumn("is_weekend", d.isin(1, 7).cast("double")).where("lag_336 IS NOT NULL"))


def metrics(df, pred):
    e = F.col(pred) - F.col("y")
    r = df.agg(F.sqrt(F.avg(e * e)).alias("rmse"), F.avg(F.abs(e)).alias("mae"),
               (F.sum(F.abs(e)) / F.sum("y") * 100).alias("wape"),
               (1 - F.sum(e * e) / (F.var_pop("y") * F.count("*"))).alias("r2")).first()
    return {k: float(v) for k, v in r.asDict().items()}
