"""Scoring : prévisions sur la période temps réel + l'heure suivante, et tension offre/demande par borough."""
import datetime as dt
import sys
import mlflow
import mlflow.spark
from pyspark.sql import functions as F
from common import MLFLOW_URI, MODEL_NAME, exists, overwrite, publish, read, spark_session
from features import add_features, grid, metrics

spark = spark_session("score")
if not exists(spark, "gold", "demand_speed"):
    print("Aucune donnée temps réel : scoring ignoré")
    sys.exit(0)
demand, zones = read(spark, "gold", "demand"), read(spark, "silver", "dim_zone")
speed = demand.where("source_layer = 'speed'")
if speed.isEmpty():
    print("Aucune heure postérieure au batch : scoring ignoré")
    sys.exit(0)
start, last_pickup = speed.agg(F.min("pickup_hour"), F.max("pickup_hour")).first()
# Une heure est complète si le flux (ordonné par fin de course) l'a dépassée
seen = read(spark, "silver", "trips_stream").agg(F.date_trunc("hour", F.max("dropoff_ts"))).first()[0]
next_hour = min(seen, last_pickup + dt.timedelta(hours=1))
ids = [r[0] for r in read(spark, "gold", "features").select("zone_id").distinct().collect()]
g = grid(demand.where(F.col("pickup_hour") < F.lit(next_hour)), zones, ids,
         start - dt.timedelta(hours=340), next_hour)
feats = add_features(g).where(F.col("pickup_hour") >= F.lit(start))
mlflow.set_tracking_uri(MLFLOW_URI)
model = mlflow.spark.load_model(f"models:/{MODEL_NAME}@champion")
p = (model.transform(feats)
     .withColumn("predicted", F.round(F.greatest("prediction", F.lit(0.0)), 2))
     .withColumn("actual", F.when(F.col("pickup_hour") < F.lit(next_hour), F.col("y")))
     .select("zone_id", "zone_name", "borough", "pickup_hour", "predicted", "actual", "lag_168"))
overwrite(p, "gold", "forecast")
p = read(spark, "gold", "forecast").cache()
publish(p.drop("lag_168"), "forecast")
done = p.where("actual IS NOT NULL").withColumn("y", F.col("actual"))
rows = [(n, *[metrics(done, c)[k] for k in ("rmse", "mae", "wape", "r2")])
        for n, c in (("Modele champion", "predicted"), ("Baseline semaine precedente", "lag_168"))]
live = spark.createDataFrame(rows, "model string, rmse double, mae double, wape double, r2 double")
live.show(truncate=False)
overwrite(live, "gold", "live_metrics")
publish(live, "live_metrics")
with mlflow.start_run(run_name="Suivi en production", experiment_id=mlflow.set_experiment("taxi-demand-monitoring").experiment_id):
    mlflow.log_metrics(dict(zip(("live_rmse", "live_mae", "live_wape", "live_r2"), rows[0][1:])))

drivers = (read(spark, "silver", "dim_driver").where("status = 'available'")
           .join(zones.select(F.col("zone_id").alias("home_zone"), "borough"), "home_zone")
           .groupBy("borough").agg(F.count("*").alias("available_drivers")))
tension = (p.where(F.col("pickup_hour") == F.lit(next_hour)).groupBy("borough", "pickup_hour")
           .agg(F.sum("predicted").alias("predicted_trips")).join(drivers, "borough", "left")
           .fillna(0, ["available_drivers"])
           .withColumn("tension", F.round(F.col("predicted_trips") / F.greatest("available_drivers", F.lit(1)), 2)))
overwrite(tension, "gold", "tension")
publish(tension, "tension")
read(spark, "gold", "tension").show()
