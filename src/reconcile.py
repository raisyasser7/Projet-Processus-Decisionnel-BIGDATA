"""Réconciliation Lambda : recalcule en batch, depuis le fichier officiel, les heures déjà vues par le speed."""
import os
from pyspark.sql import functions as F
from common import RAW, exists, overwrite, publish, read, spark_session
from transform import demand, enrich, from_tlc

spark = spark_session("reconcile")
month = os.getenv("STREAM_MONTH", "2025-04")
if not exists(spark, "gold", "demand_speed"):
    raise SystemExit("Aucune vue temps réel à réconcilier")
speed = read(spark, "gold", "demand_speed")
lo, hi = speed.agg(F.min("pickup_hour"), F.max("pickup_hour")).first()
seen = read(spark, "silver", "trips_stream").agg(F.date_trunc("hour", F.max("dropoff_ts"))).first()[0]
hi = min(hi, seen)  # l'heure en cours de remplissage n'est comparée que si le flux l'a dépassée
raw = spark.read.parquet(f"{RAW}/yellow_tripdata_{month}.parquet").withColumn("source_month", F.lit(month))
ref = demand(enrich(from_tlc(raw)).where("reject_reason IS NULL").dropDuplicates(["trip_id"])
             .where(F.col("pickup_hour").between(F.lit(lo), F.lit(hi))))
j = (ref.select("zone_id", "pickup_hour", F.col("trips").alias("batch_trips"), F.col("revenue").alias("batch_revenue"))
     .join(speed.where(F.col("pickup_hour") <= F.lit(hi))
           .select("zone_id", "pickup_hour", F.col("trips").alias("speed_trips"), F.col("revenue").alias("speed_revenue")),
           ["zone_id", "pickup_hour"], "full").fillna(0))
out = (j.groupBy(F.to_date("pickup_hour").alias("day")).agg(
        F.sum("batch_trips").alias("batch_trips"), F.sum("speed_trips").alias("speed_trips"),
        F.round(F.sum("batch_revenue"), 2).alias("batch_revenue"), F.round(F.sum("speed_revenue"), 2).alias("speed_revenue"),
        F.count("*").alias("cells"), F.sum((F.col("batch_trips") != F.col("speed_trips")).cast("int")).alias("cells_diff"))
       .withColumn("gap_pct", F.round((F.col("speed_trips") - F.col("batch_trips")) / F.col("batch_trips") * 100, 4))
       .orderBy("day"))
overwrite(out, "gold", "reconciliation")
publish(out, "reconciliation")
out.show(truncate=False)
