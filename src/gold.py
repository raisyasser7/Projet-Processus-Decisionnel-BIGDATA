"""Gold : vue batch, fusion Lambda (batch + speed), cube OLAP Spark SQL et tables de service."""
from pyspark.sql import functions as F
from common import exists, overwrite, publish, read, spark_session
from transform import demand

spark = spark_session("gold")
zones = read(spark, "silver", "dim_zone")
trips = read(spark, "silver", "trips_batch")
overwrite(demand(trips), "gold", "demand_batch")
batch = read(spark, "gold", "demand_batch").withColumn("source_layer", F.lit("batch"))

# Couche de service Lambda : le batch fait foi jusqu'à sa dernière heure, le speed complète ensuite.
cutoff = batch.agg(F.max("pickup_hour")).first()[0]
merged = batch
if exists(spark, "gold", "demand_speed"):
    speed = (read(spark, "gold", "demand_speed").where(F.col("pickup_hour") > F.lit(cutoff))
             .withColumn("source_layer", F.lit("speed")))
    merged = batch.unionByName(speed)
overwrite(merged, "gold", "demand")

trips.createOrReplaceTempView("trips")
zones.createOrReplaceTempView("zones")
cube = spark.sql("""
WITH base AS (
  SELECT z.borough, date_format(t.pickup_ts, 'yyyy-MM') AS month,
         CASE WHEN dayofweek(t.pickup_ts) IN (1, 7) THEN 'Week-end' ELSE 'Semaine' END AS day_type,
         CASE WHEN hour(t.pickup_ts) < 6 THEN '1. Nuit (0-6h)' WHEN hour(t.pickup_ts) < 10 THEN '2. Matin (6-10h)'
              WHEN hour(t.pickup_ts) < 16 THEN '3. Journée (10-16h)' WHEN hour(t.pickup_ts) < 20 THEN '4. Soir (16-20h)'
              ELSE '5. Soirée (20-24h)' END AS time_band,
         CASE t.payment_type WHEN 1 THEN 'Carte' WHEN 2 THEN 'Espèces' WHEN 0 THEN 'Flex Fare' ELSE 'Autre' END AS payment,
         t.total, t.tip, t.duration_min, t.distance_mi
  FROM trips t JOIN zones z ON t.pu_zone = z.zone_id)
SELECT coalesce(borough, '(tous)') AS borough, coalesce(month, '(tous)') AS month,
       coalesce(day_type, '(tous)') AS day_type, coalesce(time_band, '(tous)') AS time_band,
       coalesce(payment, '(tous)') AS payment, cast(grouping_id() AS int) AS grouping_level,
       count(*) AS trips, cast(sum(total) AS double) AS revenue, cast(avg(total) AS double) AS avg_ticket,
       cast(sum(tip) AS double) AS tips, avg(duration_min) AS avg_duration_min,
       cast(avg(distance_mi) AS double) AS avg_distance_mi
FROM base GROUP BY CUBE (borough, month, day_type, time_band, payment)""")
overwrite(cube, "gold", "cube_trips")
publish(read(spark, "gold", "cube_trips"), "cube_trips")

m = read(spark, "gold", "demand").join(F.broadcast(zones), "zone_id")
publish(m.groupBy("borough", "pickup_hour", "source_layer").agg(
    F.sum("trips").alias("trips"), F.sum("revenue").alias("revenue")), "demand_borough_hour")
publish(m.groupBy("zone_id", "zone_name", "borough").agg(
    F.sum("trips").alias("trips"), F.sum("revenue").alias("revenue")), "demand_zone")
m.groupBy("source_layer").agg(F.sum("trips"), F.min("pickup_hour"), F.max("pickup_hour")).show(truncate=False)
print("lignes du cube :", cube.count())
