"""Bronze batch : copie fidèle des fichiers TLC + source et horodatage d'ingestion. Idempotent par mois."""
import os
import sys
from pyspark.sql import functions as F
from common import RAW, exists, path, read, spark_session

months = (sys.argv[1] if len(sys.argv) > 1 else os.environ["BATCH_MONTHS"]).split(",")
spark = spark_session("bronze")
done = set()
if exists(spark, "bronze", "trips_batch"):
    done = {r[0] for r in read(spark, "bronze", "trips_batch").select("source_month").distinct().collect()}
for m in months:
    if m in done:
        print(f"[bronze] {m} déjà ingéré, ignoré")
        continue
    f = f"{RAW}/yellow_tripdata_{m}.parquet"
    df = (spark.read.parquet(f)
          .withColumn("source_file", F.lit(os.path.basename(f)))
          .withColumn("source_month", F.lit(m))
          .withColumn("ingested_at", F.current_timestamp()))
    (df.write.format("delta").mode("append").option("mergeSchema", "true")
       .partitionBy("source_month").save(path("bronze", "trips_batch")))
zones = (spark.read.option("header", True).csv(f"{RAW}/taxi_zone_lookup.csv")
         .selectExpr("cast(LocationID as int) zone_id", "Borough borough", "Zone zone_name", "service_zone")
         .withColumn("ingested_at", F.current_timestamp()))
zones.write.format("delta").mode("overwrite").save(path("bronze", "zones"))
read(spark, "bronze", "trips_batch").groupBy("source_month").count().orderBy("source_month").show()
