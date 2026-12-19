"""Silver batch : typage, règles de conformité, dédoublonnage ; les rejets sont conservés en quarantaine."""
from pyspark import StorageLevel
from pyspark.sql import functions as F
from common import overwrite, publish, read, spark_session
from transform import enrich, from_tlc

spark = spark_session("silver")
overwrite(read(spark, "bronze", "zones").dropDuplicates(["zone_id"]).drop("ingested_at"), "silver", "dim_zone")
df = enrich(from_tlc(read(spark, "bronze", "trips_batch"))).persist(StorageLevel.DISK_ONLY)
good = df.where("reject_reason IS NULL").drop("reject_reason").dropDuplicates(["trip_id"])
good.write.format("delta").mode("overwrite").option("overwriteSchema", "true").partitionBy("source_month").save("/lakehouse/silver/trips_batch")
overwrite(df.where("reject_reason IS NOT NULL"), "silver", "trips_quarantine")

total = df.count()
kept = read(spark, "silver", "trips_batch").count()
rej = df.where("reject_reason IS NOT NULL").groupBy("reject_reason").count().collect()
rows = [("recu_bronze", total), ("conserve_silver", kept)] + [(r[0], r[1]) for r in rej]
rows.append(("doublon", total - kept - sum(r[1] for r in rej)))
s = spark.createDataFrame(rows, "metric string, n long").withColumn("pct", F.round(F.col("n") * 100 / total, 3))
s.orderBy(F.desc("n")).show(truncate=False)
overwrite(s, "gold", "silver_stats")
publish(s, "silver_stats")
