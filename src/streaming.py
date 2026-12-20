"""Speed layer : Kafka (CDC Debezium) -> Bronze -> Silver -> Gold, en micro-batchs Structured Streaming."""
import os
from delta.tables import DeltaTable
from psycopg2.extras import execute_values
from pyspark.sql import Window, functions as F
from common import KAFKA, LAKE, path, pg, spark_session
from transform import DRIVER_SCHEMA, demand, enrich, from_cdc, pseudonymise

SECRET = os.environ["PSEUDO_SECRET"]
spark = spark_session("speed-layer", memory=os.getenv("STREAM_DRIVER_MEMORY", "900m"), shuffle=4)

BRONZE = ("topic string, kafka_partition int, kafka_offset long, kafka_ts timestamp, value string, "
          "ingested_at timestamp, source string")
TRIP = ("vendor_id int, pickup_ts timestamp, dropoff_ts timestamp, passenger_count int, distance_mi decimal(10,2), "
        "pu_zone int, do_zone int, payment_type int, fare decimal(10,2), tip decimal(10,2), total decimal(10,2), "
        "trip_id string, duration_min double, pickup_hour timestamp, pickup_date date")


def create(layer, table, schema, extra=""):
    spark.sql(f"CREATE TABLE IF NOT EXISTS delta.`{path(layer, table)}` ({schema}) USING delta {extra}")


create("bronze", "trips_stream", BRONZE)
# Données personnelles : pas de statistiques min/max en clair dans le journal Delta
create("bronze", "drivers_cdc", BRONZE, "TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '0')")
create("silver", "trips_stream", TRIP, "PARTITIONED BY (pickup_date)")
create("silver", "dim_driver", "driver_key string, age_band string, home_zone int, status string, updated_at timestamp")
create("gold", "demand_speed", "zone_id int, pickup_hour timestamp, trips long, revenue double, avg_duration_min double")


def to_bronze(topic, table):
    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("subscribe", topic)
           .option("startingOffsets", "earliest").option("maxOffsetsPerTrigger", 100000)
           .option("failOnDataLoss", "false").load()
           .where("value IS NOT NULL")
           .selectExpr("topic", "partition AS kafka_partition", "offset AS kafka_offset", "timestamp AS kafka_ts",
                       "cast(value AS string) AS value", "current_timestamp() AS ingested_at", "'debezium' AS source"))
    return (src.writeStream.format("delta").queryName(f"bronze_{table}")
            .option("checkpointLocation", f"{LAKE}/_checkpoints/bronze_{table}")
            .trigger(processingTime="5 seconds").start(path("bronze", table)))


def process_trips(df, batch_id):
    parsed = enrich(from_cdc(df)).withColumn("pickup_date", F.to_date("pickup_ts")).persist()
    n_in = parsed.count()
    if n_in == 0:
        parsed.unpersist()
        return
    rejected = parsed.where("reject_reason IS NOT NULL").count()
    good = (parsed.where("reject_reason IS NULL").dropDuplicates(["trip_id"])
            .drop("reject_reason", "__ts_ms").persist())
    silver = DeltaTable.forPath(spark, path("silver", "trips_stream"))
    before = silver.history(1).first()["version"]
    (silver.alias("t").merge(good.alias("s"), "t.pickup_date = s.pickup_date AND t.trip_id = s.trip_id")
     .whenNotMatchedInsertAll().execute())
    # Un MERGE sans nouvelle ligne peut ne créer aucune version : ne pas relire les métriques du batch précédent
    last = silver.history(1).first()
    inserted = int(last["operationMetrics"].get("numTargetRowsInserted", 0)) if last["version"] > before else 0

    # Recalcul complet des seules heures touchées : rejouer un micro-batch donne le même résultat
    hours = good.select("pickup_date", "pickup_hour").distinct()
    agg = demand(silver.toDF().join(F.broadcast(hours), ["pickup_date", "pickup_hour"])).persist()
    (DeltaTable.forPath(spark, path("gold", "demand_speed")).alias("t")
     .merge(agg.alias("s"), "t.zone_id = s.zone_id AND t.pickup_hour = s.pickup_hour")
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    rows = [tuple(r) for r in agg.collect()]
    event_ts = good.agg(F.max("dropoff_ts")).first()[0]
    # Latence : commit dans PostgreSQL -> donnée disponible en Gold
    lat = parsed.select(((F.unix_millis(F.current_timestamp()) - F.col("__ts_ms")) / 1000.0).alias("l"))
    p50, p95 = lat.selectExpr("percentile_approx(l, array(0.5, 0.95))").first()[0]
    conn = pg()
    with conn, conn.cursor() as cur:
        if rows:
            execute_values(cur, "INSERT INTO serving.rt_demand (zone_id, pickup_hour, trips, revenue, avg_duration_min) "
                           "VALUES %s ON CONFLICT (zone_id, pickup_hour) DO UPDATE SET trips = EXCLUDED.trips, "
                           "revenue = EXCLUDED.revenue, avg_duration_min = EXCLUDED.avg_duration_min", rows, page_size=2000)
        cur.execute("INSERT INTO serving.rt_metrics (batch_id, rows_in, rows_rejected, rows_duplicate, rows_inserted, "
                    "latency_p50_s, latency_p95_s, event_ts) VALUES (%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT (batch_id) DO NOTHING",
                    (batch_id, n_in, rejected, n_in - rejected - inserted, inserted, float(p50), float(p95), event_ts))
    conn.close()
    print(f"batch {batch_id}: recus={n_in} rejets={rejected} inseres={inserted} p95={float(p95):.1f}s", flush=True)
    for d in (parsed, good, agg):
        d.unpersist()


def process_drivers(df, batch_id):
    """Dernier état par chauffeur ; nom, e-mail, téléphone et licence ne dépassent jamais Bronze."""
    j = (df.select(F.from_json("value", DRIVER_SCHEMA).alias("j"), "kafka_offset")
         .select("j.*", "kafka_offset").where("driver_id IS NOT NULL"))
    w = Window.partitionBy("driver_id").orderBy(F.desc("kafka_offset"))
    age = F.lit(2025) - F.col("birth_year")
    last = (j.withColumn("rn", F.row_number().over(w)).where("rn = 1").select(
        pseudonymise("driver_id", SECRET).alias("driver_key"),
        F.when(age < 30, "18-29").when(age < 45, "30-44").when(age < 60, "45-59").otherwise("60+").alias("age_band"),
        "home_zone", "status", F.timestamp_millis("__ts_ms").alias("updated_at"),
        (F.coalesce("__deleted", F.lit("false")) == "true").alias("deleted")))
    cols = {c: f"s.{c}" for c in ("driver_key", "age_band", "home_zone", "status", "updated_at")}
    (DeltaTable.forPath(spark, path("silver", "dim_driver")).alias("t").merge(last.alias("s"), "t.driver_key = s.driver_key")
     .whenMatchedDelete("s.deleted").whenMatchedUpdate(set=cols)
     .whenNotMatchedInsert("NOT s.deleted", values=cols).execute())


def from_bronze(table, fn):
    return (spark.readStream.format("delta").option("skipChangeCommits", "true").option("maxFilesPerTrigger", 60)
            .load(path("bronze", table)).writeStream.queryName(f"silver_{table}").foreachBatch(fn)
            .option("checkpointLocation", f"{LAKE}/_checkpoints/silver_{table}")
            .trigger(processingTime="5 seconds").start())


to_bronze("taxi.ops.trips_live", "trips_stream")
to_bronze("taxi.ops.drivers", "drivers_cdc")
from_bronze("trips_stream", process_trips)
from_bronze("drivers_cdc", process_drivers)
print("Speed layer démarrée", flush=True)
spark.streams.awaitAnyTermination()
