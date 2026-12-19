"""Droit à l'effacement (RGPD art. 17) : source -> CDC -> Silver, puis purge physique de Bronze."""
import os
import sys
import time
from pyspark.sql import functions as F
from common import path, pg, read, spark_session
from transform import pseudonymise

driver_id = int(sys.argv[1])
spark = spark_session("gdpr", memory="700m", shuffle=2)
key = (spark.range(1).select(F.lit(driver_id).alias("d"))
       .select(pseudonymise("d", os.environ["PSEUDO_SECRET"])).first()[0])
p = path("bronze", "drivers_cdc")
cond = f"get_json_object(value, '$.driver_id') = '{driver_id}'"


def counts():
    return (read(spark, "bronze", "drivers_cdc").where(cond).count(),
            read(spark, "silver", "dim_driver").where(F.col("driver_key") == key).count())


print("avant (bronze, silver) :", counts(), flush=True)
conn = pg()
with conn, conn.cursor() as cur:
    cur.execute("DELETE FROM ops.drivers WHERE driver_id = %s", (driver_id,))
    print("lignes supprimées à la source :", cur.rowcount, flush=True)
for _ in range(60):  # la suppression se propage par le CDC
    if counts()[1] == 0:
        break
    time.sleep(2)
else:
    sys.exit("La suppression n'a pas atteint Silver : vérifier le speed layer")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
for attempt in range(5):
    try:
        spark.sql(f"DELETE FROM delta.`{p}` WHERE {cond}")
        break
    except Exception:  # écriture concurrente du flux
        if attempt == 4:
            raise
        time.sleep(2)
spark.sql(f"VACUUM delta.`{p}` RETAIN 0 HOURS")
spark.sql(f"VACUUM delta.`{path('silver', 'dim_driver')}` RETAIN 0 HOURS")
print("après (bronze, silver) :", counts(), flush=True)
with conn, conn.cursor() as cur:
    cur.execute("INSERT INTO serving.gdpr_log (subject_key) VALUES (%s)", (key,))
