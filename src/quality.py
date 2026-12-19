"""Contrôles Great Expectations à l'entrée de Silver. Une règle critique en échec arrête le DAG."""
import sys
import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import functions as F
from common import overwrite, publish, read, spark_session
from transform import from_tlc

spark = spark_session("quality")
df = from_tlc(read(spark, "bronze", "trips_batch")).withColumn(
    "duration_min", (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60.0)
df = df.withColumn("distance_mi", F.col("distance_mi").cast("double")).withColumn("total", F.col("total").cast("double"))

B = gxe.ExpectColumnValuesToBeBetween
N = gxe.ExpectColumnValuesToNotBeNull
RULES = [  # (règle, criticité)
    (gxe.ExpectTableRowCountToBeBetween(min_value=1_000_000), "critique"),
    (N(column="pickup_ts"), "critique"),
    (N(column="dropoff_ts"), "critique"),
    (N(column="pu_zone"), "critique"),
    (B(column="pu_zone", min_value=1, max_value=265), "critique"),
    (gxe.ExpectColumnValuesToBeInSet(column="payment_type", value_set=[0, 1, 2, 3, 4, 5, 6]), "critique"),
    (B(column="total", min_value=0.01, max_value=2000, mostly=0.90), "critique"),
    (B(column="duration_min", min_value=0.01, max_value=360, mostly=0.95), "critique"),
    (B(column="distance_mi", min_value=0.01, max_value=100, mostly=0.95), "critique"),
    (N(column="passenger_count", mostly=0.95), "alerte"),
]
context = gx.get_context(mode="ephemeral")
batch = (context.data_sources.add_spark("lakehouse").add_dataframe_asset("trips")
         .add_batch_definition_whole_dataframe("all").get_batch({"dataframe": df}))
suite = gx.ExpectationSuite(name="entree_silver", expectations=[r for r, _ in RULES])
rows = []
res = batch.validate(suite)
severity = {(type(r).__name__, getattr(r, "column", None)): s for r, s in RULES}
for r in res.results:
    cfg = r.expectation_config
    col = cfg.kwargs.get("column")
    cls = "".join(p.capitalize() for p in cfg.type.split("_"))
    pct = r.result.get("unexpected_percent")
    rows.append((cfg.type, col or "(table)", severity[(cls, col)], bool(r.success),
                 float(100 - pct) if pct is not None else None, float(cfg.kwargs.get("mostly", 1.0)) * 100))
    print(rows[-1])
out = spark.createDataFrame(rows, "expectation string, column_name string, severity string, success boolean, "
                                  "conform_pct double, threshold_pct double").withColumn("checked_at", F.current_timestamp())
overwrite(out, "gold", "quality_results")
publish(out, "quality_results")
if any(not ok for _, _, sev, ok, _, _ in rows if sev == "critique"):
    sys.exit("Règle critique en échec : Silver n'est pas alimentée")
