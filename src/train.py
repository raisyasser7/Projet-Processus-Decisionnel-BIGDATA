"""Entraînement MLlib suivi dans MLflow. Découpage temporel : train < validation < test.

Le modèle est choisi sur la validation, réentraîné sur train + validation, puis évalué UNE fois sur le test.
"""
import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F
from common import EXPERIMENT, MLFLOW_URI, MODEL_NAME, overwrite, publish, read, spark_session
from features import CAT, NUM, add_features, grid, metrics

VAL, TEST = "2025-03-10", "2025-03-17"
START, END = "2025-01-01 00:00:00", "2025-03-31 23:00:00"

spark = spark_session("train")
demand, zones = read(spark, "gold", "demand_batch"), read(spark, "silver", "dim_zone")
# Zones actives : au moins une course/heure en moyenne, mesuré sur le train uniquement
h = demand.where(F.col("pickup_hour") < VAL)
n_hours = h.select("pickup_hour").distinct().count()
ids = [r[0] for r in h.groupBy("zone_id").agg(F.sum("trips").alias("n")).where(F.col("n") >= n_hours).collect()]
overwrite(add_features(grid(demand, zones, ids, START, END)), "gold", "features")
data = read(spark, "gold", "features").cache()
train = data.where(F.col("pickup_hour") < VAL)
val = data.where((F.col("pickup_hour") >= VAL) & (F.col("pickup_hour") < TEST))
test = data.where(F.col("pickup_hour") >= TEST)
sizes = {"train_rows": train.count(), "val_rows": val.count(), "test_rows": test.count(), "zones": len(ids)}
print(sizes)

pre = [StringIndexer(inputCol=CAT, outputCol="b_idx", handleInvalid="keep"),
       OneHotEncoder(inputCol="b_idx", outputCol="b_ohe")]
asm = VectorAssembler(inputCols=NUM + ["b_ohe"], outputCol="features")
common = dict(featuresCol="features", labelCol="y", seed=42, maxBins=128)
CANDIDATES = {
    "Regression lineaire": ([VectorAssembler(inputCols=NUM + ["b_ohe"], outputCol="raw"),
                             StandardScaler(inputCol="raw", outputCol="features"),
                             LinearRegression(featuresCol="features", labelCol="y", regParam=0.1)], {"regParam": 0.1}),
    "Random Forest": ([asm, RandomForestRegressor(numTrees=40, maxDepth=10, subsamplingRate=0.7, **common)],
                      {"numTrees": 40, "maxDepth": 10, "maxBins": 128}),
    "GBT": ([asm, GBTRegressor(maxIter=60, maxDepth=6, stepSize=0.1, subsamplingRate=0.8, **common)],
            {"maxIter": 60, "maxDepth": 6, "stepSize": 0.1, "maxBins": 128}),
}
mlflow.set_tracking_uri(MLFLOW_URI)
mlflow.set_experiment(EXPERIMENT)
rows = []


def record(model, split, m):
    rows.append((model, split, m["rmse"], m["mae"], m["wape"], m["r2"]))
    print(model, split, {k: round(v, 3) for k, v in m.items()}, flush=True)


for name, col in (("Baseline semaine precedente", "lag_168"), ("Baseline heure precedente", "lag_1")):
    with mlflow.start_run(run_name=name):
        for split, d in (("validation", val), ("test", test)):
            m = metrics(d, col)
            record(name, split, m)
            mlflow.log_metrics({f"{split}_{k}": v for k, v in m.items()})
scores = {}
for name, (stages, params) in CANDIDATES.items():
    with mlflow.start_run(run_name=name):
        mlflow.log_params({**params, **sizes, "split_val": VAL, "split_test": TEST})
        m = metrics(Pipeline(stages=pre + stages).fit(train).transform(val), "prediction")
        scores[name] = m["rmse"]
        record(name, "validation", m)
        mlflow.log_metrics({f"validation_{k}": v for k, v in m.items()})

best = min(scores, key=scores.get)
with mlflow.start_run(run_name=f"CHAMPION - {best}"):
    model = Pipeline(stages=pre + CANDIDATES[best][0]).fit(train.unionByName(val))
    pred = model.transform(test).cache()
    m = metrics(pred, "prediction")
    record(best, "test", m)
    mlflow.log_params({**CANDIDATES[best][1], **sizes, "algo": best})
    mlflow.log_metrics({f"test_{k}": v for k, v in m.items()})
    last = model.stages[-1]
    if hasattr(last, "featureImportances"):
        names = NUM + [f"borough_{i}" for i in range(last.featureImportances.size - len(NUM))]
        imp = [(n, float(v)) for n, v in zip(names, last.featureImportances.toArray())]
        mlflow.log_dict(dict(imp), "feature_importance.json")
        f = spark.createDataFrame(imp, "feature string, importance double")
        overwrite(f, "gold", "feature_importance")
        publish(f, "feature_importance")
    info = mlflow.spark.log_model(model, "model", registered_model_name=MODEL_NAME)
    client = MlflowClient()
    version = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL_NAME}'"))
    client.set_registered_model_alias(MODEL_NAME, "champion", str(version))
out = spark.createDataFrame(rows, "model string, split string, rmse double, mae double, wape double, r2 double") \
    .withColumn("trained_at", F.current_timestamp())
overwrite(out, "gold", "model_metrics")
publish(out, "model_metrics")
bb = pred.groupBy("borough").agg(F.count("*").alias("n"), F.avg("y").alias("avg_demand"),
                                 (F.sum(F.abs(F.col("prediction") - F.col("y"))) / F.sum("y") * 100).alias("wape"))
bb.show()
publish(bb, "model_error_borough")
