"""DAG de bout en bout : ingestion batch -> qualité -> Silver -> Gold -> ML -> réconciliation -> catalogue."""
import datetime as dt
from airflow import DAG
from airflow.operators.bash import BashOperator

RUN = "/opt/venv/bin/python /opt/project/src/"
with DAG(
    "taxi_decision_pipeline", start_date=dt.datetime(2025, 1, 1), schedule="0 3 * * *", catchup=False,
    max_active_runs=1, max_active_tasks=1, tags=["lambda", "medaillon"],
    default_args={"retries": 1, "retry_delay": dt.timedelta(seconds=30), "execution_timeout": dt.timedelta(minutes=45)},
    doc_md=__doc__,
) as dag:
    def step(task_id, script):
        return BashOperator(task_id=task_id, bash_command=f"{RUN}{script}.py")

    check = BashOperator(task_id="verifier_sources", bash_command=(
        "set -e; for m in ${BATCH_MONTHS//,/ }; do test -s /opt/project/data/raw/yellow_tripdata_$m.parquet; done; "
        "curl -sf http://connect:8083/connectors/taxi-postgres/status | grep -q '\"state\":\"RUNNING\"'"))
    bronze = step("bronze_ingestion", "bronze")
    quality = step("qualite_great_expectations", "quality")
    silver = step("silver_nettoyage", "silver")
    gold = step("gold_cube_et_fusion", "gold")
    train = step("ml_entrainement_mlflow", "train")
    score = step("ml_scoring", "score")
    reconcile = step("reconciliation_lambda", "reconcile")
    catalog = step("catalogue_metadonnees", "catalog")
    check >> bronze >> quality >> silver >> gold >> train >> score >> catalog
    gold >> reconcile >> catalog
