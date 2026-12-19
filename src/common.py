"""Configuration partagée : session Spark/Delta, chemins du lakehouse, accès PostgreSQL."""
import os

LAKE = os.getenv("LAKEHOUSE", "/lakehouse")
RAW = os.getenv("RAW_DIR", "/opt/project/data/raw")
KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
EXPERIMENT = "taxi-demand"
MODEL_NAME = "taxi-demand-model"


def path(layer, table):
    return f"{LAKE}/{layer}/{table}"


def spark_session(app, memory=None, shuffle=16):
    from pyspark.sql import SparkSession
    spark = (
        SparkSession.builder.appName(app)
        .master(os.getenv("SPARK_MASTER", "local[4]"))
        .config("spark.driver.memory", memory or os.getenv("SPARK_DRIVER_MEMORY", "1800m"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", shuffle)
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read(spark, layer, table):
    return spark.read.format("delta").load(path(layer, table))


def exists(spark, layer, table):
    from delta.tables import DeltaTable
    return DeltaTable.isDeltaTable(spark, path(layer, table))


def overwrite(df, layer, table, **options):
    w = df.write.format("delta").mode("overwrite")
    if "replaceWhere" not in options:
        options["overwriteSchema"] = "true"
    for k, v in options.items():
        w = w.option(k, v)
    w.save(path(layer, table))


def pg():
    import psycopg2
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"), dbname="taxi",
        user="pipeline", password=os.environ["PIPELINE_PASSWORD"],
    )


def publish(df, table):
    """Publie une table Gold dans le schéma `serving` (TRUNCATE : les droits et vues sont conservés)."""
    (df.write.format("jdbc").mode("overwrite").option("truncate", "true")
       .option("url", f"jdbc:postgresql://{os.getenv('PG_HOST', 'postgres')}/taxi")
       .option("driver", "org.postgresql.Driver")
       .option("user", "pipeline").option("password", os.environ["PIPELINE_PASSWORD"])
       .option("dbtable", f"serving.{table}").option("batchsize", 5000).save())
