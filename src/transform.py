"""Logique métier UNIQUE, importée par le chemin batch ET par le chemin temps réel.

C'est la réponse du projet au risque principal de l'architecture Lambda
(dupliquer la logique métier dans deux codes).
"""
from pyspark.sql import functions as F

TRIP_COLS = ["vendor_id", "pickup_ts", "dropoff_ts", "passenger_count", "distance_mi",
             "pu_zone", "do_zone", "payment_type", "fare", "tip", "total"]

# nom dans le fichier TLC -> nom canonique
TLC_MAPPING = {
    "VendorID": "vendor_id", "tpep_pickup_datetime": "pickup_ts", "tpep_dropoff_datetime": "dropoff_ts",
    "passenger_count": "passenger_count", "trip_distance": "distance_mi", "PULocationID": "pu_zone",
    "DOLocationID": "do_zone", "payment_type": "payment_type", "fare_amount": "fare",
    "tip_amount": "tip", "total_amount": "total",
}
TYPES = {
    "vendor_id": "int", "pickup_ts": "timestamp", "dropoff_ts": "timestamp", "passenger_count": "int",
    "distance_mi": "decimal(10,2)", "pu_zone": "int", "do_zone": "int", "payment_type": "int",
    "fare": "decimal(10,2)", "tip": "decimal(10,2)", "total": "decimal(10,2)",
}
CDC_SCHEMA = ("id bigint, vendor_id int, pickup_ts bigint, dropoff_ts bigint, passenger_count int, "
              "distance_mi string, pu_zone int, do_zone int, payment_type int, fare string, tip string, "
              "total string, __ts_ms bigint, __op string")
DRIVER_SCHEMA = ("driver_id int, full_name string, email string, phone string, licence_no string, "
                 "birth_year int, home_zone int, status string, __deleted string, __ts_ms bigint")


def from_tlc(df):
    return df.select(*[F.col(s).cast(TYPES[t]).alias(t) for s, t in TLC_MAPPING.items()],
                     *[c for c in ("source_month",) if c in df.columns])


def from_cdc(df):
    """Décode le JSON Debezium (timestamps en ms epoch, décimaux en chaîne)."""
    j = df.select(F.from_json("value", CDC_SCHEMA).alias("j")).select("j.*").where("id IS NOT NULL")
    for c in ("pickup_ts", "dropoff_ts"):
        j = j.withColumn(c, F.timestamp_millis(c))
    return j.select(*[F.col(c).cast(TYPES[c]).alias(c) for c in TRIP_COLS], "__ts_ms")


def enrich(df):
    """Empreinte technique (dédoublonnage), durée et motif de rejet éventuel."""
    minutes = (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60.0
    key = F.md5(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in TRIP_COLS]))
    reason = (
        F.when(F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(), "horodatage_manquant")
        .when((minutes <= 0) | (minutes > 360), "duree_invalide")
        .when(F.col("total").isNull() | (F.col("total") <= 0), "montant_non_positif")
        .when(F.col("distance_mi").isNull() | (F.col("distance_mi") <= 0) | (F.col("distance_mi") > 100),
              "distance_invalide")
        .when(F.col("pu_zone").isNull() | ~F.col("pu_zone").between(1, 263), "zone_inconnue")
    )
    out = (df.withColumn("trip_id", key)
             .withColumn("duration_min", F.round(minutes, 2))
             .withColumn("pickup_hour", F.date_trunc("hour", "pickup_ts")))
    if "source_month" in df.columns:
        reason = F.coalesce(reason, F.when(F.date_format("pickup_ts", "yyyy-MM") != F.col("source_month"),
                                           "hors_periode"))
    return out.withColumn("reject_reason", reason)


def demand(df):
    """Agrégat zone x heure : même définition pour la vue batch et la vue temps réel."""
    return df.groupBy(F.col("pu_zone").alias("zone_id"), "pickup_hour").agg(
        F.count("*").alias("trips"),
        F.sum("total").cast("double").alias("revenue"),
        F.avg("duration_min").alias("avg_duration_min"))


def pseudonymise(col, secret):
    """Empreinte à clé secrète : stable pour les jointures, non réversible sans la clé."""
    return F.sha2(F.concat(F.lit(secret), F.lit("|"), F.col(col).cast("string")), 256)
