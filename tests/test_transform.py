"""Tests de la logique partagée : mêmes résultats par le chemin batch et par le chemin CDC."""
import datetime as dt
import json
import pytest
from common import spark_session
from features import add_features
from transform import TLC_MAPPING, enrich, from_cdc, from_tlc, pseudonymise

T0 = dt.datetime(2025, 4, 1, 8, 0)


@pytest.fixture(scope="session")
def spark():
    return spark_session("tests", memory="600m", shuffle=2)


def tlc(spark, **kw):
    row = dict(VendorID=1, tpep_pickup_datetime=T0, tpep_dropoff_datetime=T0 + dt.timedelta(minutes=12), passenger_count=1,
               trip_distance=2.5, PULocationID=161, DOLocationID=237, payment_type=1, fare_amount=12.1, tip_amount=2.0,
               total_amount=18.35)
    row.update(kw)
    return spark.createDataFrame([tuple(row[c] for c in TLC_MAPPING)],
        "VendorID int, tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, passenger_count long, "
        "trip_distance double, PULocationID int, DOLocationID int, payment_type long, fare_amount double, "
        "tip_amount double, total_amount double")


def test_batch_et_cdc_donnent_la_meme_empreinte(spark):
    a = enrich(from_tlc(tlc(spark))).first()
    ms = int(T0.replace(tzinfo=dt.timezone.utc).timestamp() * 1000)
    msg = dict(id=1, vendor_id=1, pickup_ts=ms, dropoff_ts=ms + 720000, passenger_count=1, distance_mi="2.50", pu_zone=161,
               do_zone=237, payment_type=1, fare="12.10", tip="2.00", total="18.35", __ts_ms=ms, __op="c")
    b = enrich(from_cdc(spark.createDataFrame([(json.dumps(msg),)], "value string"))).first()
    assert a.reject_reason is None and b.reject_reason is None
    assert a.trip_id == b.trip_id and a.duration_min == b.duration_min == 12.0


@pytest.mark.parametrize("change,reason", [
    (dict(total_amount=-5.0), "montant_non_positif"), (dict(trip_distance=0.0), "distance_invalide"),
    (dict(PULocationID=265), "zone_inconnue"), (dict(tpep_dropoff_datetime=T0), "duree_invalide")])
def test_motifs_de_rejet(spark, change, reason):
    assert enrich(from_tlc(tlc(spark, **change))).first().reject_reason == reason


def test_features_sans_fuite_du_futur(spark):
    rows = [(1, "Manhattan", T0 + dt.timedelta(hours=i), float(i)) for i in range(340)]
    r = add_features(spark.createDataFrame(rows, "zone_id int, borough string, pickup_hour timestamp, y double")) \
        .orderBy("pickup_hour").first()
    assert (r.y, r.lag_1, r.lag_168, r.lag_336) == (336.0, 335.0, 168.0, 0.0)
    assert r.roll_24 == sum(range(312, 336)) / 24


def test_pseudonymisation_depend_de_la_cle(spark):
    r = spark.createDataFrame([(7,)], "d int").select(pseudonymise("d", "a").alias("a"), pseudonymise("d", "b").alias("b")).first()
    assert r.a != r.b and len(r.a) == 64
