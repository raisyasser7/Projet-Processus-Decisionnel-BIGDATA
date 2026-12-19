"""Simule l'application métier : rejoue de vraies courses dans PostgreSQL, que Debezium capture ensuite.

Courses insérées dans l'ordre de fin ; des doublons sont volontairement ajoutés pour tester la déduplication.
"""
import argparse
import io
import os
import time
import pandas as pd
from common import RAW, pg
from transform import TLC_MAPPING, TRIP_COLS

a = argparse.ArgumentParser()
a.add_argument("--month", default=os.getenv("STREAM_MONTH", "2025-04"))
a.add_argument("--days", type=int, default=7)
a.add_argument("--start-day", type=int, default=1, help="premier jour du mois à rejouer")
a.add_argument("--rate", type=int, default=3000, help="courses par seconde")
a.add_argument("--dup", type=float, default=0.005)
a = a.parse_args()

start = pd.Timestamp(f"{a.month}-01") + pd.Timedelta(days=a.start_day - 1)
end = start + pd.Timedelta(days=a.days)
# pre_buffer=False : la lecture groupée échoue (ENOMEM) sur un dossier Windows monté par Docker Desktop
df = pd.read_parquet(f"{RAW}/yellow_tripdata_{a.month}.parquet", columns=list(TLC_MAPPING), pre_buffer=False,
                     filters=[("tpep_pickup_datetime", ">=", start), ("tpep_pickup_datetime", "<", end)])
df = df.rename(columns=TLC_MAPPING)[TRIP_COLS]
df["passenger_count"] = df["passenger_count"].astype("Int64")
df = pd.concat([df, df.sample(frac=a.dup, random_state=42)]).sort_values("dropoff_ts", kind="stable")
print(f"{len(df)} courses à rejouer à {a.rate}/s", flush=True)
conn = pg()
t0 = time.time()
for i in range(0, len(df), a.rate):
    buf = io.StringIO()
    df.iloc[i:i + a.rate].to_csv(buf, index=False, header=False)
    buf.seek(0)
    with conn, conn.cursor() as c:
        c.copy_expert(f"COPY ops.trips_live ({','.join(TRIP_COLS)}) FROM STDIN WITH (FORMAT csv)", buf)
        # Vie de la flotte : quelques chauffeurs changent de statut (événements CDC de type UPDATE)
        c.execute("UPDATE ops.drivers SET status = (ARRAY['available','busy','off'])[1 + floor(random()*3)::int] "
                  "WHERE driver_id IN (SELECT 1 + floor(random()*4000)::int FROM generate_series(1, 5))")
    time.sleep(max(0, (i / a.rate + 1) - (time.time() - t0)))
print(f"terminé en {time.time() - t0:.0f} s", flush=True)
