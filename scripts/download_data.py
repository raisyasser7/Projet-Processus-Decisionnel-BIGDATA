"""Télécharge les données publiques NYC TLC (environ 260 Mo)."""
import pathlib
import urllib.request
raw = pathlib.Path(__file__).resolve().parent.parent / "data" / "raw"
raw.mkdir(parents=True, exist_ok=True)
base = "https://d37ci6vzurychx.cloudfront.net"
for p in [f"trip-data/yellow_tripdata_2025-{m:02d}.parquet" for m in range(1, 5)] + ["misc/taxi_zone_lookup.csv"]:
    dest = raw / p.split("/")[-1]
    if dest.exists():
        print("présent", dest.name)
        continue
    tmp = dest.with_suffix(".part")
    urllib.request.urlretrieve(f"{base}/{p}", tmp)
    tmp.rename(dest)
    print("téléchargé", dest.name)
